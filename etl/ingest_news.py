"""
Bronze news: Indian RSS first, yfinance fallback, optional NewsAPI.
MERGE on (ticker, url) when present else (ticker, headline, published_at).
IST applied to published_at_ist only.
"""

import datetime
import functools
import logging
import random
import re
import time
import xml.etree.ElementTree as ET
from typing import List, Optional
from urllib.error import HTTPError
from urllib.parse import quote_plus
from urllib.request import Request, urlopen

import pandas as pd
import requests
import yfinance as yf

from config import store
from config.settings import (
    NEWSAPI_KEY,
    TABLE_PATHS,
    equity_tickers,
    new_run_id,
    ticker_to_nse_symbol,
)
from config.spark_config import upsert_delta_table
from etl import run_state
from etl.meta import attach_meta

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

RSS_FEEDS = [
    ("Moneycontrol", "https://www.moneycontrol.com/rss/latestnews.xml"),
    ("EconomicTimes", "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms"),
    ("MoneycontrolMarkets", "https://www.moneycontrol.com/rss/marketreports.xml"),
]


def _parse_dt(value) -> Optional[datetime.datetime]:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, (int, float)):
        return datetime.datetime.fromtimestamp(float(value), datetime.timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    for fmt in (
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%d %H:%M:%S",
        "%a, %d %b %Y %H:%M:%S %z",
        "%a, %d %b %Y %H:%M:%S %Z",
        "%a, %d %b %Y %H:%M:%S GMT",
    ):
        try:
            dt = datetime.datetime.strptime(text.replace("Z", "+0000"), fmt) if fmt.endswith("%z") and text.endswith("Z") else datetime.datetime.strptime(text, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            return dt.astimezone(datetime.timezone.utc)
        except ValueError:
            continue
    try:
        return pd.to_datetime(text, utc=True).to_pydatetime()
    except Exception:
        return None


def _stamp_times(published_raw) -> tuple:
    dt = _parse_dt(published_raw)
    if dt is None:
        dt = datetime.datetime.now(datetime.timezone.utc)
    return dt.isoformat(), dt.astimezone(IST).isoformat()


_LONG_SYMBOL = 6


@functools.lru_cache(maxsize=None)
def _symbol_pattern(symbol: str) -> "re.Pattern[str]":
    """Where an NSE symbol is really named in upper-cased text.

    Short symbols (BEL, ITC, LT, TCS, M&M) must be a whole word, so "below", "switch" or
    "results" never match. Long ones may be written with spaces or hyphens ("HDFC Bank",
    "Bajaj-Auto", "Dr Reddy's") and may run on into the company name ("Hero MotoCorp",
    "Asian Paints"), but must still start a word ("Torrent" is not TRENT).
    """
    chars = [c for c in symbol.upper() if c.isalnum() or c == "&"]
    start = r"(?<![A-Z0-9&])"
    if len(chars) >= _LONG_SYMBOL:
        return re.compile(start + r"[\s\-]?".join(re.escape(c) for c in chars))
    return re.compile(start + "".join(re.escape(c) for c in chars) + r"(?![A-Z0-9&])")


def _match_ticker(text: str, tickers: List[str]) -> str:
    """The first tracked equity named in the text, else MARKET (no guessing from name fragments)."""
    blob = (text or "").upper()
    for ticker in tickers:
        if ticker.startswith("^"):
            continue
        if _symbol_pattern(ticker_to_nse_symbol(ticker)).search(blob):
            return ticker
    return "MARKET"


def fetch_rss_news(tickers: List[str]) -> List[dict]:
    articles = []
    for source_name, url in RSS_FEEDS:
        try:
            req = Request(url, headers={"User-Agent": "FinAiMine-Data/1.0"})
            with urlopen(req, timeout=15) as resp:
                xml_bytes = resp.read()
            root = ET.fromstring(xml_bytes)
            items = root.findall(".//item")
            for item in items:
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "").strip()
                desc = (item.findtext("description") or "").strip()
                pub = item.findtext("pubDate") or item.findtext("published") or ""
                if not title:
                    continue
                published_at, published_at_ist = _stamp_times(pub)
                ticker = _match_ticker(f"{title} {desc}", tickers)
                articles.append({
                    "ticker": ticker,
                    "headline": title,
                    "source": source_name,
                    "url": link,
                    "published_at": published_at,
                    "published_at_ist": published_at_ist,
                    "content": desc,
                })
            logger.info("RSS %s: %d items", source_name, len(items))
        except Exception as e:
            logger.warning("RSS fetch failed for %s: %s", source_name, e)
    return articles


GOOGLE_NEWS_SEARCH = "https://news.google.com/rss/search?q="
GOOGLE_NEWS_LOCALE = "&hl=en-IN&gl=IN&ceid=IN:en"


def google_news_url(ticker: str, lookback_days: int = 7) -> str:
    """Google News RSS search for one ticker, Indian English edition, the last `lookback_days` days."""
    symbol = ticker_to_nse_symbol(ticker)
    return GOOGLE_NEWS_SEARCH + quote_plus(f"{symbol} share price when:{lookback_days}d") + GOOGLE_NEWS_LOCALE


def parse_google_news_rss(xml_bytes: bytes, ticker: str) -> List[dict]:
    """One article per <item>, linked to the queried ticker. Malformed XML -> []."""
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as e:
        logger.warning("Google News RSS for %s could not be parsed: %s", ticker, e)
        return []
    articles = []
    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        if not title:
            continue
        publisher = (item.findtext("source") or "").strip()
        published_at, published_at_ist = _stamp_times(item.findtext("pubDate") or "")
        articles.append({
            "ticker": ticker.upper(),
            "headline": title,
            "source": f"GoogleNews:{publisher}" if publisher else "GoogleNews",
            "url": (item.findtext("link") or "").strip(),
            "published_at": published_at,
            "published_at_ist": published_at_ist,
            "content": title,
        })
    return articles


def _rate_limit_wait(error: HTTPError, blocked: int) -> float:
    """Seconds to wait after the `blocked`-th HTTP 429 in a row: what Google asks for (at least 5), else 45, 90, 180, 180..."""
    asked = str((error.headers or {}).get("Retry-After") or "").strip()
    return max(float(asked), 5.0) if asked.isdigit() else min(45.0 * 2 ** (blocked - 1), 180.0)


def fetch_google_news(tickers: List[str], pause_s: float = 1.0, lookback_days: int = 7,
                      max_wait_s: float = 900.0) -> List[dict]:
    """Free, keyless, unofficial. Index tickers skipped; one failing ticker never stops the run.

    Google rate-limits after a few dozen requests (HTTP 429), usually for under a minute: wait, then go on with
    the same ticker. After max_wait_s of waiting in total, the tickers left are skipped. The order is random,
    so those aren't the same ones every day (each search looks back lookback_days, which catches them up).
    """
    todo = [t for t in tickers if not t.startswith("^")]
    random.shuffle(todo)
    articles: List[dict] = []
    done, waited, blocked = 0, 0.0, 0
    while todo:
        ticker = todo[0]
        try:
            req = Request(google_news_url(ticker, lookback_days), headers={"User-Agent": "FinAiMine-Data/1.0"})
            with urlopen(req, timeout=15) as resp:
                articles.extend(parse_google_news_rss(resp.read(), ticker))
        except HTTPError as e:
            if e.code == 429:
                blocked += 1
                wait = _rate_limit_wait(e, blocked)
                if waited + wait > max_wait_s:
                    logger.warning("Google News is still rate-limiting (HTTP 429) after %.0f s of waiting; "
                                   "skipping %d tickers this run: %s", waited, len(todo), ", ".join(sorted(todo)))
                    break
                logger.info("Google News rate limit (HTTP 429): waiting %.0f s, %d tickers to go", wait, len(todo))
                time.sleep(wait)
                waited += wait
                continue
            logger.warning("Google News RSS failed for %s: %s", ticker, e)
        except Exception as e:
            logger.warning("Google News RSS failed for %s: %s", ticker, e)
        blocked = 0
        done += 1
        todo.pop(0)
        if todo and pause_s:
            time.sleep(pause_s)
    logger.info("Google News RSS: %d articles for %d tickers", len(articles), done)
    return articles


def fetch_newsapi(ticker: str, api_key: str) -> List[dict]:
    """NewsAPI (optional; NEWSAPI_KEY in .env). The key is sent as a header and never logged."""
    if not api_key:
        return []
    q = ticker_to_nse_symbol(ticker)
    try:
        resp = requests.get(
            "https://newsapi.org/v2/everything",
            params={"q": f"{q} stock", "sortBy": "publishedAt", "pageSize": 10, "language": "en"},
            headers={"X-Api-Key": api_key},
            timeout=10,
        )
        if resp.status_code != 200:
            logger.warning("NewsAPI returned HTTP %s for %s", resp.status_code, ticker)
            return []
        articles = []
        for a in resp.json().get("articles", []):
            published_at, published_at_ist = _stamp_times(a.get("publishedAt"))
            articles.append({
                "ticker": ticker.upper(),
                "headline": a.get("title") or "",
                "source": (a.get("source") or {}).get("name") or "NewsAPI",
                "url": a.get("url") or "",
                "published_at": published_at,
                "published_at_ist": published_at_ist,
                "content": a.get("description") or a.get("content") or "",
            })
        return articles
    except Exception as e:
        # Only the exception type: requests errors can embed the request URL.
        logger.warning("NewsAPI failed for %s (%s)", ticker, type(e).__name__)
        return []


def fetch_yfinance_news(ticker: str) -> List[dict]:
    articles = []
    try:
        news_items = yf.Ticker(ticker).news or []
        for item in news_items:
            content_dict = item.get("content", item)
            title = content_dict.get("title") or item.get("title") or ""
            provider = content_dict.get("provider") or item.get("publisher") or {}
            if isinstance(provider, dict):
                publisher = provider.get("displayName", "Yahoo Finance")
            else:
                publisher = provider or "Yahoo Finance"
            canonical = content_dict.get("canonicalUrl") or item.get("link") or {}
            link = canonical.get("url", "") if isinstance(canonical, dict) else (canonical or "")
            pub_time = content_dict.get("pubDate") or item.get("providerPublishTime") or ""
            published_at, published_at_ist = _stamp_times(pub_time)
            summary = content_dict.get("summary") or item.get("summary") or title
            if title:
                articles.append({
                    "ticker": ticker.upper(),
                    "headline": title,
                    "source": publisher,
                    "url": link,
                    "published_at": published_at,
                    "published_at_ist": published_at_ist,
                    "content": summary,
                })
    except Exception as e:
        logger.warning("yfinance news failed for %s: %s", ticker, e)
    return articles


URL_KEYS = ["ticker", "url"]  # one story can be fetched for several tickers; each keeps its row
NO_URL_KEYS = ["ticker", "headline", "published_at"]


def _news_keys(df: pd.DataFrame) -> List[str]:
    if "url" in df.columns and df["url"].fillna("").str.len().gt(0).any():
        return URL_KEYS
    return NO_URL_KEYS


def run_ingest_news(tickers: Optional[List[str]] = None, run_id: Optional[str] = None):
    src = store.load("ingestion").sources.news
    if not src.enabled:
        logger.info("News is switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    names = equity_tickers(tickers or store.tracked_tickers())
    rid = run_id or new_run_id()
    logger.info("Starting bronze news ingest for %d equity tickers.", len(names))
    with run_state.recording("news", rid) as rec:
        df = _ingest_news(names, rid, src.google_news_rss, src.lookback_days)
        rec.rows = len(df)
    return df


def _ingest_news(names: List[str], rid: str, google_news_rss: bool, lookback_days: int) -> pd.DataFrame:
    all_articles = fetch_rss_news(names)
    if google_news_rss:
        all_articles.extend(fetch_google_news(names, lookback_days=lookback_days))

    for ticker in names:
        if NEWSAPI_KEY:
            all_articles.extend(fetch_newsapi(ticker, NEWSAPI_KEY))
        all_articles.extend(fetch_yfinance_news(ticker))

    if not all_articles:
        logger.warning("No news articles fetched.")
        return pd.DataFrame()

    df = pd.DataFrame(all_articles)
    df["url"] = df["url"].fillna("").astype(str)
    df = df.drop_duplicates(subset=["ticker", "headline", "url"])
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    article_sources = df["source"].tolist()
    df = attach_meta(df, source="rss+yfinance", run_id=rid, ingested_at=now_iso)
    # Keep each article's own source (feed, "GoogleNews:<publisher>", yfinance publisher).
    df["source"] = article_sources

    key_cols = _news_keys(df)
    if key_cols == URL_KEYS:
        with_url = df[df["url"].str.len() > 0]
        without = df[df["url"].str.len() == 0]
        if not with_url.empty:
            upsert_delta_table(with_url, TABLE_PATHS["bronze_news"], key_cols=URL_KEYS)
        if not without.empty:
            upsert_delta_table(without, TABLE_PATHS["bronze_news"], key_cols=NO_URL_KEYS)
    else:
        upsert_delta_table(df, TABLE_PATHS["bronze_news"], key_cols=key_cols)

    logger.info("Bronze news ingest complete (%d rows).", len(df))
    return df


if __name__ == "__main__":
    run_ingest_news()
