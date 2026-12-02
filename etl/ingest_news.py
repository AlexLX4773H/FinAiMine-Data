"""
Bronze news: Indian RSS first, yfinance fallback, optional NewsAPI.
MERGE on (url) when present else (ticker, headline, published_at).
IST applied to published_at_ist only.
"""

import datetime
import logging
import xml.etree.ElementTree as ET
from typing import List, Optional
from urllib.request import Request, urlopen

import pandas as pd
import yfinance as yf

from config.settings import NEWSAPI_KEY, TABLE_PATHS, TRACKED_TICKERS, equity_tickers, new_run_id, ticker_to_nse_symbol
from config.spark_config import upsert_delta_table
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


def _match_ticker(text: str, tickers: List[str]) -> str:
    blob = (text or "").upper()
    best = "MARKET"
    for ticker in tickers:
        if ticker.startswith("^"):
            continue
        symbol = ticker_to_nse_symbol(ticker)
        # Word-ish match: RELIANCE, TCS, HDFCBANK
        token = symbol.replace("-", " ")
        if symbol in blob.replace(" ", "") or f" {token} " in f" {blob} ":
            return ticker
        name_hint = symbol[:4]
        if len(symbol) >= 5 and symbol in blob:
            return ticker
        if name_hint and name_hint in blob and ticker.endswith(".NS"):
            best = ticker if best == "MARKET" else best
    return best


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


def fetch_newsapi(ticker: str, api_key: str) -> List[dict]:
    if not api_key:
        return []
    import requests

    q = ticker_to_nse_symbol(ticker)
    url = f"https://newsapi.org/v2/everything?q={q}+stock&sortBy=publishedAt&pageSize=10&language=en&apiKey={api_key}"
    try:
        resp = requests.get(url, timeout=10)
        if resp.status_code != 200:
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
        logger.warning("NewsAPI failed for %s: %s", ticker, e)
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


def _news_keys(df: pd.DataFrame) -> List[str]:
    if "url" in df.columns and df["url"].fillna("").str.len().gt(0).any():
        return ["url"]
    return ["ticker", "headline", "published_at"]


def run_ingest_news(tickers: Optional[List[str]] = None, run_id: Optional[str] = None):
    target_tickers = tickers or TRACKED_TICKERS
    names = equity_tickers(target_tickers)
    rid = run_id or new_run_id()
    logger.info("Starting bronze news ingest for %d equity tickers.", len(names))

    all_articles = fetch_rss_news(names)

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
    df = attach_meta(df, source="rss+yfinance", run_id=rid, ingested_at=now_iso)

    key_cols = _news_keys(df)
    if key_cols == ["url"]:
        with_url = df[df["url"].str.len() > 0]
        without = df[df["url"].str.len() == 0]
        if not with_url.empty:
            upsert_delta_table(with_url, TABLE_PATHS["bronze_news"], key_cols=["url"])
        if not without.empty:
            upsert_delta_table(without, TABLE_PATHS["bronze_news"], key_cols=["ticker", "headline", "published_at"])
    else:
        upsert_delta_table(df, TABLE_PATHS["bronze_news"], key_cols=key_cols)

    logger.info("Bronze news ingest complete (%d rows).", len(df))
    return df


if __name__ == "__main__":
    run_ingest_news()
