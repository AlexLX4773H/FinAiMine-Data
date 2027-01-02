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

from config import settings, store
from config.market_args import require_market
from config.settings import (
    NEWSAPI_KEY,
    TABLE_PATHS,
    equity_tickers,
    new_run_id,
    ticker_to_nse_symbol,
)
from config.spark_config import upsert_delta_table
from etl import run_state, us_profile
from etl.meta import attach_meta

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

RSS_FEEDS = [
    ("Moneycontrol", "https://www.moneycontrol.com/rss/latestnews.xml"),
    ("EconomicTimes", "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms"),
    ("MoneycontrolMarkets", "https://www.moneycontrol.com/rss/marketreports.xml"),
]

US_RSS_FEEDS = [
    ("YahooFinance", "https://feeds.finance.yahoo.com/rss/2.0/headline?s=%5EGSPC&region=US&lang=en-US"),
    ("CNBC", "https://www.cnbc.com/id/100003114/device/rss/rss.html"),
    ("CNBCFinance", "https://www.cnbc.com/id/10000664/device/rss/rss.html"),
    ("MarketWatch", "https://feeds.content.dowjones.io/public/rss/mw_topstories"),
]

# US tickers whose short name is an ordinary English word, common surname, place or market index:
# feed matching requires a ticker form ($TGT, (TGT), NYSE: TGT) or the full legal name.
US_AMBIGUOUS_NAME_TICKERS = frozenset({
    "ALB",   # Albemarle (place)
    "BALL",  # Ball (ordinary word)
    "CCL",   # Carnival (ordinary word)
    "COHR",  # Coherent (ordinary word)
    "COO",   # Cooper (common surname)
    "DOV",   # Dover (place)
    "DOW",   # Dow ("Dow Jones" / "The Dow")
    "FLEX",  # Flex (ordinary word)
    "FOX",   # Fox (animal / surname / Fox News)
    "FOXA",  # Fox
    "GLW",   # Corning (place)
    "GPC",   # Genuine Parts (ordinary phrase)
    "HIG",   # Hartford (place)
    "J",     # Jacobs (surname)
    "L",     # Loews (close to Lowe's)
    "MSCI",  # MSCI (its stock indexes)
    "NDAQ",  # Nasdaq (the stock index)
    "PGR",   # Progressive (ordinary word)
    "RKT",   # Rocket (ordinary word)
    "ROL",   # Rollins (surname)
    "SO",    # Southern (ordinary word)
    "TGT",   # Target (ordinary word)
    "TPR",   # Tapestry (ordinary word)
    "TRV",   # Travelers (ordinary word)
    "WAT",   # Waters (ordinary word / surname)
    "V",     # Visa (travel visas)
    "WDAY",  # Workday (ordinary word)
    "WMB",   # Williams (common surname)
    "XYZ",   # Block (ordinary word)
})

# What the press calls a company when that differs from its name in the universe. Matched case-sensitively.
US_PRESS_NAMES = {
    "AMD": ("AMD",),
    "ANET": ("Arista",),
    "BAC": ("BofA",),
    "BALL": ("Ball Corp.",),
    "BRK-B": ("Berkshire",),
    "C": ("Citi",),
    "CMG": ("Chipotle",),
    "COO": ("Cooper Companies", "CooperCompanies"),
    "DELL": ("Dell",),
    "DIS": ("Disney",),
    "ED": ("Con Edison",),
    "EL": ("Estee Lauder",),
    "EMR": ("Emerson",),
    "EXPE": ("Expedia",),
    "F": ("Ford",),
    "GILD": ("Gilead",),
    "GM": ("GM",),
    "GOOG": ("Google",),
    "GOOGL": ("Google",),
    "GS": ("Goldman",),
    "HLT": ("Hilton",),
    "HON": ("Honeywell",),
    "HOOD": ("Robinhood",),
    "JNJ": ("J&J",),
    "JPM": ("JPMorgan", "J.P. Morgan"),
    "KO": ("Coke",),
    "LLY": ("Lilly",),
    "LULU": ("Lululemon",),
    "MAR": ("Marriott",),
    "META": ("Meta", "Facebook"),
    "MRVL": ("Marvell",),
    "MSCI": ("MSCI Inc.", "MSCI stock", "MSCI shares"),
    "MU": ("Micron",),
    "NCLH": ("Norwegian Cruise Line",),
    "OXY": ("Occidental",),
    "PG": ("P&G",),
    "PLTR": ("Palantir",),
    "RCL": ("Royal Caribbean",),
    "REGN": ("Regeneron",),
    "SMCI": ("Super Micro",),
    "SNDK": ("SanDisk",),
    "STX": ("Seagate",),
    "TGT": ("Target Corp.",),
    "UAL": ("United Airlines",),
    "UNH": ("UnitedHealth",),
    "UPS": ("UPS",),
    "V": ("Visa stock", "Visa shares"),
    "XOM": ("Exxon", "Exxon Mobil"),
}
# Banks whose analysts are quoted about other companies. Where one is only the source, it is not what the story is about.
US_ANALYST_TICKERS = frozenset({"BAC", "C", "GS", "JPM", "MS", "WFC"})
# What follows a bank's name when its analysts speak ...
_US_SOURCE_AFTER_RE = re.compile(
    r"^(?:\s*:|(?:['\u2019]s?)?\s+(?:(?:analysts?|strategists?|economists?|upgrades?|downgrades?|initiates?|reiterates?"
    r"|recommends?|rates|says?|sees|expects?|predicts?|names|calls|picks|likes|maintains|starts|warns)\b"
    r"|(?:raises?|lifts?|boosts?|hikes?|cuts?|lowers?|trims?|slashes|ups|sets|resumes|assumes|reaffirms)\b"
    r".*\b(?:targets?|ratings?|estimates?|forecasts?|outlook)\b"
    r"|(?:[\w-]+\s+){0,3}(?:picks?|ideas|conviction\s+list)\b))",
    re.IGNORECASE,
)
# ... and what comes before it.
_US_SOURCE_BEFORE_RE = re.compile(
    r"(?:\b(?:upgraded|downgraded|initiated|reiterated|rated|raised|lifted|cut|lowered|picks?|analysts?|strategists?)\b"
    r"[^.;:]*\b(?:by|at|from)|\baccording\s+to|\b(?:says?|said))\s+$",
    re.IGNORECASE,
)
_US_RATING_RE = re.compile(
    r"\b(?:targets?|(?:up|down)grades?|initiates?|reiterates?|overweight|underweight|outperform|underperform)\b",
    re.IGNORECASE,
)
# People, places, indexes and counts that contain a company's name.
_US_NOT_COMPANY_RE = re.compile(
    r"\bOracle of Omaha\b"
    r"|\b(?:Harrison|Tom|Gerald|Betty|Doug|Rob|Henry|President|Blasey)\s+Ford\b|\bFord\s+Foundation\b"
    r"|\b(?:Paris|Perez|Conrad|Nicky|Kathy)\s+Hilton\b|\bHilton\s+Head\b"
    r"|\b(?:West|Royal)\s+Berkshire\b(?!\s+Hathaway)"
    r"|\bBerkshires?\s+(?:towns?|county|hills|mountains?|villages?|residents?|museum|police|schools?)\b"
    r"|\bThe\s+Hartford\s+(?:mayor|police|schools?|city|area|region|courant|whalers|suburbs?|residents?|airport|fire)\b"
    r"|(?<![A-Za-z0-9])3M\s+(?:Americans|people|users|customers|jobs|homes|workers|barrels|subscribers|vehicles|cars"
    r"|households|students|voters|children|women|men|tons|acres|visitors|units|members|followers|views)\b"
)
# Names that are also words need company words right after them in a search result ("Block stock", not "H&R Block"
# or "to block"). For the few in US_LOOSE_NAME_TICKERS a business word anywhere in the headline is enough.
US_LOOSE_NAME_TICKERS = frozenset({"V", "WDAY"})
_US_COMPANY_WORD = (
    r"(?:stock|shares|earnings|revenue|sales|profits?|dividend|CEO|CFO|investors?|results|buyback|guidance"
    r"|Inc\.?|Corp\.?|Corporation|Co\.?|Company)(?![A-Za-z0-9])"
)
_US_COMPANY_WORD_RE = re.compile(rf"(?<![A-Za-z0-9])(?:{_US_COMPANY_WORD}|(?:stocks|retailer|analysts?|NYSE|valuation)\b)", re.IGNORECASE)
_US_COMPANY_NEXT_RE = re.compile(rf"^(?:['\u2019]s)?\s+{_US_COMPANY_WORD}", re.IGNORECASE)
# A capitalised word before it makes it part of another name ("Norfolk Southern"), except these of a title.
_US_OTHER_NAME_BEFORE_RE = re.compile(
    r"(?<![A-Za-z0-9])(?!(?:Is|Are|Why|Can|Could|Will|Would|Should|How|What|When|Where|Does|Did|Do|Has|Have|The|Buy|Own|Sell"
    r"|And|Or|For|With|On|In|Of|To|At|By|From|As|If|But|After|Before|Vs|Versus|Than|Over|About|Whether|Your|Its)\b)"
    r"[A-Z][\w&'\u2019]*\s+$"
)

_US_CLASS_RE = re.compile(r"\s*\(Class\s+[A-Z0-9]+\)\s*$", re.IGNORECASE)
_US_PAREN_THE_RE = re.compile(r"\s*\(The\)\s*$", re.IGNORECASE)
_US_FIRST_NAME_RE = re.compile(r"^(.+?)\s*\(([^)]+)\)\s*$")
_US_LEGAL_END_RE = re.compile(
    r"(?:,\s*|\s+)(?:Inc\.?|Incorporated|Corp\.?|Corporation|Companies|Company|Ltd\.?|Limited|plc|PLC)\s*$",
    re.IGNORECASE,
)
_US_AND_CO_RE = re.compile(r"\s*&\s*(?:Co\.?|Company)\s*$", re.IGNORECASE)
_US_KEEP_LEGAL = frozenset({"news corp"})
_US_EXCHANGES = r"(?:NASDAQ|NYSE(?:\s+Arca|\s+American)?|AMEX|CBOE|BATS|ARCA)"


def _time_col() -> str:
    return settings.MARKET_PROFILE.news_time_column


def _local_tz():
    return settings.MARKET_PROFILE.tz if settings.MARKET == "US" else IST


@functools.lru_cache(maxsize=None)
def us_company_name(name: Optional[str]) -> str:
    """Turn a Wikipedia S&P 500 name into the short name people use."""
    s = " ".join(str(name or "").split()).replace("\u2013", "-").replace("\u2014", "-")
    if not s:
        return ""
    s = _US_CLASS_RE.sub("", s).strip()
    s = _US_PAREN_THE_RE.sub("", s).strip()
    m = _US_FIRST_NAME_RE.match(s)
    if m:
        s = f"{m.group(2).strip()} {m.group(1).strip()}"
    s = re.sub(r"^The\s+", "", s, flags=re.IGNORECASE).strip()
    if s.casefold() in _US_KEEP_LEGAL:
        return s
    s2 = _US_AND_CO_RE.sub("", s).strip()
    if s2 != s and s2:
        return s2
    s2 = _US_LEGAL_END_RE.sub("", s).strip()
    return s2 or s


def _us_legal_name(name: Optional[str]) -> str:
    """Full legal name with class suffix removed and trailing '(The)' moved to leading 'The '."""
    s = " ".join(str(name or "").split()).replace("\u2013", "-").replace("\u2014", "-")
    if not s:
        return ""
    s = _US_CLASS_RE.sub("", s).strip()
    if _US_PAREN_THE_RE.search(s):
        s = "The " + _US_PAREN_THE_RE.sub("", s).strip()
    return s


def _us_names_from_store() -> dict:
    return {s.ticker.upper(): s.name for s in store.load("universe").stocks if s.name}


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
    return dt.isoformat(), dt.astimezone(_local_tz()).isoformat()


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


@functools.lru_cache(maxsize=None)
def _us_ticker_pattern(ticker: str) -> "re.Pattern[str]":
    """Match US ticker only in explicit form: $AAPL, (AAPL), (NASDAQ: AAPL), NYSE: BA."""
    t = ticker.upper()
    escaped = re.escape(t)
    if "-" in t:
        # Allow both BRK-B and BRK.B in headlines.
        escaped = re.escape(t).replace(r"\-", r"[\-.]")
    return re.compile(
        rf"(?<![A-Za-z0-9])\${escaped}(?![A-Za-z0-9])"
        rf"|\({escaped}\)"
        rf"|\b{_US_EXCHANGES}\s*:\s*{escaped}(?![A-Za-z0-9])"
    )


@functools.lru_cache(maxsize=None)
def _us_name_pattern(phrase: str) -> Optional["re.Pattern[str]"]:
    """Case-sensitive whole-word pattern for a US company name, matching ASCII/en/em dashes."""
    clean = " ".join((phrase or "").split()).replace("\u2013", "-").replace("\u2014", "-").replace("\u2019", "'")
    if not clean:
        return None
    parts = re.escape(clean).replace(r"\-", r"[\-\u2013\u2014]")
    if parts.endswith(r"\."):
        parts = parts[:-2] + r"\.?"
    # Not after a currency sign either: "$3M" is an amount.
    return re.compile(rf"(?<![A-Za-z0-9$\u20ac\u00a3]){parts}(?![A-Za-z0-9])")


def _us_named(text: str, tickers: List[str], names_by_ticker: dict) -> tuple:
    """The companies a text names, as (subjects, banks quoted only as the source), each in order of appearance.

    Of two names at one place the longer wins: "FedEx Freight" is not FedEx.
    """
    if not text:
        return [], []
    text = _US_NOT_COMPANY_RE.sub(" ", text.replace("\u2019", "'"))
    found: List[tuple] = []  # (start, -length, list_idx, ticker)
    for idx, raw_ticker in enumerate(tickers):
        ticker = raw_ticker.upper()
        if ticker.startswith("^"):
            continue
        patterns = [_us_ticker_pattern(ticker)]
        raw_name = names_by_ticker.get(ticker) or ""
        if raw_name:
            if ticker in US_AMBIGUOUS_NAME_TICKERS:
                legal = _us_legal_name(raw_name)
                if len(legal.split()) >= 2:
                    pat = _us_name_pattern(legal)
                    if pat is not None:
                        patterns.append(pat)
            else:
                pat = _us_name_pattern(us_company_name(raw_name))
                if pat is not None:
                    patterns.append(pat)
        patterns.extend(_us_name_pattern(alias) for alias in US_PRESS_NAMES.get(ticker, ()))
        found.extend((m.start(), m.start() - m.end(), idx, ticker) for pat in patterns if pat for m in pat.finditer(text))
    subjects: List[str] = []
    sources: List[str] = []
    longest_start = longest_end = -1
    for start, minus_length, _, ticker in sorted(found):
        end = start - minus_length
        if end <= longest_end and (start, end) != (longest_start, longest_end):
            continue  # inside a longer name
        longest_start, longest_end = start, end
        if ticker in subjects or ticker in sources:
            continue
        quoted = ticker in US_ANALYST_TICKERS and (
            _US_SOURCE_AFTER_RE.search(text[end:]) or _US_SOURCE_BEFORE_RE.search(text[:start])
        )
        (sources if quoted else subjects).append(ticker)
    return subjects, sources


def _match_ticker_us(
    headline: str,
    description: str,
    tickers: List[str],
    names_by_ticker: Optional[dict] = None,
) -> str:
    """First tracked US stock the headline is about, else the description, else MARKET.

    A bank quoted as the source counts only when nothing else is named and the story is not a rating or a target.
    """
    names = names_by_ticker if names_by_ticker is not None else {}
    subjects, sources = _us_named(headline or "", tickers, names)
    if subjects:
        return subjects[0]
    in_text, text_sources = _us_named(description or "", tickers, names)
    if in_text and not (sources and in_text[0] in sources):
        return in_text[0]
    quoted = sources or text_sources
    return quoted[0] if quoted and not _US_RATING_RE.search(headline or "") else "MARKET"


_US_COMMON_FIRST_WORDS = frozenset({
    "Advanced", "Automatic", "Best", "Capital", "Comfort", "Digital", "Franklin", "Host", "Illinois", "Public", "Quest",
    "Texas", "Universal", "West", "Western",
})


@functools.lru_cache(maxsize=None)
def _us_bare_ticker_pattern(ticker: str) -> "re.Pattern[str]":
    return re.compile(rf"(?<![A-Za-z0-9$.&]){re.escape(ticker)}(?![A-Za-z0-9&])")


def _us_result_fits(headline: str, group: List[str], names_by_ticker: dict) -> bool:
    """Whether a search result's headline names the company searched for (one or more share classes).

    A search also returns stories about others, and a story shown under the wrong company is worse than none.
    """
    text = headline.replace("\u2019", "'")
    short_name = us_company_name(names_by_ticker.get(group[0]))
    first_word = short_name.split()[0] if short_name else ""
    # Only these can be mistaken for it; looking for all 503 in every headline would take minutes a day.
    alike = [t for t, name in names_by_ticker.items() if us_company_name(name).startswith(first_word)] if first_word else group
    pool = alike if US_ANALYST_TICKERS.isdisjoint(group) else list(names_by_ticker)
    subjects, sources = _us_named(text, pool, names_by_ticker)
    if any(ticker in subjects for ticker in group):
        return True
    if any(ticker in sources for ticker in group):
        return not subjects and not _US_RATING_RE.search(text)
    if US_AMBIGUOUS_NAME_TICKERS.isdisjoint(group):
        # The search was for this company, so its bare ticker means it here ("AMD vs. Nvidia"), unless it is a short word.
        if any(len(t) >= 3 and _us_bare_ticker_pattern(t).search(text) for t in group):
            return True
        # So does its first word beside a company word ("Cadence stock"), if no other company starts with it.
        if len(first_word) < 4 or first_word in _US_COMMON_FIRST_WORDS or not set(alike) <= set(group):
            return False
        short_name = first_word
    name = _us_name_pattern(short_name)
    for m in name.finditer(text) if name else ():
        if US_LOOSE_NAME_TICKERS.isdisjoint(group):
            if _US_COMPANY_NEXT_RE.search(text[m.end():]) and not _US_OTHER_NAME_BEFORE_RE.search(text[:m.start()]):
                return True
        elif _US_COMPANY_WORD_RE.search(text[:m.start()] + " " + text[m.end():]):
            return True
    return False


def fetch_rss_news(tickers: List[str], names_by_ticker: Optional[dict] = None) -> List[dict]:
    is_us = settings.MARKET == "US"
    feeds = US_RSS_FEEDS if is_us else RSS_FEEDS
    time_key = _time_col()
    names_map = (names_by_ticker if names_by_ticker is not None else _us_names_from_store()) if is_us else {}
    articles = []
    for source_name, url in feeds:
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
                if is_us and _parse_dt(pub) is None:
                    continue  # undated: a made-up time would store it again on every run
                published_at, published_at_local = _stamp_times(pub)
                if is_us:
                    ticker = _match_ticker_us(title, desc, tickers, names_map)
                else:
                    ticker = _match_ticker(f"{title} {desc}", tickers)
                articles.append({
                    "ticker": ticker,
                    "headline": title,
                    "source": source_name,
                    "url": link,
                    "published_at": published_at,
                    time_key: published_at_local,
                    "content": desc,
                })
            logger.info("RSS %s: %d items", source_name, len(items))
        except Exception as e:
            logger.warning("RSS fetch failed for %s: %s", source_name, e)
    return articles


GOOGLE_NEWS_SEARCH = "https://news.google.com/rss/search?q="
GOOGLE_NEWS_LOCALE = "&hl=en-IN&gl=IN&ceid=IN:en"
US_GOOGLE_NEWS_LOCALE = "&hl=en-US&gl=US&ceid=US:en"


def google_news_url(ticker: str, lookback_days: int = 7, company_name: Optional[str] = None) -> str:
    """Google News RSS search for one ticker, for the current market's edition."""
    if settings.MARKET == "US":
        query_name = us_company_name(company_name) or ticker.upper()
        return GOOGLE_NEWS_SEARCH + quote_plus(f"{query_name} stock when:{lookback_days}d") + US_GOOGLE_NEWS_LOCALE
    symbol = ticker_to_nse_symbol(ticker)
    return GOOGLE_NEWS_SEARCH + quote_plus(f"{symbol} share price when:{lookback_days}d") + GOOGLE_NEWS_LOCALE


def parse_google_news_rss(xml_bytes: bytes, ticker: str) -> List[dict]:
    """One article per <item>, linked to the queried ticker. Malformed XML -> []."""
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as e:
        logger.warning("Google News RSS for %s could not be parsed: %s", ticker, e)
        return []
    time_key = _time_col()
    articles = []
    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        if not title:
            continue
        publisher = (item.findtext("source") or "").strip()
        pub = item.findtext("pubDate") or ""
        if settings.MARKET == "US" and _parse_dt(pub) is None:
            continue
        published_at, published_at_local = _stamp_times(pub)
        articles.append({
            "ticker": ticker.upper(),
            "headline": title,
            "source": f"GoogleNews:{publisher}" if publisher else "GoogleNews",
            "url": (item.findtext("link") or "").strip(),
            "published_at": published_at,
            time_key: published_at_local,
            "content": title,
        })
    return articles


def _rate_limit_wait(error: HTTPError, blocked: int) -> float:
    """Seconds to wait after the `blocked`-th HTTP 429 in a row: what Google asks for (at least 5), else 45, 90, 180, 180..."""
    asked = str((error.headers or {}).get("Retry-After") or "").strip()
    return max(float(asked), 5.0) if asked.isdigit() else min(45.0 * 2 ** (blocked - 1), 180.0)


def fetch_google_news(
    tickers: List[str],
    pause_s: float = 1.0,
    lookback_days: int = 7,
    max_wait_s: float = 900.0,
    names_by_ticker: Optional[dict] = None,
) -> List[dict]:
    """Free, keyless, unofficial. Index tickers skipped; one failing ticker never stops the run.

    Google rate-limits after a few dozen requests (HTTP 429), usually for under a minute: wait, then go on with
    the same ticker. After max_wait_s of waiting in total, the tickers left are skipped. The order is random,
    so those aren't the same ones every day (each search looks back lookback_days, which catches them up).
    """
    is_us = settings.MARKET == "US"
    if is_us:
        names_map = names_by_ticker if names_by_ticker is not None else _us_names_from_store()
        groups: dict = {}
        for t in tickers:
            if t.startswith("^"):
                continue
            tu = t.upper()
            qname = us_company_name(names_map.get(tu)) or tu
            groups.setdefault(qname.casefold(), []).append(tu)
        todo_groups = list(groups.values())
        random.shuffle(todo_groups)
        todo_items = todo_groups
    else:
        names_map = {}
        todo_items = [[t] for t in tickers if not t.startswith("^")]
        random.shuffle(todo_items)

    articles: List[dict] = []
    done, waited, blocked = 0, 0.0, 0
    while todo_items:
        group = todo_items[0]
        lead = group[0]
        try:
            url = google_news_url(
                lead,
                lookback_days,
                company_name=names_map.get(lead) if is_us else None,
            )
            req = Request(url, headers={"User-Agent": "FinAiMine-Data/1.0"})
            with urlopen(req, timeout=15) as resp:
                xml_bytes = resp.read()
                for member in group:
                    rows = parse_google_news_rss(xml_bytes, member)
                    if is_us:
                        # The title ends with the publisher, which can be a company too ("... - Nasdaq").
                        rows = [row for row in rows if _us_result_fits(
                            row["headline"].removesuffix(f" - {row['source'].removeprefix('GoogleNews:')}"), group, names_map)]
                    articles.extend(rows)
        except HTTPError as e:
            if e.code == 429:
                blocked += 1
                wait = _rate_limit_wait(e, blocked)
                if waited + wait > max_wait_s:
                    remaining = [m for g in todo_items for m in g]
                    logger.warning("Google News is still rate-limiting (HTTP 429) after %.0f s of waiting; "
                                   "skipping %d tickers this run: %s", waited, len(remaining), ", ".join(sorted(remaining)))
                    break
                logger.info("Google News rate limit (HTTP 429): waiting %.0f s, %d tickers to go",
                            wait, sum(len(g) for g in todo_items))
                time.sleep(wait)
                waited += wait
                continue
            logger.warning("Google News RSS failed for %s: %s", lead, e)
        except Exception as e:
            logger.warning("Google News RSS failed for %s: %s", lead, e)
        blocked = 0
        done += len(group)
        todo_items.pop(0)
        if todo_items and pause_s:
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


def _parse_yfinance_news_items(ticker: str, news_items: list) -> List[dict]:
    time_key = _time_col()
    articles = []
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
        if settings.MARKET == "US" and _parse_dt(pub_time) is None:
            continue
        published_at, published_at_local = _stamp_times(pub_time)
        summary = content_dict.get("summary") or item.get("summary") or title
        if title:
            articles.append({
                "ticker": ticker.upper(),
                "headline": title,
                "source": publisher,
                "url": link,
                "published_at": published_at,
                time_key: published_at_local,
                "content": summary,
            })
    return articles


def fetch_yfinance_news(ticker: str) -> List[dict]:
    try:
        return _parse_yfinance_news_items(ticker, yf.Ticker(ticker).news or [])
    except Exception as e:
        logger.warning("yfinance news failed for %s: %s", ticker, e)
        return []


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
        if df.empty:
            run_state.refuse_nothing("news", len(names))
        rec.rows = len(df)
    return df


def _ingest_news(names: List[str], rid: str, google_news_rss: bool, lookback_days: int) -> pd.DataFrame:
    if settings.MARKET == "US":
        names_map = _us_names_from_store()
        all_articles = fetch_rss_news(names, names_by_ticker=names_map)
        if google_news_rss:
            all_articles.extend(fetch_google_news(names, lookback_days=lookback_days, names_by_ticker=names_map))

        def _fetch_yf_strict(ticker: str) -> List[dict]:
            return _parse_yfinance_news_items(ticker, yf.Ticker(ticker).news or [])

        loaded_news, failed_news = us_profile.run_yf_batch(
            names, _fetch_yf_strict, max_workers=us_profile.DEFAULT_WORKERS, label="Yahoo news"
        )
        for items in loaded_news.values():
            all_articles.extend(items)
        if failed_news:
            logger.warning("Yahoo news failed or stopped for %d tickers.", len(failed_news))
    else:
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
    if settings.MARKET == "US":
        # Two stories without a link can share a headline ("Company reports results"): their dates tell them apart.
        no_url = df["url"].eq("")
        df = pd.concat([df[~no_url].drop_duplicates(["ticker", "headline", "url"]), df[no_url].drop_duplicates(NO_URL_KEYS)])
    else:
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
    require_market()
    run_ingest_news()
