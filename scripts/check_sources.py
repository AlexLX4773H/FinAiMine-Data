"""
Health check for every data source the pipeline can use.

    python -m scripts.check_sources

Required sources (yfinance, nselib, mftool; for the US yfinance) decide the exit code: 0 when all work, 1 otherwise.
RSS feeds, Google News and the keyed APIs only warn. A keyed API whose key isn't in .env yet
shows SKIP; add the key and run this again to verify it. Key values are never printed.
"""

import datetime
import sys
from dataclasses import dataclass
from typing import Callable, List, Tuple
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

import requests

from config import settings, store
from config.market_args import require_market
from config.settings import FMP_KEY, NEWSAPI_KEY
from etl.ingest_fx_rates import FX_SYMBOL
from etl.ingest_instruments import US_LISTS, fetch_text
from etl.ingest_sec_filings import SUBMISSIONS_URL
from etl.sec_client import SecClient

Check = Tuple[str, bool, Callable[[], str]]


class SkipCheck(Exception):
    """Raised by a check that doesn't apply (e.g. its API key isn't set)."""


@dataclass(frozen=True)
class CheckResult:
    name: str
    required: bool
    status: str  # "OK" | "FAIL" | "SKIP"
    detail: str


# ---------------------------------------------------------------- individual checks
# Each check imports its own source library, so a missing or broken one shows FAIL in its row
# instead of stopping the whole report.

def _yfinance_check(ticker: str) -> Callable[[], str]:
    def check() -> str:
        import yfinance as yf

        df = yf.download(ticker, period="5d", progress=False)
        if df is None or df.empty:
            raise RuntimeError(f"no rows for {ticker}")
        return f"{ticker} 5d: {len(df)} rows"

    return check


def check_nselib() -> str:
    from etl.ingest_bhavcopy import fetch_bhavcopy_day

    day = datetime.date.today()
    for _ in range(7):
        if day.weekday() < 5:
            df = fetch_bhavcopy_day(day)
            if not df.empty:
                return f"{day:%d-%m-%Y}: {len(df)} rows"
        day -= datetime.timedelta(days=1)
    raise RuntimeError("no bhavcopy in the last 7 days")


def check_mftool() -> str:
    from mftool import Mftool

    quote = Mftool().get_scheme_quote("120716") or {}
    nav = quote.get("nav")
    if not nav:
        raise RuntimeError("no NAV for scheme 120716")
    return f"120716 NAV {nav}"


def _rss_check(feed_name: str) -> Callable[[], str]:
    def check() -> str:
        from etl.ingest_news import RSS_FEEDS, US_RSS_FEEDS

        url = dict(RSS_FEEDS + US_RSS_FEEDS)[feed_name]
        req = Request(url, headers={"User-Agent": "FinAiMine-Data/1.0"})
        with urlopen(req, timeout=15) as resp:
            items = ET.fromstring(resp.read()).findall(".//item")
        if not items:
            raise RuntimeError("feed has no items")
        return f"{len(items)} items"

    return check


def check_google_news() -> str:
    if not store.load("ingestion").sources.news.google_news_rss:
        raise SkipCheck("switched off in ingestion.json (google_news_rss)")
    from etl.ingest_news import fetch_google_news

    rows = fetch_google_news(["AAPL" if settings.MARKET == "US" else "RELIANCE.NS"], max_wait_s=60)
    if not rows:
        raise RuntimeError("no articles (see the warning above)")
    return f"{len(rows)} items"


def check_sec() -> str:
    client = SecClient()
    try:
        company = client.get_json(SUBMISSIONS_URL.format(cik="0000320193"))
    finally:
        client.close()
    return f"company list answers ({company.get('name')})"


def check_nasdaq_lists() -> str:
    found = []
    for item in US_LISTS:
        rows = item.parse(fetch_text(item.url, item.headers))
        if len(rows) < item.min_rows:
            raise RuntimeError(f"{item.source}: only {len(rows)} rows")
        found.append(f"{item.source} {len(rows)}")
    return ", ".join(found)


def check_newsapi() -> str:
    if not NEWSAPI_KEY:
        raise SkipCheck("NEWSAPI_KEY not set")
    resp = requests.get(
        "https://newsapi.org/v2/everything",
        params={"q": "RELIANCE stock", "pageSize": 1, "language": "en"},
        headers={"X-Api-Key": NEWSAPI_KEY},
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"key set: HTTP {resp.status_code}")
    return "key set: HTTP 200"


def check_fmp() -> str:
    if not FMP_KEY:
        raise SkipCheck("FMP_KEY not set")
    from etl.ingest_fundamentals import FMP_INCOME_URL

    resp = requests.get(
        FMP_INCOME_URL,
        params={"symbol": "RELIANCE.NS", "limit": 1, "apikey": FMP_KEY},
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"key set: HTTP {resp.status_code}")
    payload = resp.json()
    if not isinstance(payload, list):
        message = str(payload.get("Error Message", payload)) if isinstance(payload, dict) else str(payload)
        raise RuntimeError(f"key set, request refused: {message[:80]}")
    return "key set: HTTP 200"


CHECKS: List[Check] = [
    ("yfinance", True, _yfinance_check("RELIANCE.NS")),
    ("nselib bhavcopy", True, check_nselib),
    ("mftool", True, check_mftool),
    ("Moneycontrol RSS", False, _rss_check("Moneycontrol")),
    ("EconomicTimes RSS", False, _rss_check("EconomicTimes")),
    ("Google News RSS", False, check_google_news),
    ("NewsAPI", False, check_newsapi),
    ("FMP", False, check_fmp),
]
US_CHECKS: List[Check] = [
    ("yfinance", True, _yfinance_check("AAPL")),
    ("USD/INR rate", False, _yfinance_check(FX_SYMBOL)),
    ("SEC EDGAR", False, check_sec),
    ("Nasdaq lists", False, check_nasdaq_lists),
    ("YahooFinance RSS", False, _rss_check("YahooFinance")),
    ("CNBC RSS", False, _rss_check("CNBC")),
    ("CNBCFinance RSS", False, _rss_check("CNBCFinance")),
    ("MarketWatch RSS", False, _rss_check("MarketWatch")),
    ("Google News RSS", False, check_google_news),
]


# ---------------------------------------------------------------- running and reporting

def _redact(text: str) -> str:
    """Remove key values from any text we print (request errors can embed the request URL)."""
    for secret in (NEWSAPI_KEY, FMP_KEY):
        if secret:
            text = text.replace(secret, "***")
    return text


def run_checks(checks: List[Check]) -> List[CheckResult]:
    results = []
    for name, required, fn in checks:
        try:
            results.append(CheckResult(name, required, "OK", _redact(fn())))
        except SkipCheck as e:
            results.append(CheckResult(name, required, "SKIP", str(e)))
        except Exception as e:
            detail = _redact(f"{type(e).__name__}: {e}")
            results.append(CheckResult(name, required, "FAIL", detail[:160]))
    return results


def format_table(results: List[CheckResult]) -> str:
    lines = [f"{'SOURCE':<22}{'REQUIRED':<9}{'STATUS':<7}DETAIL"]
    for r in results:
        lines.append(f"{r.name:<22}{('yes' if r.required else 'no'):<9}{r.status:<7}{r.detail}")
    return "\n".join(lines)


def main() -> int:
    results = run_checks(US_CHECKS if settings.MARKET == "US" else CHECKS)
    print(format_table(results))
    return 0 if all(r.status == "OK" for r in results if r.required) else 1


if __name__ == "__main__":
    require_market()
    sys.exit(main())
