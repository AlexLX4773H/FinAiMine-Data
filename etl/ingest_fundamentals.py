"""
Bronze fundamentals from yfinance (FMP optional). Missing metrics stay null.
MERGE on (ticker, period, source).
"""

import datetime
import logging
from typing import List, Optional

import pandas as pd
import requests
import yfinance as yf

from config import store
from config.settings import FMP_KEY, TABLE_PATHS, equity_tickers, new_run_id
from config.spark_config import upsert_delta_table
from etl import run_state
from etl.meta import attach_meta

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def _fnum(value):
    if value is None:
        return None
    try:
        n = float(value)
        if pd.isna(n):
            return None
        return n
    except (TypeError, ValueError):
        return None


FMP_INCOME_URL = "https://financialmodelingprep.com/stable/income-statement"

# One warning per run when FMP refuses the key (free plans may not cover NSE symbols).
_fmp_warned = False


def _warn_fmp_once(message: str, *args) -> None:
    global _fmp_warned
    if not _fmp_warned:
        logger.warning(message, *args)
        _fmp_warned = True


def fetch_fmp_fundamentals(ticker: str, api_key: str) -> List[dict]:
    """FMP income statements (optional; FMP_KEY in .env). Any failure -> [] and yfinance is used.

    The key goes in the request params and is never logged (not even inside an error's URL).
    """
    if not api_key:
        return []
    try:
        resp = requests.get(
            FMP_INCOME_URL,
            params={"symbol": ticker, "limit": 4, "apikey": api_key},
            timeout=10,
        )
        if resp.status_code != 200:
            _warn_fmp_once("FMP returned HTTP %s for %s; using yfinance instead", resp.status_code, ticker)
            return []
        payload = resp.json()
        if not isinstance(payload, list):
            _warn_fmp_once("FMP rejected the request for %s; using yfinance instead", ticker)
            return []
        results = []
        for item in payload:
            results.append({
                "ticker": ticker.upper(),
                "period": str(item.get("date", "TTM")),
                "revenue": _fnum(item.get("revenue")),
                "net_income": _fnum(item.get("netIncome")),
                "eps": _fnum(item.get("eps")),
                "pe_ratio": _fnum(item.get("peRatio")),
                "market_cap": _fnum(item.get("marketCap")),
                "debt_to_equity": None,
                "pb_ratio": None,
                "dividend_yield": None,
            })
        return results
    except Exception as e:
        # Only the exception type: requests errors embed the full URL, including the key.
        logger.warning("FMP fundamentals failed for %s (%s); using yfinance instead", ticker, type(e).__name__)
        return []


def fetch_yfinance_fundamentals(ticker: str) -> List[dict]:
    try:
        info = yf.Ticker(ticker).info or {}
        return [{
            "ticker": ticker.upper(),
            "period": "TTM",
            "revenue": _fnum(info.get("totalRevenue")),
            "net_income": _fnum(info.get("netIncomeToCommon")),
            "eps": _fnum(info.get("trailingEps")),
            "pe_ratio": _fnum(info.get("trailingPE")),
            "market_cap": _fnum(info.get("marketCap")),
            "debt_to_equity": _fnum(info.get("debtToEquity")),
            "pb_ratio": _fnum(info.get("priceToBook")),
            "dividend_yield": _fnum(info.get("dividendYield")),
        }]
    except Exception as e:
        logger.warning("yfinance fundamentals failed for %s: %s", ticker, e)
        return []


def run_ingest_fundamentals(tickers: Optional[List[str]] = None, run_id: Optional[str] = None):
    if not store.load("ingestion").sources.fundamentals.enabled:
        logger.info("Fundamentals are switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    names = equity_tickers(tickers or store.tracked_tickers())
    rid = run_id or new_run_id()
    logger.info("Starting bronze fundamentals ingest for %d tickers.", len(names))
    with run_state.recording("fundamentals", rid) as rec:
        df = _ingest_fundamentals(names, rid)
        rec.rows = len(df)
    return df


def _ingest_fundamentals(names: List[str], rid: str) -> pd.DataFrame:
    all_records = []

    for ticker in names:
        records = fetch_fmp_fundamentals(ticker, FMP_KEY) if FMP_KEY else []
        source = "fmp" if records else "yfinance"
        if not records:
            records = fetch_yfinance_fundamentals(ticker)
        for r in records:
            r["_source_name"] = source
            all_records.append(r)

    if not all_records:
        logger.warning("No fundamentals data fetched.")
        return pd.DataFrame()

    df = pd.DataFrame(all_records)
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    sources = df.pop("_source_name").tolist()
    df = attach_meta(df, source="yfinance", run_id=rid, ingested_at=now_iso)
    df["source"] = sources

    upsert_delta_table(df, TABLE_PATHS["bronze_fundamentals"], key_cols=["ticker", "period", "source"], partition_by=["ticker"])
    logger.info("Bronze fundamentals ingest complete (%d rows).", len(df))
    return df


if __name__ == "__main__":
    run_ingest_fundamentals()
