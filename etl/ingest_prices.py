"""
Bronze: ingest NSE/BSE OHLCV from yfinance.
MERGE on (ticker, date, source). First run backfills 5y; later runs last 10d.
"""

import datetime
import logging
from typing import List, Optional

import pandas as pd
import yfinance as yf

from config.settings import TABLE_PATHS, TRACKED_TICKERS, new_run_id
from config.spark_config import read_delta_table, upsert_delta_table
from etl.meta import attach_meta

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def _to_date_str(value) -> str:
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d")
    return str(value)[:10]


def _history_period() -> str:
    existing = read_delta_table(TABLE_PATHS["bronze_prices"])
    return "5y" if existing.empty else "10d"


def fetch_yfinance_prices(tickers: List[str], period: str = "5y") -> pd.DataFrame:
    if not tickers:
        return pd.DataFrame()

    logger.info("Downloading yfinance OHLCV for %d tickers (period=%s).", len(tickers), period)
    try:
        raw = yf.download(
            tickers=tickers,
            period=period,
            interval="1d",
            group_by="ticker",
            auto_adjust=False,
            threads=True,
            progress=False,
        )
    except Exception as e:
        logger.error("yfinance download failed: %s", e)
        return pd.DataFrame()

    if raw is None or raw.empty:
        return pd.DataFrame()

    records = []
    multi = isinstance(raw.columns, pd.MultiIndex)

    for ticker in tickers:
        try:
            df_t = raw[ticker].copy() if multi else raw.copy()
        except Exception:
            logger.warning("No yfinance columns for %s", ticker)
            continue
        df_t = df_t.dropna(how="all")
        if df_t.empty:
            logger.warning("No data found for %s", ticker)
            continue
        df_t = df_t.reset_index()
        date_col = "Date" if "Date" in df_t.columns else df_t.columns[0]
        for _, row in df_t.iterrows():
            close = row.get("Close")
            adj = row.get("Adj Close", close)
            records.append({
                "ticker": ticker.upper(),
                "date": _to_date_str(row[date_col]),
                "open": row.get("Open"),
                "high": row.get("High"),
                "low": row.get("Low"),
                "close": close,
                "adj_close": adj if pd.notna(adj) else close,
                "volume": row.get("Volume"),
                "dividends": row.get("Dividends"),
                "stock_splits": row.get("Stock Splits"),
            })

    df = pd.DataFrame(records)
    if df.empty:
        return df
    for col in ["open", "high", "low", "close", "adj_close", "volume", "dividends", "stock_splits"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def run_ingest_prices(
    tickers: Optional[List[str]] = None,
    period: Optional[str] = None,
    run_id: Optional[str] = None,
):
    target_tickers = tickers or TRACKED_TICKERS
    rid = run_id or new_run_id()
    use_period = period or _history_period()
    logger.info("Starting bronze prices ingest (%d tickers, period=%s).", len(target_tickers), use_period)

    df = fetch_yfinance_prices(target_tickers, period=use_period)
    if df.empty:
        logger.warning("No price data ingested.")
        return df

    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    df = attach_meta(df, source="yfinance", run_id=rid, ingested_at=now_iso)

    table_path = TABLE_PATHS["bronze_prices"]
    logger.info("Upserting %d price rows into %s", len(df), table_path)
    upsert_delta_table(df, table_path, key_cols=["ticker", "date", "source"], partition_by=["ticker"])
    logger.info("Bronze prices ingest complete.")
    return df


if __name__ == "__main__":
    run_ingest_prices()
