"""
Bronze: ingest NSE/BSE OHLCV from yfinance.
MERGE on (ticker, date, source). Each ticker is fetched from its last loaded date (minus overlap_days); a ticker
with no run state yet gets backfill_years of history (ingestion.json, NEW_PLAN_06).
"""

import csv
import datetime
import io
import math
import logging
from typing import Callable, List, Optional

import pandas as pd
import requests
import yfinance as yf

from config import settings, store
from config.markets import IN, Market
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import upsert_delta_table
from etl import intraday_store, run_state
from etl.meta import attach_meta

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def _now_utc() -> datetime.datetime:
    """Single patchable UTC clock for daily price finality checks."""
    return datetime.datetime.now(datetime.timezone.utc)


def _to_date_str(value) -> str:
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d")
    return str(value)[:10]


def _nifty_close(day: datetime.date) -> Optional[float]:
    """Use only the exact session and index in the official NSE end-of-day file."""
    url = f"https://archives.nseindia.com/content/indices/ind_close_all_{day:%d%m%Y}.csv"
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        for row in csv.DictReader(io.StringIO(response.content.decode("utf-8-sig"))):
            if (row["Index Name"].strip() == "Nifty 50"
                    and row["Index Date"].strip() == day.strftime("%d-%m-%Y")):
                close = float(row["Closing Index Value"])
                if math.isfinite(close) and close > 0:
                    return close
    except (requests.RequestException, KeyError, ValueError, TypeError, AttributeError, csv.Error) as exc:
        logger.warning("NSE index close unavailable for %s (%s)", day, type(exc).__name__)
    return None


def fetch_yfinance_prices(
    tickers: List[str],
    period: Optional[str] = None,
    start: Optional[datetime.date] = None,
    end: Optional[datetime.date] = None,
    market: Market | None = None,
) -> pd.DataFrame:
    """Daily OHLCV for `period`, or from `start` to `end` (end exclusive, as in yfinance)."""
    if not tickers:
        return pd.DataFrame()

    if start is not None:
        span = {"start": start.isoformat(), "end": end.isoformat()}
    else:
        span = {"period": period or "10y"}
    logger.info("Downloading yfinance OHLCV for %d tickers (%s).", len(tickers),
                ", ".join(f"{k}={v}" for k, v in span.items()))
    try:
        raw = yf.download(
            tickers=tickers,
            **span,
            interval="1d",
            group_by="ticker",
            auto_adjust=False,
            actions=True,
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
    df["close_source"] = "yfinance"
    df.loc[df["close"].isna(), "close_source"] = None
    if (market or settings.MARKET_PROFILE) != IN:  # the NSE's file has only India's index
        return df
    missing = df.loc[(df["ticker"] == IN.index_ticker) & df["close"].isna()]
    # Bound requests even if a provider outage affects an entire multi-year backfill.
    for idx, row in missing.sort_values("date").tail(5).iterrows():
        close = _nifty_close(datetime.date.fromisoformat(row["date"]))
        if close is not None and row["low"] <= close <= row["high"]:
            df.at[idx, "close"] = close
            df.at[idx, "close_source"] = "nse_indices"
            logger.info("Recovered Nifty 50 close from NSE for %s", row["date"])
    return df


def run_ingest_prices(
    tickers: Optional[List[str]] = None,
    period: Optional[str] = None,
    run_id: Optional[str] = None,
    backfill: bool = False,
    now_fn: Optional[Callable[[], datetime.datetime]] = None,
):
    """Fetch what each ticker still needs. period (e.g. 1mo) overrides the windows; backfill ignores last dates."""
    cfg = store.load("ingestion")
    if not cfg.sources.prices.enabled:
        logger.info("Prices are switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    target_tickers = tickers or store.tracked_tickers()
    rid = run_id or new_run_id()
    now_utc = (now_fn or _now_utc)()
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=datetime.timezone.utc)
    else:
        now_utc = now_utc.astimezone(datetime.timezone.utc)
    market = settings.MARKET_PROFILE  # as the tables and the config: a job serves one country
    today = now_utc.astimezone(market.tz).date()
    today_str = today.isoformat()
    final_after = intraday_store.session_final_after(today, market)
    today_is_open = not (now_utc > final_after)
    state = run_state.load_or_bootstrap("prices")
    logger.info("Starting bronze prices ingest (%d tickers).", len(target_tickers))

    with run_state.recording("prices", rid) as rec:
        if period:
            df = fetch_yfinance_prices(target_tickers, period=period)
        else:
            windows = run_state.plan_windows(target_tickers, state.keys, today, cfg.backfill_years,
                                             cfg.overlap_days, force_backfill=backfill)
            frames = []
            for w in windows:
                logger.info("Prices %s to %s for %d ticker(s).", w.start, w.end, len(w.keys))
                frames.append(fetch_yfinance_prices(list(w.keys), start=w.start,
                                                    end=w.end + datetime.timedelta(days=1)))
            frames = [f for f in frames if not f.empty]
            df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        dropped_tickers: set[str] = set()
        if today_is_open and not df.empty and "date" in df.columns:
            is_today = df["date"].astype(str).str.slice(0, 10) == today_str
            if is_today.any():
                if "ticker" in df.columns:
                    dropped_tickers = set(df.loc[is_today, "ticker"].astype(str).str.upper())
                dropped_count = int(is_today.sum())
                df = df.loc[~is_today].reset_index(drop=True)
                logger.info(
                    "Dropped %d unfinished row(s) for %s (session not final until after %s).",
                    dropped_count,
                    today_str,
                    final_after.astimezone(market.tz).strftime("%H:%M %Z"),
                )

        loaded = run_state.loaded_ranges(df, "ticker", "date")
        if period:
            windows = run_state.period_windows(target_tickers, loaded, today)
        rec.keys, rec.no_data = run_state.apply_results(state.keys, windows, loaded)
        if dropped_tickers:
            rec.no_data = [t for t in rec.no_data if t not in dropped_tickers]
        if rec.no_data:
            logger.warning("No price rows for %d ticker(s): %s", len(rec.no_data), ", ".join(rec.no_data))
        if df.empty:
            if dropped_tickers:
                logger.info("Only unfinished rows for %s were returned; nothing written.", today_str)
            else:
                logger.warning("No price data ingested.")
            rec.rows = 0
            return df

        now_iso = now_utc.isoformat()
        df = attach_meta(df, source="yfinance", run_id=rid, ingested_at=now_iso)
        table_path = TABLE_PATHS["bronze_prices"]
        logger.info("Upserting %d price rows into %s", len(df), table_path)
        upsert_delta_table(df, table_path, key_cols=["ticker", "date", "source"], partition_by=["ticker"])
        rec.rows = len(df)
    logger.info("Bronze prices ingest complete.")
    return df


if __name__ == "__main__":
    run_ingest_prices()
