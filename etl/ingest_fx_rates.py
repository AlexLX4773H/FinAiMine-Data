"""Ingest daily USD/INR exchange rates from Yahoo Finance into Bronze and Silver."""

import argparse
import logging
import math
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Mapping, Optional
from zoneinfo import ZoneInfo

import pandas as pd
import yfinance as yf

from config import settings
from config.market_args import require_market
from config.spark_config import read_delta_table, upsert_delta_table
from etl import run_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

FX_SYMBOL = "USDINR=X"
BASE_CURRENCY = "USD"
QUOTE_CURRENCY = "INR"
FX_SOURCE = "yfinance"
FX_TIMEZONE = ZoneInfo("Europe/London")
FX_KEYS = ["rate_date", "base", "quote"]
FX_STRING_COLS = ("rate_date", "base", "quote", "source", "_run_id", "_ingested_at")
FX_COLS = ("rate_date", "base", "quote", "rate", "source", "_run_id", "_ingested_at")

MIN_RATE = 20.0
MAX_RATE = 300.0
OVERLAP_DAYS = 7
BACKFILL_PERIOD = "10y"
RUN_STATE_SOURCE = "fx_rates"


def _to_valid_rate(raw: Any) -> Optional[float]:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(val):
        return None
    if val < MIN_RATE or val > MAX_RATE:
        return None
    return val


def fx_frame(rows: list[Mapping[str, Any]]) -> pd.DataFrame:
    """Build a DataFrame with explicit nullable STRING/DOUBLE dtypes matching the DDL."""
    if not rows:
        return pd.DataFrame({
            col: pd.Series(dtype="float64" if col == "rate" else "string")
            for col in FX_COLS
        })

    df = pd.DataFrame([{col: row.get(col) for col in FX_COLS} for row in rows], columns=list(FX_COLS))
    for col in FX_STRING_COLS:
        df[col] = pd.Series(
            [None if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v) for v in df[col]],
            dtype="string",
        )
    df["rate"] = pd.Series(
        [None if v is None or pd.isna(v) else float(v) for v in df["rate"]],
        dtype="float64",
    )
    return df


def _london_today(now: Optional[datetime] = None) -> date:
    ref = now if now is not None else datetime.now(timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=timezone.utc)
    return ref.astimezone(FX_TIMEZONE).date()


def _row_date(idx_val: Any) -> Optional[date]:
    try:
        ts = pd.Timestamp(idx_val)
    except (TypeError, ValueError):
        return None
    if pd.isna(ts):
        return None
    if ts.tzinfo is not None:
        return ts.tz_convert(FX_TIMEZONE).date()
    return ts.date()


def _newest_rate_date(df: Optional[pd.DataFrame]) -> Optional[date]:
    if df is None or df.empty or "rate_date" not in df.columns:
        return None
    parsed = pd.to_datetime(df["rate_date"], errors="coerce").dropna()
    if parsed.empty:
        return None
    return parsed.max().date()


def _parse_history(
    hist: Optional[pd.DataFrame],
    *,
    today: date,
    run_id: str,
    ingested_at: str,
) -> pd.DataFrame:
    if hist is None or hist.empty or "Close" not in hist.columns:
        raise RuntimeError(f"{FX_SYMBOL} returned no data")
    if pd.api.types.is_numeric_dtype(hist.index):
        raise RuntimeError(f"{FX_SYMBOL} returned rows without dates")  # row numbers would read as days in 1970

    rows: list[dict[str, Any]] = []
    for idx_val, close_val in zip(hist.index, hist["Close"].tolist()):
        row_date = _row_date(idx_val)
        if row_date is None:
            logger.warning("Dropping FX rate row with unparseable date: %r", idx_val)
            continue
        if row_date >= today:
            continue
        rate = _to_valid_rate(close_val)
        if rate is None:
            logger.warning(
                "Dropping invalid %s/%s rate for %s: %r (must be finite and within %.0f..%.0f)",
                BASE_CURRENCY, QUOTE_CURRENCY, row_date.isoformat(), close_val, MIN_RATE, MAX_RATE,
            )
            continue
        rows.append({
            "rate_date": row_date.isoformat(),
            "base": BASE_CURRENCY,
            "quote": QUOTE_CURRENCY,
            "rate": rate,
            "source": FX_SOURCE,
            "_run_id": run_id,
            "_ingested_at": ingested_at,
        })

    if not rows:
        return fx_frame([])
    df = fx_frame(rows)
    df = df.drop_duplicates(subset=FX_KEYS, keep="last").sort_values("rate_date").reset_index(drop=True)
    return df


def _rows_for_silver(
    existing_bronze: Optional[pd.DataFrame],
    existing_silver: Optional[pd.DataFrame],
    new_rows: pd.DataFrame,
) -> pd.DataFrame:
    """Combine newly fetched rows with any Bronze rows that Silver lacks or holds with another rate."""
    silver_rates: dict[tuple[str, str, str], Any] = {}
    if (
        existing_silver is not None
        and not existing_silver.empty
        and all(col in existing_silver.columns for col in FX_KEYS)
    ):
        keys = zip(*(existing_silver[col].astype(str) for col in FX_KEYS))
        silver_rates = dict(zip(keys, existing_silver["rate"]))

    backfill_rows: list[Mapping[str, Any]] = []
    if (
        existing_bronze is not None
        and not existing_bronze.empty
        and all(col in existing_bronze.columns for col in FX_KEYS)
    ):
        for record in existing_bronze.to_dict(orient="records"):
            key = (str(record.get("rate_date")), str(record.get("base")), str(record.get("quote")))
            if key not in silver_rates or silver_rates[key] != record.get("rate"):
                backfill_rows.append(record)

    frames = []
    if backfill_rows:
        frames.append(fx_frame(backfill_rows))
    if not new_rows.empty:
        frames.append(new_rows)
    if not frames:
        return fx_frame([])

    combined = pd.concat(frames, ignore_index=True)
    combined = combined.drop_duplicates(subset=FX_KEYS, keep="last").sort_values("rate_date").reset_index(drop=True)
    return fx_frame(combined.to_dict(orient="records"))


def _fetch_history(start: Optional[date], end: Optional[date]) -> Optional[pd.DataFrame]:
    ticker = yf.Ticker(FX_SYMBOL)
    if start is None or end is None:
        return ticker.history(period=BACKFILL_PERIOD, interval="1d", auto_adjust=False)
    return ticker.history(
        start=start.isoformat(),
        end=end.isoformat(),
        interval="1d",
        auto_adjust=False,
    )


def run_ingest_fx_rates(
    run_id: Optional[str] = None,
    backfill: bool = False,
    *,
    now: Optional[datetime] = None,
    fetcher: Optional[Callable[[Optional[date], Optional[date]], Optional[pd.DataFrame]]] = None,
) -> pd.DataFrame:
    """Ingest finished daily USD/INR exchange rates into this market's Bronze and Silver tables."""
    rid = run_id or settings.new_run_id()
    ref_now = now if now is not None else datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    today = _london_today(ref_now)
    ingested_at = ref_now.astimezone(timezone.utc).isoformat(timespec="seconds")

    bronze_path = settings.TABLE_PATHS["bronze_fx_rates"]
    silver_path = settings.TABLE_PATHS["silver_fx_rates"]
    fetch = fetcher if fetcher is not None else _fetch_history

    with run_state.recording(RUN_STATE_SOURCE, rid) as rec:
        existing_bronze = read_delta_table(bronze_path)
        existing_silver = read_delta_table(silver_path)

        newest = None if backfill else _newest_rate_date(existing_bronze)
        if newest is None:
            fetch_start: Optional[date] = None
            fetch_end: Optional[date] = None
        else:
            fetch_start = min(newest - timedelta(days=OVERLAP_DAYS), today - timedelta(days=OVERLAP_DAYS))
            fetch_end = today + timedelta(days=1)

        hist = fetch(fetch_start, fetch_end)
        parsed = _parse_history(hist, today=today, run_id=rid, ingested_at=ingested_at)

        if not parsed.empty:
            upsert_delta_table(parsed, bronze_path, FX_KEYS)

        silver_rows = _rows_for_silver(existing_bronze, existing_silver, parsed)
        if not silver_rows.empty:
            upsert_delta_table(silver_rows, silver_path, FX_KEYS)

        rec.rows = len(parsed)
        logger.info(
            "FX rates ingest complete (%s): %d finished row(s) written to Bronze, %d row(s) synced to Silver.",
            settings.MARKET,
            len(parsed),
            len(silver_rows),
        )
        return parsed


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest daily USD/INR exchange rates from Yahoo Finance")
    parser.add_argument("--backfill", action="store_true", help="Fetch 10 years of USD/INR history")
    args = parser.parse_args(require_market(argv))
    try:
        run_ingest_fx_rates(backfill=args.backfill)
    except Exception as exc:
        # The run state already says it failed. A non-zero exit would skip the rest of the daily pipeline.
        logger.warning("FX rates ingest failed: %s", exc)


if __name__ == "__main__":
    main(sys.argv[1:])
