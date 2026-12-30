"""
Bronze: NSE bhavcopy + delivery % via nselib.
MERGE on (symbol, series, bhav_date). Sessions continue from the last loaded day (run state key NSE); with no
state yet, the newest backfill_sessions; at most max_sessions_per_run per run (ingestion.json, NEW_PLAN_06).
"""

import datetime
import logging
from typing import List, Optional

import pandas as pd

from config import store
from config.market_args import require_market
from config.markets import IN
from config.settings import TABLE_PATHS, new_run_id, nse_symbol_to_ticker
from config.spark_config import upsert_delta_table
from etl import run_state
from etl.meta import attach_meta
from etl.run_state import BHAVCOPY_KEY, Window

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

COL_MAP = {
    "SYMBOL": "symbol",
    "SERIES": "series",
    "OPEN_PRICE": "open",
    "HIGH_PRICE": "high",
    "LOW_PRICE": "low",
    "CLOSE_PRICE": "close",
    "LAST_PRICE": "last",
    "PREV_CLOSE": "prevclose",
    "TTL_TRD_QNTY": "tottrdqty",
    "TURNOVER_LACS": "tottrdval",
    "NO_OF_TRADES": "totaltrades",
    "DELIV_QTY": "delivery_qty",
    "DELIV_PER": "delivery_pct",
    "ISIN": "isin",
    "OPEN": "open",
    "HIGH": "high",
    "LOW": "low",
    "CLOSE": "close",
    "LAST": "last",
    "PREVCLOSE": "prevclose",
    "TOTTRDQTY": "tottrdqty",
    "TOTTRDVAL": "tottrdval",
    "TOTALTRADES": "totaltrades",
}


def _date_str_nse(d: datetime.date) -> str:
    return d.strftime("%d-%m-%Y")


def _normalize_bhav(df: pd.DataFrame, bhav_date: datetime.date) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    renamed = {}
    for c in df.columns:
        key = str(c).strip().upper().replace(" ", "_")
        renamed[c] = COL_MAP.get(key, key.lower())
    out = df.rename(columns=renamed).copy()
    if "symbol" not in out.columns:
        return pd.DataFrame()
    out["symbol"] = out["symbol"].astype(str).str.upper().str.strip()
    if "series" not in out.columns:
        out["series"] = "EQ"
    out["series"] = out["series"].astype(str).str.upper().str.strip()
    out["bhav_date"] = bhav_date.strftime("%Y-%m-%d")
    out["ticker"] = out["symbol"].map(nse_symbol_to_ticker)
    for col in ["open", "high", "low", "close", "last", "prevclose", "tottrdqty", "tottrdval",
                "totaltrades", "delivery_qty", "delivery_pct"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    keep = [
        "ticker", "symbol", "series", "bhav_date", "open", "high", "low", "close", "last",
        "prevclose", "tottrdqty", "tottrdval", "totaltrades", "delivery_qty", "delivery_pct", "isin",
    ]
    keep = [c for c in keep if c in out.columns]
    return out[keep]


def fetch_bhavcopy_day(day: datetime.date) -> pd.DataFrame:
    # Imported here so a broken nselib only skips bhavcopy instead of stopping the whole pipeline.
    try:
        from nselib import capital_market
    except Exception as e:
        logger.warning("nselib not available: %s", e)
        return pd.DataFrame()

    date_str = _date_str_nse(day)
    raw = None
    try:
        if hasattr(capital_market, "bhav_copy_with_delivery"):
            raw = capital_market.bhav_copy_with_delivery(date_str)
        if (raw is None or getattr(raw, "empty", True)) and hasattr(capital_market, "bhav_copy_equities"):
            raw = capital_market.bhav_copy_equities(date_str)
    except Exception as e:
        logger.warning("nselib bhavcopy failed for %s: %s", date_str, e)
        return pd.DataFrame()

    return _normalize_bhav(raw, day)


def run_ingest_bhavcopy(days: Optional[List[datetime.date]] = None, run_id: Optional[str] = None):
    cfg = store.load("ingestion")
    src = cfg.sources.bhavcopy
    if not src.enabled:
        logger.info("Bhavcopy is switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    rid = run_id or new_run_id()
    state = run_state.load_or_bootstrap("bhavcopy")
    if days is None:
        known = state.keys.get(BHAVCOPY_KEY)
        days = run_state.plan_sessions(known.last_date if known else None, run_state.market_today(IN),
                                       src.backfill_sessions, cfg.overlap_days, src.max_sessions_per_run)
    target_days = sorted(days)
    logger.info("Starting bronze bhavcopy ingest for %d session(s).", len(target_days))

    with run_state.recording("bhavcopy", rid) as rec:
        frames = []
        for day in target_days:
            df_day = fetch_bhavcopy_day(day)
            if df_day.empty:
                logger.info("No bhavcopy for %s", day)
                continue
            logger.info("Bhavcopy %s: %d rows", day, len(df_day))
            frames.append(df_day)

        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        loaded = run_state.loaded_ranges(df.assign(_market=BHAVCOPY_KEY) if not df.empty else df,
                                         "_market", "bhav_date")
        windows = [Window(target_days[0], target_days[-1], (BHAVCOPY_KEY,))] if target_days else []
        rec.keys, rec.no_data = run_state.apply_results(state.keys, windows, loaded)
        if df.empty:
            logger.warning("No bhavcopy rows ingested.")
            rec.rows = 0
            return df

        if "series" in df.columns:
            df = df[df["series"].isin(["EQ", "BE", "SM"]) | df["series"].isna()]
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        df = attach_meta(df, source="nselib", run_id=rid, ingested_at=now_iso)
        upsert_delta_table(df, TABLE_PATHS["bronze_bhavcopy"], key_cols=["symbol", "series", "bhav_date"])
        rec.rows = len(df)
    logger.info("Bronze bhavcopy ingest complete (%d rows).", len(df))
    return df


if __name__ == "__main__":
    require_market()
    run_ingest_bhavcopy()
