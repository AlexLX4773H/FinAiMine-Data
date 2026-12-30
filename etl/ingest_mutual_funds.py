"""
Bronze Indian mutual fund NAVs via mftool.
MERGE on (scheme_code, date). With backfill_history on (ingestion.json, NEW_PLAN_06), each scheme's NAV history is
fetched for the windows its run state still needs; otherwise, or if the history call fails, the latest quote.
"""

import datetime
import logging
from typing import List, Optional

import pandas as pd

from config import store
from config.market_args import require_market
from config.markets import IN
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import upsert_delta_table
from etl import run_state
from etl.meta import attach_meta
from etl.run_state import Window

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def _parse_nav_date(value) -> str:
    if not value:
        return datetime.date.today().strftime("%Y-%m-%d")
    text = str(value).strip()
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d", "%d %b %Y"):
        try:
            return datetime.datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    try:
        return pd.to_datetime(text).strftime("%Y-%m-%d")
    except Exception:
        return datetime.date.today().strftime("%Y-%m-%d")


def _mftool():
    """An Mftool client, or None if mftool can't be loaded."""
    # Imported here so a broken mftool only skips mutual funds instead of stopping the whole pipeline.
    try:
        from mftool import Mftool
    except Exception as e:
        logger.warning("mftool not available: %s", e)
        return None
    return Mftool()


def _nav(value) -> Optional[float]:
    try:
        return float(str(value).replace(",", "")) if value is not None else None
    except ValueError:
        return None


def fetch_mftool_history(obj, code: str, start: datetime.date, end: datetime.date) -> List[dict]:
    """NAV rows for one scheme from start to end (both inclusive). Raises if mftool fails."""
    # mftool's docstring says %Y-%m-%d, but its code parses %d-%m-%Y.
    data = obj.get_scheme_historical_nav_for_dates(code, start.strftime("%d-%m-%Y"), end.strftime("%d-%m-%Y"))
    if not data:
        raise ValueError(f"mftool has no scheme {code}")
    name = data.get("scheme_name") or f"Fund {code}"
    rows = []
    for item in data.get("data") or []:
        if not isinstance(item, dict):  # mftool puts {"Data is NOT available…"} (a set) here when empty
            continue
        try:
            day = datetime.datetime.strptime(str(item.get("date")), "%d-%m-%Y").strftime("%Y-%m-%d")
        except ValueError:
            continue
        rows.append({"scheme_code": str(code), "scheme_name": name, "nav": _nav(item.get("nav")), "date": day})
    return rows


def fetch_mftool_funds(scheme_codes: List[str], obj=None) -> List[dict]:
    """The latest NAV of each scheme."""
    obj = obj or _mftool()
    if obj is None:
        return []
    records = []
    for code in scheme_codes:
        try:
            data = obj.get_scheme_quote(code)
            if not data:
                continue
            records.append({
                "scheme_code": str(code),
                "scheme_name": data.get("scheme_name", f"Fund {code}"),
                "nav": _nav(data.get("nav")),
                "date": _parse_nav_date(data.get("last_updated")),
            })
        except Exception as e:
            logger.warning("mftool failed for %s: %s", code, e)
    return records


def run_ingest_mutual_funds(scheme_codes: Optional[List[str]] = None, run_id: Optional[str] = None,
                            backfill: bool = False):
    cfg = store.load("ingestion")
    src = cfg.sources.mutual_funds
    if not src.enabled:
        logger.info("Mutual funds are switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    codes = scheme_codes or store.tracked_schemes()
    rid = run_id or new_run_id()
    today = run_state.market_today(IN)
    state = run_state.load_or_bootstrap("mutual_funds")
    logger.info("Starting bronze mutual funds ingest (%d schemes).", len(codes))

    with run_state.recording("mutual_funds", rid) as rec:
        records: List[dict] = []
        windows: List[Window] = []
        quote_codes = list(codes)
        obj = _mftool()
        if src.backfill_history and obj is not None:
            planned = run_state.plan_windows(codes, state.keys, today, cfg.backfill_years, cfg.overlap_days,
                                             force_backfill=backfill)
            failed = set()
            for w in planned:
                for code in w.keys:
                    if code in failed:
                        continue
                    try:
                        records.extend(fetch_mftool_history(obj, code, w.start, w.end))
                    except Exception as e:
                        logger.warning("mftool NAV history failed for %s (%s); using its latest quote.", code, e)
                        failed.add(code)
            windows = [Window(w.start, w.end, tuple(k for k in w.keys if k not in failed)) for w in planned]
            windows = [w for w in windows if w.keys]
            quote_codes = [c for c in codes if c in failed]
        if quote_codes and obj is not None:
            records.extend(fetch_mftool_funds(quote_codes, obj))

        df = pd.DataFrame(records)
        if not df.empty:
            df = df[df["nav"].notna() & (df["nav"] > 0)]
        loaded = run_state.loaded_ranges(df, "scheme_code", "date")
        # A quote (or a failed history) never moves covered_from back further than the rows it brought.
        windows += run_state.period_windows(quote_codes, loaded, today)
        rec.keys, rec.no_data = run_state.apply_results(state.keys, windows, loaded)
        if df.empty:
            logger.warning("No mutual fund data ingested.")
            rec.rows = 0
            return pd.DataFrame()

        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        df = attach_meta(df, source="mftool", run_id=rid, ingested_at=now_iso)
        df["ticker"] = df["scheme_code"].astype(str)
        df["symbol"] = df["scheme_code"].astype(str)
        upsert_delta_table(df, TABLE_PATHS["bronze_mutual_funds"], key_cols=["scheme_code", "date"])
        rec.rows = len(df)
    logger.info("Bronze mutual funds ingest complete (%d rows).", len(df))
    return df


if __name__ == "__main__":
    require_market()
    run_ingest_mutual_funds()
