"""
Bronze Indian mutual fund NAVs via mftool.
MERGE on (scheme_code, date).
"""

import datetime
import logging
from typing import List, Optional

import pandas as pd

from config.settings import TABLE_PATHS, TRACKED_MF_SCHEMES, new_run_id
from config.spark_config import upsert_delta_table
from etl.meta import attach_meta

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


def fetch_mftool_funds(scheme_codes: List[str]) -> List[dict]:
    # Imported here so a broken mftool only skips mutual funds instead of stopping the whole pipeline.
    try:
        from mftool import Mftool
    except Exception as e:
        logger.warning("mftool not available: %s", e)
        return []

    obj = Mftool()
    records = []
    for code in scheme_codes:
        try:
            data = obj.get_scheme_quote(code)
            if not data:
                continue
            nav = data.get("nav")
            try:
                nav_f = float(str(nav).replace(",", "")) if nav is not None else None
            except ValueError:
                nav_f = None
            records.append({
                "scheme_code": str(code),
                "scheme_name": data.get("scheme_name", f"Fund {code}"),
                "nav": nav_f,
                "date": _parse_nav_date(data.get("last_updated")),
            })
        except Exception as e:
            logger.warning("mftool failed for %s: %s", code, e)
    return records


def run_ingest_mutual_funds(scheme_codes: Optional[List[str]] = None, run_id: Optional[str] = None):
    codes = scheme_codes or TRACKED_MF_SCHEMES
    rid = run_id or new_run_id()
    logger.info("Starting bronze mutual funds ingest (%d schemes).", len(codes))
    records = fetch_mftool_funds(codes)
    if not records:
        logger.warning("No mutual fund data ingested.")
        return pd.DataFrame()

    df = pd.DataFrame(records)
    df = df[df["nav"].notna() & (df["nav"] > 0)]
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    df = attach_meta(df, source="mftool", run_id=rid, ingested_at=now_iso)
    df["ticker"] = df["scheme_code"].astype(str)
    df["symbol"] = df["scheme_code"].astype(str)

    upsert_delta_table(df, TABLE_PATHS["bronze_mutual_funds"], key_cols=["scheme_code", "date"])
    logger.info("Bronze mutual funds ingest complete (%d rows).", len(df))
    return df


if __name__ == "__main__":
    run_ingest_mutual_funds()
