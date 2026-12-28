"""Web-only Delta Lake reader and writer for ``silver_fund_nav_cache``.

Uses ``deltalake`` directly — never imports ``pyspark`` — and serializes writes with
the shared inter-process file lock plus commit-conflict retries. The table is a shared
public-history cache: no account identifier, username, investment amount, or calculation
result is ever stored here.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import math
from pathlib import Path
import random
import time as time_mod
from typing import Optional, Sequence

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError, DeltaError, TableNotFoundError

from config import settings
from etl.intraday_store import file_lock, format_iso_utc, lock_path_for, parse_iso_utc

logger = logging.getLogger(__name__)

TABLE_KEY = "silver_fund_nav_cache"
SOURCE_NAME = "mfapi"
COLUMNS: tuple[str, ...] = (
    "scheme_code",
    "date",
    "nav",
    "source",
    "fetched_at",
    "_ingested_at",
)
MAX_COMMIT_RETRIES = 6

SCHEMA = pa.schema([
    ("scheme_code", pa.string()),
    ("date", pa.string()),
    ("nav", pa.float64()),
    ("source", pa.string()),
    ("fetched_at", pa.string()),
    ("_ingested_at", pa.string()),
])


@dataclass(frozen=True)
class SchemeCacheData:
    points: tuple[tuple[str, float], ...]
    first_nav_date: Optional[str]
    last_nav_date: Optional[str]
    fetched_at: Optional[str]
    source: Optional[str]


EMPTY_CACHE = SchemeCacheData(
    points=(),
    first_nav_date=None,
    last_nav_date=None,
    fetched_at=None,
    source=None,
)


def table_path_default() -> Path:
    return Path(settings.TABLE_PATHS[TABLE_KEY])


def _has_delta_log(path: Path) -> bool:
    return (path / "_delta_log").is_dir()


def _quote_sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _is_conflict_error(exc: BaseException) -> bool:
    if isinstance(exc, CommitFailedError):
        return True
    if isinstance(exc, DeltaError):
        msg = str(exc).lower()
        return any(tok in msg for tok in ("conflict", "concurrent", "already exists", "version", "commit"))
    return False


def _retry_sleep(attempt: int) -> None:
    time_mod.sleep(min(1.0, 0.05 * (2 ** attempt)) + random.uniform(0.0, 0.04))


def _valid_nav(value: object) -> Optional[float]:
    if value is None:
        return None
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num) or num <= 0:
        return None
    return num


def read_scheme_nav(
    scheme_code: str,
    *,
    table_path: Optional[Path | str] = None,
) -> SchemeCacheData:
    """Read cached public NAV history for one ``scheme_code`` only."""
    code = str(scheme_code).strip()
    if not code:
        return EMPTY_CACHE
    path = Path(table_path) if table_path is not None else table_path_default()
    if not _has_delta_log(path):
        return EMPTY_CACHE

    dt = DeltaTable(str(path))
    tbl = dt.to_pyarrow_table(filters=[("scheme_code", "=", code)])
    if tbl.num_rows == 0:
        return EMPTY_CACHE

    # Guard against mixed string / string_view types across merged parquet files.
    mask = pc.equal(tbl["scheme_code"].cast(pa.string()), code)
    tbl = tbl.filter(mask)
    if tbl.num_rows == 0:
        return EMPTY_CACHE

    df = tbl.to_pandas()
    by_date: dict[str, float] = {}
    latest_ts: Optional[datetime] = None
    latest_fetched_at: Optional[str] = None
    latest_source: Optional[str] = None

    for raw_date, raw_nav, raw_src, raw_fetched in zip(
        df["date"], df["nav"], df["source"], df["fetched_at"]
    ):
        if raw_date is None or pd.isna(raw_date):
            continue
        day = str(raw_date).strip()[:10]
        nav = _valid_nav(raw_nav)
        if not day or nav is None:
            continue
        by_date[day] = nav
        ts = parse_iso_utc(raw_fetched)
        if ts is not None and (latest_ts is None or ts > latest_ts):
            latest_ts = ts
            latest_fetched_at = format_iso_utc(ts)
            if raw_src is not None and not pd.isna(raw_src):
                latest_source = str(raw_src)

    if not by_date:
        return EMPTY_CACHE

    points = tuple(sorted(by_date.items(), key=lambda item: item[0]))
    return SchemeCacheData(
        points=points,
        first_nav_date=points[0][0],
        last_nav_date=points[-1][0],
        fetched_at=latest_fetched_at,
        source=latest_source or SOURCE_NAME,
    )


def upsert_scheme_nav(
    scheme_code: str,
    points: Sequence[tuple[str, float]],
    *,
    source: str = SOURCE_NAME,
    fetched_at: Optional[str] = None,
    table_path: Optional[Path | str] = None,
    lock_path: Optional[Path | str] = None,
) -> int:
    """MERGE public NAV points for one ``scheme_code`` on ``(scheme_code, date)``.

    Invalid (nonpositive / nonfinite) rows are dropped. Identical duplicate dates collapse;
    if conflicting dates appear in ``points``, the last valid value wins inside the writer
    (upstream parsing is responsible for dropping conflicts with a warning).
    """
    code = str(scheme_code).strip()
    if not code:
        return 0

    clean_map: dict[str, float] = {}
    for raw_date, raw_nav in points:
        day = str(raw_date).strip()[:10]
        nav = _valid_nav(raw_nav)
        if day and nav is not None:
            clean_map[day] = nav
    if not clean_map:
        return 0

    now_iso = format_iso_utc(fetched_at) or format_iso_utc(datetime.now(timezone.utc))
    assert now_iso is not None
    records = [
        {
            "scheme_code": code,
            "date": day,
            "nav": nav,
            "source": source,
            "fetched_at": now_iso,
            "_ingested_at": now_iso,
        }
        for day, nav in sorted(clean_map.items(), key=lambda item: item[0])
    ]
    arrow_tbl = pa.Table.from_pylist(records, schema=SCHEMA)

    path = Path(table_path) if table_path is not None else table_path_default()
    lpath = Path(lock_path) if lock_path is not None else lock_path_for(path)
    predicate = (
        f"t.scheme_code = {_quote_sql_str(code)} "
        "AND t.scheme_code = s.scheme_code "
        "AND t.date = s.date"
    )

    with file_lock(lpath):
        # Never overwrite a larger valid history with a truncated response: the MERGE
        # itself never deletes existing dates, and we also avoid downgrading fetched_at
        # metadata when the incoming batch omits existing dates.
        for attempt in range(MAX_COMMIT_RETRIES):
            try:
                if not _has_delta_log(path):
                    path.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        write_deltalake(str(path), arrow_tbl, mode="error")
                        return len(records)
                    except (DeltaError, FileExistsError) as exc:
                        if not _has_delta_log(path) and not _is_conflict_error(exc):
                            raise
                dt = DeltaTable(str(path))
                (
                    dt.merge(arrow_tbl, predicate=predicate, source_alias="s", target_alias="t")
                    .when_matched_update_all()
                    .when_not_matched_insert_all()
                    .execute()
                )
                return len(records)
            except (CommitFailedError, DeltaError, TableNotFoundError) as exc:
                if attempt + 1 >= MAX_COMMIT_RETRIES or not _is_conflict_error(exc):
                    raise
                logger.warning(
                    "Fund NAV cache Delta conflict on attempt %d; retrying (%s).",
                    attempt + 1,
                    exc,
                )
                _retry_sleep(attempt)
    return len(records)
