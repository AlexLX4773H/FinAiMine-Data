"""Single Delta Lake writer and partition-filtered reader for ``bronze_prices_intraday``.

Shared by the daily ingest job (``etl.ingest_intraday``) and the web process's live service
(``jobrunner.intraday_live``). Uses ``deltalake`` only — never imports ``pyspark`` — and
serializes writers with a dedicated inter-process lock file plus commit-conflict retries.

Schema uses plain Delta types only (no ``TIMESTAMP_NTZ``, no deletion vectors) so Spark reads
the table directly. Reads always filter on ``session_date`` partition and ``ticker``.

``market`` gives the time zone, session times and index. It defaults to the country the process
serves, which is right in a job. The web process serves both countries, so it always passes it.
"""

from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
import logging
import math
import os
from pathlib import Path
import random
import threading
import time as time_mod
from typing import Iterator, Mapping, Optional, Sequence

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError, DeltaError, TableNotFoundError

from config import settings
from config.markets import Market

if os.name == "nt":
    import msvcrt
else:
    import fcntl

logger = logging.getLogger(__name__)

TABLE_KEY = "bronze_prices_intraday"
INTERVAL_MIN = 5
BAR_SECONDS = INTERVAL_MIN * 60
# 09:00 local time in both countries: after midnight, so a save around then keeps its bars, and before the
# open (09:15 in India, 09:30 in New York), when new bars on a split's new scale begin. No earlier bars are
# fetched, so trading before the open does not matter.
HELD_BARS_DAY_START = timedelta(hours=9)
SOURCE_NAME = "yfinance"
KEY_COLS: tuple[str, ...] = ("ticker", "interval_min", "bar_start")
COLUMNS: tuple[str, ...] = (
    "ticker",
    "bar_start",
    "session_date",
    "interval_min",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "source",
    "_run_id",
    "_ingested_at",
)
PRICE_COLS: tuple[str, ...] = ("open", "high", "low", "close", "volume")
MAX_COMMIT_RETRIES = 6
LOCK_TIMEOUT_S = 30.0

SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("bar_start", pa.int64()),
    ("session_date", pa.string()),
    ("interval_min", pa.int64()),
    ("open", pa.float64()),
    ("high", pa.float64()),
    ("low", pa.float64()),
    ("close", pa.float64()),
    ("volume", pa.float64()),
    ("source", pa.string()),
    ("_run_id", pa.string()),
    ("_ingested_at", pa.string()),
])

_THREAD_LOCKS_GUARD = threading.Lock()
_THREAD_LOCKS: dict[Path, threading.Lock] = {}


def table_path_default() -> Path:
    return Path(settings.TABLE_PATHS[TABLE_KEY])


def lock_path_for(table_path: Path) -> Path:
    """Lock file beside the table folder so Spark/Delta never sees it as table content."""
    resolved = table_path.resolve()
    return resolved.parent / f".{resolved.name}.lock"


def _thread_lock_for(path: Path) -> threading.Lock:
    key = path.resolve()
    with _THREAD_LOCKS_GUARD:
        lock = _THREAD_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _THREAD_LOCKS[key] = lock
        return lock


def _local_date(value: datetime, market: Market | None) -> date:
    """The calendar day of an instant in the market's own time zone."""
    return value.astimezone((market or settings.MARKET_PROFILE).tz).date()


def _as_date(value: date | str) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


def session_final_after(session_date: date | str, market: Market | None = None) -> datetime:
    """UTC time of ``market.final`` on ``session_date``; a session is FINAL only strictly after this.

    That is 15 minutes after the close, for the source to publish the last bars.
    """
    market = market or settings.MARKET_PROFILE
    return datetime.combine(_as_date(session_date), market.final, tzinfo=market.tz).astimezone(timezone.utc)


def parse_iso_utc(raw: object) -> Optional[datetime]:
    """Parse an ISO timestamp string or datetime into UTC, or None if missing/invalid."""
    if raw is None or (isinstance(raw, float) and math.isnan(raw)):
        return None
    if isinstance(raw, datetime):
        dt = raw
    else:
        text = str(raw).strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def format_iso_utc(raw: object) -> Optional[str]:
    """Normalize an ISO timestamp to fixed-width UTC: ``YYYY-MM-DDTHH:MM:SS.ffffff+00:00``."""
    ts = parse_iso_utc(raw)
    if ts is None:
        return None
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")


def is_ingested_final(ingested_at: object, session_date: date | str, market: Market | None = None) -> bool:
    """The single shared finality rule: ``_ingested_at`` strictly later than ``session_final_after``."""
    ts = parse_iso_utc(ingested_at)
    if ts is None:
        return False
    return ts > session_final_after(session_date, market)


def _finite_or_none(value: object) -> Optional[float]:
    if value is None:
        return None
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _is_conflict_error(exc: BaseException) -> bool:
    if isinstance(exc, CommitFailedError):
        return True
    if isinstance(exc, DeltaError):
        msg = str(exc).lower()
        return any(tok in msg for tok in ("conflict", "concurrent", "already exists", "version", "commit"))
    return False


def _acquire_os_lock(fd: int, timeout_s: float) -> None:
    if os.name == "nt":
        deadline = time_mod.monotonic() + timeout_s
        while True:
            os.lseek(fd, 0, os.SEEK_SET)
            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                return
            except OSError:
                if time_mod.monotonic() >= deadline:
                    raise TimeoutError("Timed out waiting for intraday Delta lock")
                time_mod.sleep(0.02 + random.uniform(0.0, 0.03))
    else:
        fcntl.flock(fd, fcntl.LOCK_EX)


def _release_os_lock(fd: int) -> None:
    if os.name == "nt":
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)


@contextmanager
def file_lock(path: Path, timeout_s: float = LOCK_TIMEOUT_S) -> Iterator[None]:
    """Serialize writers across both threads in this process and separate OS processes."""
    tlock = _thread_lock_for(path)
    if not tlock.acquire(timeout=timeout_s):
        raise TimeoutError("Timed out waiting for intraday writer thread lock")
    fd: Optional[int] = None
    locked = False
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o644)
        _acquire_os_lock(fd, timeout_s)
        locked = True
        yield
    finally:
        if fd is not None:
            try:
                if locked:
                    _release_os_lock(fd)
            finally:
                os.close(fd)
        tlock.release()


def _has_delta_log(path: Path) -> bool:
    return (path / "_delta_log").is_dir()


def _empty_frame() -> pd.DataFrame:
    return pd.DataFrame({col: pd.Series(dtype="object") for col in COLUMNS})


def _quote_sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _clean_tickers(tickers: Sequence[str]) -> list[str]:
    return sorted({str(t).strip().upper() for t in tickers if str(t).strip()})


def _clean_dates(session_dates: Sequence[date | str]) -> list[str]:
    return sorted({_as_date(d).isoformat() for d in session_dates})


def normalize_bars(df: pd.DataFrame, market: Market | None = None) -> pd.DataFrame:
    """Enforce canonical columns, a local ``session_date``, null-for-missing prices, and null index volume."""
    if df is None or df.empty:
        return _empty_frame()
    missing = [col for col in COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"Intraday bars missing required columns: {', '.join(missing)}")

    rows: list[dict[str, object]] = []
    for raw in df.to_dict(orient="records"):
        ticker = str(raw["ticker"]).strip().upper()
        if not ticker:
            continue
        bar_start = int(raw["bar_start"])
        interval_min = int(raw["interval_min"])
        session_date = _as_date(raw["session_date"]).isoformat() if raw["session_date"] else (
            _local_date(datetime.fromtimestamp(bar_start, tz=timezone.utc), market).isoformat()
        )
        is_idx = settings.is_index_ticker(ticker)
        vol = None if is_idx else _finite_or_none(raw["volume"])
        rows.append({
            "ticker": ticker,
            "bar_start": bar_start,
            "session_date": session_date,
            "interval_min": interval_min,
            "open": _finite_or_none(raw["open"]),
            "high": _finite_or_none(raw["high"]),
            "low": _finite_or_none(raw["low"]),
            "close": _finite_or_none(raw["close"]),
            "volume": vol,
            "source": None if raw["source"] is None or (isinstance(raw["source"], float) and math.isnan(raw["source"])) else str(raw["source"]),
            "_run_id": None if raw["_run_id"] is None or (isinstance(raw["_run_id"], float) and math.isnan(raw["_run_id"])) else str(raw["_run_id"]),
            "_ingested_at": format_iso_utc(raw["_ingested_at"]),
        })

    if not rows:
        return _empty_frame()
    out = pd.DataFrame(rows, columns=COLUMNS)
    out = out.sort_values("_ingested_at", kind="stable", na_position="first")
    return out.drop_duplicates(subset=list(KEY_COLS), keep="last").reset_index(drop=True)


def _to_arrow(df: pd.DataFrame) -> pa.Table:
    records = df.to_dict(orient="records")
    return pa.Table.from_pylist(records, schema=SCHEMA)


def _retry_sleep(attempt: int) -> None:
    time_mod.sleep(min(1.0, 0.05 * (2 ** attempt)) + random.uniform(0.0, 0.04))


def _old_scale_predicate(
    split_replace: Mapping[str, date], replace_from: Optional[date], market: Market | None,
) -> str:
    tz = (market or settings.MARKET_PROFILE).tz
    since = f" AND t.session_date >= {_quote_sql_str(replace_from.isoformat())}" if replace_from else ""
    parts = []
    for ticker, split_date in sorted(split_replace.items()):
        day_after = datetime.combine(split_date + timedelta(days=1), time.min, tzinfo=tz)
        parts.append(
            f"(t.ticker = {_quote_sql_str(ticker.upper())} "
            f"AND t.session_date < {_quote_sql_str(split_date.isoformat())}{since} "
            f"AND to_timestamp(t._ingested_at) < to_timestamp({_quote_sql_str(format_iso_utc(day_after))}))"
        )
    return " OR ".join(parts)


def newest_ingested(bars: pd.DataFrame) -> dict[tuple[str, str], datetime]:
    """Map ``(ticker, session_date)`` to the newest ``_ingested_at`` among ``bars``."""
    out: dict[tuple[str, str], datetime] = {}
    for ticker, day, ingested_at in zip(bars["ticker"], bars["session_date"], bars["_ingested_at"]):
        ts = parse_iso_utc(ingested_at)
        key = (str(ticker), str(day))
        if ts is not None and (key not in out or ts > out[key]):
            out[key] = ts
    return out


def is_superseded(
    row: Mapping[str, object],
    newest: Mapping[tuple[str, str], datetime],
    now: datetime,
    market: Market | None = None,
) -> bool:
    """True when a ``row`` held in memory is from an earlier session and may no longer be right.

    That is: it was fetched on an earlier day (a split may have changed the prices since, and the
    daily job may have removed the session), or the table has a newer answer for the session. The
    day turns over at 09:00 local time, before a split can take effect, so a save around midnight is kept.
    """
    now_local = now.astimezone((market or settings.MARKET_PROFILE).tz)
    day = str(row["session_date"])
    if day >= now_local.date().isoformat():
        return False
    ts = parse_iso_utc(row.get("_ingested_at"))
    if ts is None or _local_date(ts, market) < (now_local - HELD_BARS_DAY_START).date():
        return True
    stored = newest.get((str(row["ticker"]), day))
    return stored is not None and ts < stored


def _drop_superseded(clean: pd.DataFrame, now: datetime, path: Path, market: Market | None) -> pd.DataFrame:
    settled = clean.loc[clean["session_date"] < _local_date(now, market).isoformat()]
    if settled.empty:
        return clean
    newest = newest_ingested(read_bars(
        settled["ticker"].unique().tolist(), settled["session_date"].unique().tolist(), table_path=path
    ))
    keep = [not is_superseded(row, newest, now, market) for row in clean.to_dict(orient="records")]
    return clean.loc[keep].reset_index(drop=True)


def upsert_bars(
    df: pd.DataFrame,
    *,
    split_replace: Optional[Mapping[str, date]] = None,
    replace_from: Optional[date] = None,
    held_until: Optional[datetime] = None,
    table_path: Optional[Path | str] = None,
    lock_path: Optional[Path | str] = None,
    market: Market | None = None,
) -> int:
    """MERGE intraday bars on ``(ticker, interval_min, bar_start)`` under the inter-process lock.

    ``split_replace`` maps a ticker to its split date. In the same commit, its bars from sessions
    before the split (``replace_from`` onwards) that were fetched on or before the split date and are
    not in ``df`` are deleted: they may be on the old price scale, and a mix would show a false jump.

    ``held_until`` is the current time for rows that were held in memory: it leaves out the ones
    ``is_superseded`` rejects, so a late write never brings back bars that a newer answer removed.
    """
    clean = normalize_bars(df, market)
    if clean.empty:
        return 0

    path = Path(table_path) if table_path is not None else table_path_default()
    lpath = Path(lock_path) if lock_path is not None else lock_path_for(path)
    dates = sorted({str(d) for d in clean["session_date"].tolist()})
    date_list = ", ".join(_quote_sql_str(_as_date(d).isoformat()) for d in dates)
    predicate = (
        f"t.session_date IN ({date_list}) "
        "AND t.ticker = s.ticker "
        "AND t.interval_min = s.interval_min "
        "AND t.bar_start = s.bar_start"
    )

    with file_lock(lpath):
        if held_until is not None:
            clean = _drop_superseded(clean, held_until, path, market)
            if clean.empty:
                return 0
        arrow_tbl = _to_arrow(clean)
        for attempt in range(MAX_COMMIT_RETRIES):
            try:
                if not _has_delta_log(path):
                    path.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        write_deltalake(str(path), arrow_tbl, mode="error", partition_by=["session_date"])
                        return len(clean)
                    except (DeltaError, FileExistsError) as exc:
                        if not _has_delta_log(path) and not _is_conflict_error(exc):
                            raise
                dt = DeltaTable(str(path))
                update_pred = (
                    "s._ingested_at IS NOT NULL "
                    "AND (t._ingested_at IS NULL OR to_timestamp(s._ingested_at) >= to_timestamp(t._ingested_at))"
                )
                merge = (
                    dt.merge(arrow_tbl, predicate=predicate, source_alias="s", target_alias="t")
                    .when_matched_update_all(predicate=update_pred)
                    .when_not_matched_insert_all()
                )
                if split_replace:
                    merge = merge.when_not_matched_by_source_delete(
                        predicate=_old_scale_predicate(split_replace, replace_from, market)
                    )
                merge.execute()
                return len(clean)
            except (CommitFailedError, DeltaError, TableNotFoundError) as exc:
                if attempt + 1 >= MAX_COMMIT_RETRIES or not _is_conflict_error(exc):
                    raise
                logger.warning("Intraday Delta conflict on attempt %d; retrying (%s).", attempt + 1, exc)
                _retry_sleep(attempt)
    return len(clean)


def list_partitions(*, table_path: Optional[Path | str] = None) -> list[str]:
    """Return sorted ``session_date`` partition values from the Delta log (no data file scan)."""
    path = Path(table_path) if table_path is not None else table_path_default()
    if not _has_delta_log(path):
        return []
    dt = DeltaTable(str(path))
    actions = pa.table(dt.get_add_actions(flatten=True))
    if actions.num_rows == 0 or "partition.session_date" not in actions.column_names:
        return []
    values = {str(v) for v in actions.column("partition.session_date").to_pylist() if v is not None}
    return sorted(values)


def read_bars(
    tickers: Sequence[str],
    session_dates: Sequence[date | str],
    *,
    interval_min: int = INTERVAL_MIN,
    table_path: Optional[Path | str] = None,
) -> pd.DataFrame:
    """Read rows for specific ``tickers`` and ``session_dates`` partitions (never the whole table)."""
    wanted_tickers = _clean_tickers(tickers)
    wanted_dates = _clean_dates(session_dates)
    if not wanted_tickers or not wanted_dates:
        return _empty_frame()
    path = Path(table_path) if table_path is not None else table_path_default()
    if not _has_delta_log(path):
        return _empty_frame()

    # Push down only the partition column to deltalake: deltalake 1.6.6 can mix string and
    # string_view across merged parquet files, breaking non-partition pyarrow.dataset filters.
    dt = DeltaTable(str(path))
    tbl = dt.to_pyarrow_table(filters=[("session_date", "in", wanted_dates)])
    if tbl.num_rows == 0:
        return _empty_frame()
    mask = pc.and_(
        pc.is_in(tbl["ticker"].cast(pa.string()), value_set=pa.array(wanted_tickers, type=pa.string())),
        pc.equal(tbl["interval_min"].cast(pa.int64()), int(interval_min)),
    )
    tbl = tbl.filter(mask)
    if tbl.num_rows == 0:
        return _empty_frame()
    df = tbl.to_pandas()
    for col in COLUMNS:
        if col not in df.columns:
            df[col] = None
    df = df[list(COLUMNS)].sort_values(["ticker", "bar_start"], kind="stable").reset_index(drop=True)
    return df


def final_sessions(
    tickers: Sequence[str],
    session_dates: Sequence[date | str],
    *,
    interval_min: int = INTERVAL_MIN,
    table_path: Optional[Path | str] = None,
    market: Market | None = None,
) -> dict[str, set[str]]:
    """Map ``ticker -> {session_date}`` for sessions that have at least one FINAL row."""
    df = read_bars(tickers, session_dates, interval_min=interval_min, table_path=table_path)
    out: dict[str, set[str]] = {}
    if df.empty:
        return out
    for ticker, session_date, ingested_at in zip(df["ticker"], df["session_date"], df["_ingested_at"]):
        day = str(session_date)
        t = str(ticker)
        if day in out.get(t, ()) or is_ingested_final(ingested_at, day, market):
            out.setdefault(t, set()).add(day)
    return out


def job_final_sessions(
    tickers: Sequence[str],
    session_dates: Sequence[date | str],
    *,
    today: Optional[date] = None,
    interval_min: int = INTERVAL_MIN,
    table_path: Optional[Path | str] = None,
    market: Market | None = None,
) -> dict[str, set[str]]:
    """Map ``ticker -> {session_date}`` for sessions considered done by the daily job.

    A stored session counts as done when it is FINAL by the timestamp rule (``_ingested_at`` >
    ``session_final_after``) AND either its last bar starts at ``market.last_bar_complete`` or later,
    OR it was ingested on a later local date than the session. A FINAL session dated ``today`` always counts as
    done, so a cut-short answer is asked for again on a later day, not on every run that evening.
    Single table read. A US half day ends early, so it always looks cut short and is asked for once more.
    """
    market = market or settings.MARKET_PROFILE
    df = read_bars(tickers, session_dates, interval_min=interval_min, table_path=table_path)
    out: dict[str, set[str]] = {}
    if df.empty:
        return out
    seen: dict[tuple[str, str], tuple[bool, int, bool]] = {}
    for ticker, session_date, bar_start, ingested_at in zip(
        df["ticker"], df["session_date"], df["bar_start"], df["_ingested_at"]
    ):
        t = str(ticker)
        day_str = str(session_date)
        key = (t, day_str)
        ts = parse_iso_utc(ingested_at)
        final_ok = False
        later_day = False
        if ts is not None:
            day = date.fromisoformat(day_str)
            final_ok = ts > session_final_after(day, market)
            later_day = _local_date(ts, market) > day
        bar_i = int(bar_start)
        prev = seen.get(key)
        if prev is None:
            seen[key] = (final_ok, bar_i, later_day)
        else:
            seen[key] = (prev[0] or final_ok, max(prev[1], bar_i), prev[2] or later_day)
    for (t, day_str), (final_ok, max_bar_start, later_day) in seen.items():
        if not final_ok:
            continue
        if later_day or (today is not None and day_str == today.isoformat()):
            out.setdefault(t, set()).add(day_str)
            continue
        last_bar = datetime.fromtimestamp(max_bar_start, tz=timezone.utc).astimezone(market.tz)
        if last_bar.date() > date.fromisoformat(day_str) or last_bar.time() >= market.last_bar_complete:
            out.setdefault(t, set()).add(day_str)
    return out


def stored_session_ingested(
    tickers: Sequence[str],
    session_dates: Sequence[date | str],
    *,
    interval_min: int = INTERVAL_MIN,
    table_path: Optional[Path | str] = None,
) -> dict[str, dict[str, datetime]]:
    """Map ``ticker -> {session_date: oldest _ingested_at UTC}`` for stored rows in those partitions."""
    df = read_bars(tickers, session_dates, interval_min=interval_min, table_path=table_path)
    out: dict[str, dict[str, datetime]] = {}
    if df.empty:
        return out
    for ticker, session_date, ingested_at in zip(df["ticker"], df["session_date"], df["_ingested_at"]):
        ts = parse_iso_utc(ingested_at)
        if ts is None:
            continue
        t_map = out.setdefault(str(ticker), {})
        day = str(session_date)
        prev = t_map.get(day)
        if prev is None or ts < prev:
            t_map[day] = ts
    return out


def delete_older_than(
    cutoff_date: date | str,
    *,
    table_path: Optional[Path | str] = None,
    lock_path: Optional[Path | str] = None,
) -> int:
    """Delete partitions with ``session_date < cutoff_date``. Returns number of removed partitions."""
    cutoff_str = _as_date(cutoff_date).isoformat()
    path = Path(table_path) if table_path is not None else table_path_default()
    if not _has_delta_log(path):
        return 0
    old = [p for p in list_partitions(table_path=path) if p < cutoff_str]
    if not old:
        return 0

    lpath = Path(lock_path) if lock_path is not None else lock_path_for(path)
    predicate = f"session_date < {_quote_sql_str(cutoff_str)}"
    with file_lock(lpath):
        for attempt in range(MAX_COMMIT_RETRIES):
            try:
                old = [p for p in list_partitions(table_path=path) if p < cutoff_str]
                if not old:
                    return 0
                DeltaTable(str(path)).delete(predicate)
                return len(old)
            except (CommitFailedError, DeltaError) as exc:
                if attempt + 1 >= MAX_COMMIT_RETRIES or not _is_conflict_error(exc):
                    raise
                logger.warning("Intraday Delta delete conflict on attempt %d; retrying (%s).", attempt + 1, exc)
                _retry_sleep(attempt)
    return 0


def _extract_ticker_frame(raw: pd.DataFrame, ticker: str, total_tickers: int) -> Optional[pd.DataFrame]:
    if isinstance(raw.columns, pd.MultiIndex):
        if ticker in raw.columns.get_level_values(0):
            return raw[ticker].copy()
        if ticker in raw.columns.get_level_values(1):
            return raw.xs(ticker, axis=1, level=1).copy()
        return None
    if total_tickers == 1:
        return raw.copy()
    return None


def parse_yf_intraday_frame(
    raw: Optional[pd.DataFrame],
    tickers: Sequence[str],
    *,
    interval_min: int = INTERVAL_MIN,
    run_id: str,
    ingested_at: str,
    source: str = SOURCE_NAME,
    market: Market | None = None,
) -> pd.DataFrame:
    """Convert a ``yf.download(..., interval='5m')`` DataFrame into canonical intraday bar rows."""
    if raw is None or raw.empty or not tickers:
        return _empty_frame()

    records: list[dict[str, object]] = []
    clean_list = [str(t).strip().upper() for t in tickers if str(t).strip()]
    for ticker in clean_list:
        df_t = _extract_ticker_frame(raw, ticker, len(clean_list))
        if df_t is None or df_t.empty:
            continue
        ohlc_present = [c for c in ("Open", "High", "Low", "Close") if c in df_t.columns]
        if not ohlc_present:
            continue
        df_t = df_t.dropna(subset=ohlc_present, how="all")
        if df_t.empty:
            continue
        idx = pd.to_datetime(df_t.index, errors="coerce")
        if idx.tz is None:
            idx_utc = idx.tz_localize("UTC")
        else:
            idx_utc = idx.tz_convert("UTC")
        idx_local = idx_utc.tz_convert((market or settings.MARKET_PROFILE).tz)
        is_idx = settings.is_index_ticker(ticker)

        for pos, (ts_utc, ts_local) in enumerate(zip(idx_utc, idx_local)):
            if pd.isna(ts_utc):
                continue
            row = df_t.iloc[pos]
            records.append({
                "ticker": ticker,
                "bar_start": int(ts_utc.timestamp()),
                "session_date": ts_local.date().isoformat(),
                "interval_min": int(interval_min),
                "open": _finite_or_none(row.get("Open")),
                "high": _finite_or_none(row.get("High")),
                "low": _finite_or_none(row.get("Low")),
                "close": _finite_or_none(row.get("Close")),
                "volume": None if is_idx else _finite_or_none(row.get("Volume")),
                "source": source,
                "_run_id": run_id,
                "_ingested_at": ingested_at,
            })

    if not records:
        return _empty_frame()
    return normalize_bars(pd.DataFrame(records, columns=COLUMNS), market)


def read_daily_nifty_dates(
    *,
    since: date,
    until: Optional[date] = None,
    prices_path: Optional[Path | str] = None,
    market: Market | None = None,
) -> list[date]:
    """Read the market index's session dates from ``bronze_prices`` using partition/ticker pushdown."""
    path = Path(prices_path) if prices_path is not None else Path(settings.TABLE_PATHS["bronze_prices"])
    if not _has_delta_log(path):
        return []
    index = (market or settings.MARKET_PROFILE).index_ticker
    tbl = DeltaTable(str(path)).to_pyarrow_table(columns=["date"], filters=[("ticker", "=", index)])
    if tbl.num_rows == 0:
        return []
    dates_col = tbl["date"].cast(pa.string())
    mask = pc.greater_equal(dates_col, since.isoformat())
    if until is not None:
        mask = pc.and_(mask, pc.less_equal(dates_col, until.isoformat()))
    tbl = tbl.filter(mask)
    if tbl.num_rows == 0:
        return []
    out: set[date] = set()
    for raw in tbl.column("date").to_pylist():
        if raw is None:
            continue
        try:
            out.add(date.fromisoformat(str(raw)[:10]))
        except ValueError:
            continue
    return sorted(out)


def read_daily_splits(
    tickers: Sequence[str],
    *,
    since: date,
    prices_path: Optional[Path | str] = None,
) -> dict[str, list[date]]:
    """Read listed share split dates (``stock_splits != 0, 1``) from ``bronze_prices`` per ticker."""
    wanted = _clean_tickers(tickers)
    if not wanted:
        return {}
    path = Path(prices_path) if prices_path is not None else Path(settings.TABLE_PATHS["bronze_prices"])
    if not _has_delta_log(path):
        return {}
    dt = DeltaTable(str(path))
    cols = set(field.name for field in dt.schema().fields)
    if "stock_splits" not in cols:
        return {}
    tbl = dt.to_pyarrow_table(
        columns=["ticker", "date", "stock_splits"],
        filters=[("ticker", "in", wanted)],
    )
    if tbl.num_rows == 0:
        return {}
    tbl = tbl.filter(pc.greater_equal(tbl["date"].cast(pa.string()), since.isoformat()))
    if tbl.num_rows == 0:
        return {}
    df = tbl.to_pandas()
    seen: dict[str, set[date]] = {}
    for row in df.to_dict(orient="records"):
        ratio = _finite_or_none(row.get("stock_splits"))
        if ratio is None or ratio <= 0 or abs(ratio - 1.0) <= 1e-9:
            continue
        try:
            day = date.fromisoformat(str(row["date"])[:10])
        except ValueError:
            continue
        seen.setdefault(str(row["ticker"]).upper(), set()).add(day)
    return {ticker: sorted(days) for ticker, days in seen.items()}


def read_prev_daily_close(
    ticker: str,
    before_date: date | str,
    *,
    prices_path: Optional[Path | str] = None,
) -> Optional[float]:
    """Close price of ``ticker`` from the last session strictly before ``before_date``, or None."""
    target = _as_date(before_date).isoformat()
    path = Path(prices_path) if prices_path is not None else Path(settings.TABLE_PATHS["bronze_prices"])
    if not _has_delta_log(path):
        return None
    clean_ticker = str(ticker).strip().upper()
    if not clean_ticker:
        return None
    # Restrict to ticker partition first, then filter dates in Arrow.
    tbl = DeltaTable(str(path)).to_pyarrow_table(columns=["date", "close"], filters=[("ticker", "=", clean_ticker)])
    if tbl.num_rows == 0:
        return None
    dates_col = tbl["date"].cast(pa.string())
    tbl = tbl.filter(pc.less(dates_col, target))
    if tbl.num_rows == 0:
        return None
    df = tbl.to_pandas()
    df["close"] = pd.to_numeric(df["close"], errors="coerce")
    df = df.dropna(subset=["date", "close"]).sort_values("date", kind="stable")
    if df.empty:
        return None
    return _finite_or_none(df.iloc[-1]["close"])
