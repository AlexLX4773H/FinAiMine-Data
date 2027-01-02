"""
Run state (NEW_PLAN_06 D5): which date windows each stock, fund or market still needs, and what a run loaded.

The planning functions are pure. The I/O helpers (load_or_bootstrap, bootstrap, recording) write
state/<source>.json, so only job processes, which hold the writer lock, call them. The web app reads the state
through config.store and uses only market_today and wanted_start from here (config.spark_config, imported below,
loads pyspark only inside its Spark functions).
"""

import logging
import os
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

import pandas as pd

from config import settings, store
from config.markets import Market
from config.spark_config import read_delta_table
from config.store import Attempt, ConfigError, KeyRange, RunMark, SourceState

logger = logging.getLogger(__name__)

BHAVCOPY_KEY = "NSE"
MANY = 10  # one stock may have no data; this many without any between them means that the source didn't answer
# source -> (TABLE_PATHS key, key column or None for the one market key, date column)
_BOOTSTRAP_TABLES = {
    "prices": ("bronze_prices", "ticker", "date"),
    "intraday": ("bronze_prices_intraday", "ticker", "session_date"),
    "mutual_funds": ("bronze_mutual_funds", "scheme_code", "date"),
    "bhavcopy": ("bronze_bhavcopy", None, "bhav_date"),
}


def bootstrap_tables(market: Market | None = None) -> dict[str, tuple[str, str | None, str]]:
    """Only expose tables for the selected market's windowed sources."""
    return {source: _BOOTSTRAP_TABLES[source] for source in store.windowed_sources(market)}


@dataclass(frozen=True)
class Window:
    """Fetch these keys from start to end (both inclusive)."""
    start: date
    end: date
    keys: Tuple[str, ...]


def market_today(market: Market | None = None) -> date:
    """Today's date in the market's own time zone (the process's market by default)."""
    return datetime.now((market or settings.MARKET_PROFILE).tz).date()


def wanted_start(today: date, years: int) -> date:
    """today minus `years` calendar years (29 February becomes 28 February)."""
    try:
        return today.replace(year=today.year - years)
    except ValueError:
        return today.replace(year=today.year - years, day=28)


def _spans(kr: Optional[KeyRange], start: date, today: date, overlap_days: int,
           force_backfill: bool) -> List[Tuple[date, date]]:
    if kr is None or force_backfill:
        return [(start, today)]
    forward = (min(kr.last_date - timedelta(days=overlap_days), today), today)
    if start >= kr.covered_from:
        return [forward]
    backward = (start, kr.covered_from - timedelta(days=1))
    if backward[1] >= forward[0] - timedelta(days=1):  # they touch or overlap: one window
        return [(start, today)]
    return [backward, forward]


def plan_windows(keys: Sequence[str], state: Mapping[str, KeyRange], today: date, backfill_years: int,
                 overlap_days: int, force_backfill: bool = False) -> List[Window]:
    """The windows to fetch; keys with exactly the same window share one."""
    start = wanted_start(today, backfill_years)
    groups: Dict[Tuple[date, date], List[str]] = {}
    for key in dict.fromkeys(keys):
        for span in _spans(state.get(key), start, today, overlap_days, force_backfill):
            groups.setdefault(span, []).append(key)
    return [Window(s, e, tuple(sorted(ks))) for (s, e), ks in sorted(groups.items())]


def apply_results(state: Mapping[str, KeyRange], windows: Sequence[Window],
                  loaded: Mapping[str, Tuple[date, date]]) -> Tuple[Dict[str, KeyRange], List[str]]:
    """The new state after a successful upsert, and the planned keys that got no rows.

    loaded: key -> (first, last) row date this run. A key with rows gets last_date = the later of its old value and
    its newest row, and covered_from = the earliest window start planned for it (or the first row, if earlier).
    A key without rows keeps its old state: missing data stays missing.
    """
    starts: Dict[str, date] = {}
    for w in windows:
        for key in w.keys:
            starts[key] = min(starts.get(key, w.start), w.start)
    new = dict(state)
    no_data = []
    for key, start in starts.items():
        if key not in loaded:
            no_data.append(key)
            continue
        first, last = loaded[key]
        old = state.get(key)
        covered = min(start, first) if old is None else min(old.covered_from, start, first)
        newest = last if old is None else max(old.last_date, last)
        new[key] = KeyRange(covered_from=covered, last_date=newest)
    return new, sorted(no_data)


def loaded_ranges(df: pd.DataFrame, key_col: str, date_col: str) -> Dict[str, Tuple[date, date]]:
    """key -> (first, last) date present in a frame of loaded rows."""
    return {k: (r.covered_from, r.last_date) for k, r in bootstrap_from_frame(df, key_col, date_col).items()}


def period_windows(keys: Sequence[str], loaded: Mapping[str, Tuple[date, date]], today: date) -> List[Window]:
    """Windows for a fetch that wasn't planned from the state (--period, or a fund's latest quote): each key's
    window starts at its first loaded row, so apply_results moves covered_from only to data that was loaded."""
    return [Window(loaded[k][0] if k in loaded else today, today, (k,)) for k in dict.fromkeys(keys)]


def plan_sessions(last_date: Optional[date], today: date, backfill_sessions: int, overlap_days: int,
                  max_per_run: int) -> List[date]:
    """Bhavcopy days to fetch, oldest first: weekdays from last_date − overlap (or the newest backfill_sessions
    weekdays when there's no state), at most max_per_run of them, so a long gap fills over several runs."""
    if last_date is None:
        days: List[date] = []
        d = today
        while len(days) < backfill_sessions:
            if d.weekday() < 5:
                days.append(d)
            d -= timedelta(days=1)
        days.reverse()
    else:
        days = []
        d = last_date - timedelta(days=overlap_days)
        while d <= today:
            if d.weekday() < 5:
                days.append(d)
            d += timedelta(days=1)
    return days[:max_per_run]


def bootstrap_from_frame(df: pd.DataFrame, key_col: str, date_col: str) -> Dict[str, KeyRange]:
    """The first and last date per key in a frame (rows with no usable date are left out)."""
    if df is None or df.empty or key_col not in df.columns or date_col not in df.columns:
        return {}
    frame = pd.DataFrame({"k": df[key_col].astype(str),
                          "d": pd.to_datetime(df[date_col], errors="coerce")}).dropna()
    if frame.empty:
        return {}
    spans = frame.groupby("k")["d"].agg(["min", "max"])
    return {str(k): KeyRange(covered_from=row["min"].date(), last_date=row["max"].date())
            for k, row in spans.iterrows()}


# ------------------------------------------------------------------ I/O (jobs only)
REBUILD_HINT = "fix the file, or run the job \"Rebuild run state from tables\""


def _load_or_fresh(source: str) -> SourceState:
    """The source's state, or a new one (with a warning) when its file is broken: used where the file's run
    records are all that would be lost, never to decide what to fetch."""
    try:
        return store.load_state(source)
    except ConfigError as e:
        logger.warning("Replacing the broken state/%s.json (%s).", source, e)
        return SourceState(source=source)


def _load_for_record(source: str, keys_known: bool) -> SourceState:
    """The state a step's result is written into. A broken file of a source that loads by date is replaced only
    when the step brings the full new key map; otherwise it stays (and stops runs) rather than lose its dates."""
    if source in store.windowed_sources() and not keys_known:
        return store.load_state(source)
    return _load_or_fresh(source)


def bootstrap(source: str, write: bool = True) -> SourceState:
    """Rebuild a windowed source's keys from its Bronze table, keeping its run records (unless the file is broken)."""
    table_key, key_col, date_col = bootstrap_tables()[source]
    df = read_delta_table(settings.TABLE_PATHS[table_key], columns=[c for c in (key_col, date_col) if c])
    if key_col is None and not df.empty:
        df = df.assign(_market=BHAVCOPY_KEY)
    keys = bootstrap_from_frame(df, key_col or "_market", date_col)
    state = _load_or_fresh(source)
    state.keys = keys
    if write:
        store.save_state(source, state)
        logger.info("Rebuilt %s run state from %s (%d keys).", source, table_key, len(keys))
    return state


def load_or_bootstrap(source: str) -> SourceState:
    """A source's state. With no state file yet, it is built from the Bronze table first (an upgrade must not
    refetch years of history). An existing file is never rebuilt, even an empty one: that is a reset."""
    if store.has_state(source) or source not in store.windowed_sources():
        try:
            return store.load_state(source)
        except ConfigError as e:  # never guess the dates: a wrong guess refetches years, or skips them
            raise ConfigError(f"{e} ({REBUILD_HINT})", e.name, e.errors) from None
    state = bootstrap(source, write=False)
    if state.keys:
        store.save_state(source, state)
        logger.info("Bootstrapped %s run state from %s (%d keys).", source, bootstrap_tables()[source][0], len(state.keys))
    return state


class NothingLoaded(RuntimeError):
    """A source answered for none of the many stocks asked for."""


def refuse_nothing(what: str, asked: int) -> None:
    """For a step that got no rows at all: an error when it asked for many stocks, so the run doesn't pass as good."""
    if asked >= MANY:
        raise NothingLoaded(f"no {what} came back for any of {asked} stocks: no internet, or the source is refusing")


@dataclass
class Recording:
    """What a step reports: rows written, the new keys state (windowed sources) and keys that returned nothing."""
    rows: Optional[int] = None
    keys: Optional[Dict[str, KeyRange]] = None
    no_data: List[str] = field(default_factory=list)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _first_line(e: BaseException) -> str:
    text = str(e).strip().splitlines()[0] if str(e).strip() else ""
    return f"{type(e).__name__}: {text}"[:500] if text else type(e).__name__


@contextmanager
def recording(source: str, run_id: str) -> Iterator[Recording]:
    """Record a step's last success, or its failure (then raise again). Keys change only on success."""
    rec = Recording()
    job_run_id = os.environ.get("FINAIMINE_JOB_RUN_ID") or None
    try:
        yield rec
    except Exception as e:
        try:
            state = _load_for_record(source, keys_known=False)
            state.last_attempt = Attempt(run_id=run_id, job_run_id=job_run_id, finished_at=_now(), status="failed",
                                         error=_first_line(e))
            store.save_state(source, state)
        except Exception:
            logger.exception("Could not record the failure of %s in its run state.", source)
        raise
    state = _load_for_record(source, keys_known=rec.keys is not None)
    if rec.keys is not None:
        state.keys = rec.keys
    now = _now()
    state.last_success = RunMark(run_id=run_id, job_run_id=job_run_id, finished_at=now, rows=rec.rows)
    state.last_attempt = Attempt(run_id=run_id, job_run_id=job_run_id, finished_at=now, status="succeeded",
                                 no_data=rec.no_data)
    store.save_state(source, state)
