"""Live 5-minute intraday price service for the web process (no pyspark).

Serves tracked stocks from ``bronze_prices_intraday`` with an in-memory live overlay:
- Refreshes once per minute only while someone views a 1/2/5-session chart during open market hours.
- Fetches once after close when a wanted session is over and not yet FINAL (``_ingested_at``
  after ``market.final`` that day).
- Single-flight per ticker, one rate cap (30 calls/min) for every country together, 10 s timeout, and back-off (1, 2, 5, 15 min).
- Holiday / no bars 15 minutes after the open: cooldown (15 min), showing the latest stored sessions instead.
- Batches finished bars (bar end at least 60 s ago) into one Delta merge every 5 minutes, when a
  session becomes FINAL, and on shutdown. Forming bars stay in memory only.

One service serves one country. The web process runs one per country, so the market is always passed on
from here and never taken from the process's settings. They share one ``YahooBudget``. The US one is made with
``fetch_when_closed=False``: outside its market hours it shows what is stored and leaves the rest to the night's job.
"""

from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
import logging
from pathlib import Path
import threading
import time as time_mod
from typing import Callable, Optional, Sequence

import pandas as pd
import yfinance as yf

from config import settings as cfg
from config import store as config_store
from config.markets import IN, Market
from config.store import ConfigError
from etl import intraday_store
from jobrunner.platform.calc import round_price
from jobrunner.platform.schemas import IntradayBar, StockIntraday

logger = logging.getLogger(__name__)

VALID_SESSIONS = (1, 2, 5)
REFRESH_INTERVAL_S = 60.0
GLOBAL_CAP_PER_MIN = 30
GLOBAL_WINDOW_S = 60.0
FETCH_TIMEOUT_S = 10.0
BACKOFF_STEPS_S: tuple[int, ...] = (60, 120, 300, 900)
HOLIDAY_CHECK_AFTER_OPEN = timedelta(minutes=15)
HOLIDAY_COOLDOWN_S = 900.0
FLUSH_INTERVAL_S = 300.0
FINISHED_LAG_S = 60.0
SESSIONS_CACHE_TTL_S = 30.0
LOOKBACK_DAYS = 60
KEEP_LIVE_S = 10 * 86_400  # in-memory bars older than the longest chart are dropped
REFRESH_AFTER_OPEN = timedelta(minutes=1)  # when the first bar of a session exists
SOURCE_LABEL = "bronze_prices_intraday"


def _default_now() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _after_open(market: Market, delay: timedelta) -> time:
    return (datetime.combine(date.min, market.open) + delay).time()


def is_market_open(now_utc: datetime, market: Market) -> bool:
    """True on Mon-Fri from the market's open until just before its close, in its own time."""
    local = _as_utc(now_utc).astimezone(market.tz)
    if local.weekday() >= 5:
        return False
    return market.open <= local.time() < market.close


def next_weekday_open_ist(now_utc: datetime, market: Market) -> datetime:
    """One minute after the market's next weekday open (today if that is still ahead), in its own time."""
    local = _as_utc(now_utc).astimezone(market.tz)
    refresh_time = _after_open(market, REFRESH_AFTER_OPEN)
    candidate = local.date()
    if candidate.weekday() < 5 and local.time() < refresh_time:
        return datetime.combine(candidate, refresh_time, tzinfo=market.tz)
    candidate += timedelta(days=1)
    while candidate.weekday() >= 5:
        candidate += timedelta(days=1)
    return datetime.combine(candidate, refresh_time, tzinfo=market.tz)


def default_fetcher(ticker: str, start: date, end: date) -> Optional[pd.DataFrame]:
    """Fetch 5-minute bars for one ticker over ``[start, end]`` inclusive via yfinance."""
    return yf.download(
        tickers=[ticker],
        start=start.isoformat(),
        end=(end + timedelta(days=1)).isoformat(),
        interval=f"{intraday_store.INTERVAL_MIN}m",
        group_by="ticker",
        auto_adjust=False,
        threads=False,
        progress=False,
    )


class YahooBudget:
    """How many calls to Yahoo all live services may start together in a minute."""

    def __init__(self, per_min: int = GLOBAL_CAP_PER_MIN) -> None:
        self._per_min = per_min
        self._lock = threading.Lock()
        self._call_times: deque[float] = deque()

    def reserve(self, now_mono: float) -> Optional[float]:
        """Take one call; return the seconds to wait when none is left, else None."""
        with self._lock:
            while self._call_times and (now_mono - self._call_times[0]) >= GLOBAL_WINDOW_S:
                self._call_times.popleft()
            if len(self._call_times) >= self._per_min:
                return max(1.0, GLOBAL_WINDOW_S - (now_mono - self._call_times[0]))
            self._call_times.append(now_mono)
            return None


class _FetchTimeout(TimeoutError):
    """A fetch that timed out; its error is already recorded."""


@dataclass
class _TickerState:
    lock: threading.Lock = field(default_factory=threading.Lock)
    last_fetch_mono: Optional[float] = None
    last_fetch_utc: Optional[datetime] = None
    error_count: int = 0
    backoff_until_mono: Optional[float] = None
    backoff_until_utc: Optional[datetime] = None
    holiday_date: Optional[str] = None
    holiday_until_mono: Optional[float] = None
    holiday_until_utc: Optional[datetime] = None
    live_bars: dict[int, dict[str, object]] = field(default_factory=dict)
    final_in_memory: set[str] = field(default_factory=set)
    closed_attempted: set[str] = field(default_factory=set)
    inflight_future: Optional[Future] = None


class IntradayLiveService:
    """One shared instance per country in the web process (``app.state.intraday_live`` and ``us_intraday_live``)."""

    def __init__(
        self,
        *,
        fetcher: Optional[Callable[[str, date, date], Optional[pd.DataFrame]]] = None,
        now_fn: Callable[[], datetime] = _default_now,
        mono_fn: Callable[[], float] = time_mod.monotonic,
        live_enabled_fn: Optional[Callable[[], bool]] = None,
        table_path: Optional[Path | str] = None,
        prices_path: Optional[Path | str] = None,
        lock_path: Optional[Path | str] = None,
        refresh_interval_s: float = REFRESH_INTERVAL_S,
        global_cap_per_min: int = GLOBAL_CAP_PER_MIN,
        timeout_s: float = FETCH_TIMEOUT_S,
        flush_interval_s: float = FLUSH_INTERVAL_S,
        market: Market = IN,
        budget: Optional[YahooBudget] = None,
        fetch_when_closed: bool = True,
    ) -> None:
        self.market = self._market = market
        self.budget = budget if budget is not None else YahooBudget(global_cap_per_min)
        self.fetch_when_closed = fetch_when_closed
        table_paths = cfg.table_paths_for(market)
        self._fetcher = fetcher or default_fetcher
        self._now_fn = now_fn
        self._mono_fn = mono_fn
        self._live_enabled_fn = live_enabled_fn or self._default_live_enabled
        self._table_path = Path(table_path if table_path is not None else table_paths[SOURCE_LABEL])
        self._prices_path = Path(prices_path if prices_path is not None else table_paths["bronze_prices"])
        self._lock_path = Path(lock_path) if lock_path is not None else None
        self._refresh_interval_s = refresh_interval_s
        self._timeout_s = timeout_s
        self._flush_interval_s = flush_interval_s

        self._states_lock = threading.Lock()
        self._states: dict[str, _TickerState] = {}
        self._pending_lock = threading.Lock()
        self._pending: dict[tuple[str, int, int], dict[str, object]] = {}
        self._flush_lock = threading.Lock()
        self._last_flush_mono: float = self._mono_fn()
        self._flush_stop = threading.Event()
        self._flush_thread: Optional[threading.Thread] = None
        self._inflight_lock = threading.Lock()
        self._sessions_lock = threading.Lock()
        self._sessions_cache: Optional[tuple[float, date, list[str]]] = None
        self._executor = ThreadPoolExecutor(max_workers=8, thread_name_prefix="intraday-live")
        self._closed = False

    def start(self) -> None:
        """Start the background flush thread (idempotent). Never calls Yahoo."""
        if self._closed or (self._flush_thread is not None and self._flush_thread.is_alive()):
            return
        self._flush_stop.clear()
        self._flush_thread = threading.Thread(
            target=self._flush_loop,
            name="intraday-live-flush",
            daemon=True,
        )
        self._flush_thread.start()

    def _flush_loop(self) -> None:
        while not self._flush_stop.wait(timeout=self._flush_interval_s):
            try:
                self.flush(force=True)
            except Exception:
                logger.exception("Intraday live background flush failed; will retry next interval.")

    def _default_live_enabled(self) -> bool:
        try:
            ingestion = config_store.load("ingestion", market=self._market)
        except (ConfigError, OSError):
            return False
        return bool(ingestion.sources.intraday.enabled and ingestion.sources.intraday.live)

    def _state(self, ticker: str) -> _TickerState:
        with self._states_lock:
            st = self._states.get(ticker)
            if st is None:
                st = _TickerState()
                self._states[ticker] = st
            return st

    def _now(self) -> tuple[datetime, float]:
        return _as_utc(self._now_fn()), self._mono_fn()

    def _known_sessions(self, today: date, now_mono: float) -> list[str]:
        with self._sessions_lock:
            if self._sessions_cache is not None:
                cached_at, cached_day, cached = self._sessions_cache
                if cached_day == today and (now_mono - cached_at) < SESSIONS_CACHE_TTL_S:
                    return list(cached)
        tpath = self._table_path
        ppath = self._prices_path
        parts = set(intraday_store.list_partitions(table_path=tpath))
        oldest = today - timedelta(days=LOOKBACK_DAYS - 1)
        daily = {
            d.isoformat()
            for d in intraday_store.read_daily_nifty_dates(
                since=oldest, until=today, prices_path=ppath, market=self._market
            )
        }
        today_iso = today.isoformat()
        combined = sorted(d for d in (parts | daily) if d <= today_iso)
        with self._sessions_lock:
            self._sessions_cache = (now_mono, today, combined)
        return list(combined)

    def _invalidate_sessions_cache(self) -> None:
        with self._sessions_lock:
            self._sessions_cache = None

    def _in_backoff(self, st: _TickerState, now_mono: float) -> bool:
        return st.backoff_until_mono is not None and now_mono < st.backoff_until_mono

    def _in_holiday(self, st: _TickerState, today_iso: str, now_mono: float) -> bool:
        return (
            st.holiday_date == today_iso
            and st.holiday_until_mono is not None
            and now_mono < st.holiday_until_mono
        )

    def _record_error(self, st: _TickerState, now_utc: datetime, now_mono: float) -> None:
        st.error_count += 1
        step = BACKOFF_STEPS_S[min(st.error_count - 1, len(BACKOFF_STEPS_S) - 1)]
        st.backoff_until_mono = now_mono + step
        st.backoff_until_utc = now_utc + timedelta(seconds=step)

    def _clear_error(self, st: _TickerState) -> None:
        st.error_count = 0
        st.backoff_until_mono = None
        st.backoff_until_utc = None

    def _candidate_sessions(
        self,
        known: Sequence[str],
        today_iso: str,
        market_open: bool,
        in_holiday: bool,
        sessions_count: int,
    ) -> list[str]:
        candidates = list(known)
        if market_open and not in_holiday:
            if today_iso not in candidates:
                candidates.append(today_iso)
                candidates.sort()
        elif in_holiday:
            candidates = [d for d in candidates if d != today_iso]
        return candidates[-sessions_count:] if sessions_count > 0 else []

    def _plan_fetch(
        self,
        st: _TickerState,
        wanted: Sequence[str],
        final_map: set[str],
        today: date,
        now_utc: datetime,
        now_mono: float,
        market_open: bool,
    ) -> Optional[tuple[date, date, bool]]:
        """Return ``(start, end, include_today_live)`` or None if no Yahoo call is needed."""
        if not market_open and not self.fetch_when_closed:
            return None
        today_iso = today.isoformat()
        unfinal_closed = [
            date.fromisoformat(d)
            for d in wanted
            if now_utc > intraday_store.session_final_after(d, self._market)
            and d not in final_map
            and d not in st.final_in_memory
            and d not in st.closed_attempted
        ]
        need_today = (
            market_open
            and not self._in_holiday(st, today_iso, now_mono)
            and (st.last_fetch_mono is None or (now_mono - st.last_fetch_mono) >= self._refresh_interval_s)
        )
        if not unfinal_closed and not need_today:
            return None
        if unfinal_closed and need_today:
            return (min(min(unfinal_closed), today), today, True)
        if unfinal_closed:
            return (min(unfinal_closed), max(unfinal_closed), False)
        return (today, today, True)

    def _has_inflight(self, st: _TickerState) -> bool:
        with self._inflight_lock:
            # Not `fut.done()`: a late answer is done before its bars are stored, and a new call
            # in that gap could be overwritten by the older answer.
            return st.inflight_future is not None

    def _clear_inflight(self, st: _TickerState, future: Future) -> None:
        with self._inflight_lock:
            if st.inflight_future is future:
                st.inflight_future = None

    def _run_fetch(
        self,
        st: _TickerState,
        ticker: str,
        start: date,
        end: date,
        already_final: set[str],
    ) -> Optional[pd.DataFrame]:
        asked_utc, asked_mono = self._now()
        future = self._executor.submit(self._fetcher, ticker, start, end)
        try:
            return future.result(timeout=self._timeout_s)
        except FuturesTimeoutError as exc:
            # Recorded before the callback is attached: the answer may arrive right now and clear it.
            self._record_error(st, asked_utc, asked_mono)
            st.last_fetch_mono = asked_mono
            if not future.cancel():
                # Only a timed-out fetch outlives st.lock; until then other viewers wait on the lock.
                with self._inflight_lock:
                    st.inflight_future = future
                final_snapshot = set(already_final)

                def _on_done(done_fut: Future) -> None:
                    try:
                        if not done_fut.cancelled():
                            err = done_fut.exception()
                            if err is not None:
                                logger.warning("Timed-out intraday fetch for %s failed: %s", ticker, err)
                            else:
                                raw = done_fut.result()
                                fetch_utc, fetch_mono = self._now()
                                # Stamped with the time it was asked for: a late answer holds old prices.
                                became_final, dates_seen = self._absorb_frame(
                                    st, ticker, raw, asked_utc, final_snapshot, (start, end)
                                )
                                if dates_seen:
                                    self._clear_error(st)
                                    st.last_fetch_mono = fetch_mono
                                    st.last_fetch_utc = fetch_utc
                                if became_final or self._closed:
                                    self.flush(force=True)
                    except Exception:
                        logger.exception("Failed handling late intraday fetch result for %s.", ticker)
                    finally:
                        self._clear_inflight(st, done_fut)

                future.add_done_callback(_on_done)
            raise _FetchTimeout(f"Intraday fetch timed out after {self._timeout_s:.0f}s for {ticker}") from exc

    @staticmethod
    def _is_newer(row: dict[str, object], held: Optional[dict[str, object]]) -> bool:
        """True unless ``held`` was fetched after ``row``."""
        if held is None:
            return True
        held_ts = intraday_store.parse_iso_utc(held.get("_ingested_at"))
        row_ts = intraday_store.parse_iso_utc(row.get("_ingested_at"))
        return held_ts is None or (row_ts is not None and row_ts >= held_ts)

    def _has_bars_for(self, st: _TickerState, ticker: str, day_iso: str) -> bool:
        with self._pending_lock:
            if any(str(row["session_date"]) == day_iso for row in st.live_bars.values()):
                return True
        return not intraday_store.read_bars([ticker], [day_iso], table_path=self._table_path).empty

    def _absorb_frame(
        self,
        st: _TickerState,
        ticker: str,
        raw: Optional[pd.DataFrame],
        fetch_utc: datetime,
        already_final: set[str],
        fetched_range: tuple[date, date],
    ) -> tuple[bool, set[str]]:
        """Store returned bars in memory, queue finished bars, return ``(became_final, dates_seen)``."""
        parsed = intraday_store.parse_yf_intraday_frame(
            raw,
            [ticker],
            run_id="live",
            ingested_at=fetch_utc.isoformat(),
            market=self._market,
        )
        if parsed.empty:
            return False, set()

        fetch_epoch = fetch_utc.timestamp()
        became_final = False
        dates_seen: set[str] = set()
        records = parsed.to_dict(orient="records")
        with self._pending_lock:
            final_before = set(already_final) | set(st.final_in_memory)
            for old in [t for t in st.live_bars if fetch_epoch - t > KEEP_LIVE_S]:
                del st.live_bars[old]
            for row in records:
                bar_start = int(row["bar_start"])
                session_date = str(row["session_date"])
                if session_date in final_before:
                    continue
                dates_seen.add(session_date)
                if self._is_newer(row, st.live_bars.get(bar_start)):
                    st.live_bars[bar_start] = row
                bar_end = bar_start + intraday_store.BAR_SECONDS
                if (fetch_epoch - bar_end) >= FINISHED_LAG_S:
                    key = (ticker, intraday_store.INTERVAL_MIN, bar_start)
                    if self._is_newer(row, self._pending.get(key)):
                        self._pending[key] = row
                    if session_date not in st.final_in_memory:
                        if fetch_utc > intraday_store.session_final_after(session_date, self._market):
                            st.final_in_memory.add(session_date)
                            became_final = True
        return became_final, dates_seen

    def _read_merged_bars(
        self,
        ticker: str,
        st: _TickerState,
        shown_sessions: Sequence[str],
    ) -> tuple[pd.DataFrame, dict[int, dict[str, object]], Optional[str]]:
        # Memory first: a flush moves bars from memory to the table, so this order never misses one.
        with self._pending_lock:
            live_rows = list(st.live_bars.values())
        tpath = self._table_path
        stored_df = intraday_store.read_bars([ticker], shown_sessions, table_path=tpath)
        newest = intraday_store.newest_ingested(stored_df)
        now_utc, _ = self._now()
        merged: dict[int, dict[str, object]] = {}
        latest_ingested: Optional[datetime] = None

        def _put(row: dict[str, object]) -> None:
            nonlocal latest_ingested
            bar_start = int(row["bar_start"])
            incoming_ts = intraday_store.parse_iso_utc(row.get("_ingested_at"))
            existing = merged.get(bar_start)
            if existing is not None:
                existing_ts = intraday_store.parse_iso_utc(existing.get("_ingested_at"))
                if incoming_ts is None:
                    return
                if existing_ts is not None and incoming_ts < existing_ts:
                    return
            merged[bar_start] = row
            if incoming_ts is not None and (latest_ingested is None or incoming_ts > latest_ingested):
                latest_ingested = incoming_ts

        if not stored_df.empty:
            for row in stored_df.to_dict(orient="records"):
                _put(row)

        shown_set = set(shown_sessions)
        for row in live_rows:
            if str(row["session_date"]) in shown_set and not intraday_store.is_superseded(
                row, newest, now_utc, self._market
            ):
                _put(row)

        updated_at = latest_ingested.isoformat() if latest_ingested is not None else None
        return stored_df, merged, updated_at

    def _final_dates_from_frame(self, df: pd.DataFrame) -> set[str]:
        if df.empty:
            return set()
        out: set[str] = set()
        for session_date, ingested_at in zip(df["session_date"], df["_ingested_at"]):
            day = str(session_date)
            if day not in out and intraday_store.is_ingested_final(ingested_at, day, self._market):
                out.add(day)
        return out

    def _next_refresh_at(
        self,
        *,
        live_enabled: bool,
        market_open: bool,
        delayed_until: Optional[datetime],
        holiday_until: Optional[datetime],
        st: _TickerState,
        now_utc: datetime,
        today: date,
        today_final: bool,
    ) -> Optional[str]:
        if not live_enabled:
            return None
        if delayed_until is not None:
            return delayed_until.isoformat()
        if holiday_until is not None:
            return holiday_until.isoformat()
        if market_open:
            if st.last_fetch_utc is not None:
                candidate = st.last_fetch_utc + timedelta(seconds=self._refresh_interval_s)
                if candidate > now_utc:
                    return candidate.isoformat()
            return (now_utc + timedelta(seconds=self._refresh_interval_s)).isoformat()

        local = now_utc.astimezone(self._market.tz)
        if (
            local.weekday() < 5
            and self._market.close <= local.time() <= self._market.final
            and not today_final
        ):
            return (intraday_store.session_final_after(today, self._market) + timedelta(seconds=5)).isoformat()
        return next_weekday_open_ist(now_utc, self._market).isoformat()

    def get(self, ticker: str, sessions: int = 1, *, symbol: Optional[str] = None) -> StockIntraday:
        """Return 5-minute bars for ``ticker`` over the last ``sessions`` (1, 2, or 5) sessions."""
        if sessions not in VALID_SESSIONS:
            raise ValueError("sessions must be 1, 2, or 5")
        clean_ticker = ticker.strip().upper()
        out_symbol = (symbol or clean_ticker.removesuffix(".NS").removesuffix(".BO")).upper()
        is_idx = cfg.is_index_ticker(clean_ticker)

        now_utc, now_mono = self._now()
        today = now_utc.astimezone(self._market.tz).date()
        today_iso = today.isoformat()
        market_open = is_market_open(now_utc, self._market)
        live_enabled = self._live_enabled_fn()
        st = self._state(clean_ticker)

        known = self._known_sessions(today, now_mono)
        in_holiday = self._in_holiday(st, today_iso, now_mono)
        wanted = self._candidate_sessions(known, today_iso, market_open, in_holiday, sessions)

        tpath = self._table_path
        final_map = intraday_store.final_sessions(
            [clean_ticker], wanted, table_path=tpath, market=self._market
        ).get(clean_ticker, set())

        delayed_until: Optional[datetime] = None
        capped = False
        holiday_until: Optional[datetime] = st.holiday_until_utc if in_holiday else None

        if live_enabled:
            if self._has_inflight(st):
                delayed_until = (
                    st.backoff_until_utc
                    if (st.backoff_until_utc is not None and st.backoff_until_utc > now_utc)
                    else now_utc + timedelta(seconds=5)
                )
            elif self._in_backoff(st, now_mono):
                delayed_until = st.backoff_until_utc
            else:
                plan = self._plan_fetch(st, wanted, final_map, today, now_utc, now_mono, market_open)
                if plan is not None:
                    acquired = st.lock.acquire(timeout=self._timeout_s + 2.0)
                    if acquired:
                        try:
                            now_utc, now_mono = self._now()
                            if self._has_inflight(st):
                                delayed_until = (
                                    st.backoff_until_utc
                                    if (st.backoff_until_utc is not None and st.backoff_until_utc > now_utc)
                                    else now_utc + timedelta(seconds=5)
                                )
                            elif self._in_backoff(st, now_mono):
                                delayed_until = st.backoff_until_utc
                            else:
                                in_holiday = self._in_holiday(st, today_iso, now_mono)
                                wanted = self._candidate_sessions(known, today_iso, market_open, in_holiday, sessions)
                                final_map = intraday_store.final_sessions(
                                    [clean_ticker], wanted, table_path=tpath, market=self._market
                                ).get(clean_ticker, set())
                                plan = self._plan_fetch(st, wanted, final_map, today, now_utc, now_mono, market_open)
                                if plan is not None:
                                    start, end, include_today = plan
                                    wait_s = self.budget.reserve(now_mono)
                                    if wait_s is not None:
                                        capped = True
                                        delayed_until = now_utc + timedelta(seconds=wait_s)
                                    else:
                                        try:
                                            raw = self._run_fetch(st, clean_ticker, start, end, final_map)
                                        except Exception as exc:
                                            logger.warning("Intraday live fetch failed for %s: %s", clean_ticker, exc)
                                            if not isinstance(exc, _FetchTimeout):
                                                self._record_error(st, now_utc, now_mono)
                                                st.last_fetch_mono = now_mono
                                            delayed_until = st.backoff_until_utc
                                        else:
                                            fetch_utc, fetch_mono = self._now()
                                            st.last_fetch_mono = fetch_mono
                                            st.last_fetch_utc = fetch_utc
                                            became_final, dates_seen = self._absorb_frame(
                                                st, clean_ticker, raw, fetch_utc, final_map, (start, end)
                                            )
                                            if dates_seen:
                                                self._clear_error(st)
                                            elif not include_today:
                                                # yfinance hides errors: an empty answer may be a failure, so wait and ask again.
                                                self._record_error(st, fetch_utc, fetch_mono)
                                                delayed_until = st.backoff_until_utc
                                            # Track closed sessions checked once so illiquid gaps don't loop.
                                            for d in wanted if dates_seen else ():
                                                if (
                                                    fetch_utc > intraday_store.session_final_after(d, self._market)
                                                    and d not in final_map
                                                    and d not in st.final_in_memory
                                                ):
                                                    st.closed_attempted.add(d)
                                            # Holiday / no trades soon after the open: cooldown.
                                            local_now = fetch_utc.astimezone(self._market.tz)
                                            if (
                                                include_today
                                                and today_iso not in dates_seen
                                                and self._has_bars_for(st, clean_ticker, today_iso)
                                            ):
                                                # The market traded today, so this answer is a hidden error, not a holiday.
                                                self._record_error(st, fetch_utc, fetch_mono)
                                                delayed_until = st.backoff_until_utc
                                            elif (
                                                include_today
                                                and today_iso not in dates_seen
                                                and local_now.time() >= _after_open(self._market, HOLIDAY_CHECK_AFTER_OPEN)
                                            ):
                                                st.holiday_date = today_iso
                                                st.holiday_until_mono = fetch_mono + HOLIDAY_COOLDOWN_S
                                                st.holiday_until_utc = fetch_utc + timedelta(seconds=HOLIDAY_COOLDOWN_S)
                                                in_holiday = True
                                                holiday_until = st.holiday_until_utc
                                                wanted = self._candidate_sessions(known, today_iso, market_open, True, sessions)
                                            if became_final or self._closed:
                                                self.flush(force=True)
                                            elif (fetch_mono - self._last_flush_mono) >= self._flush_interval_s:
                                                self.flush(force=False)
                        finally:
                            st.lock.release()
                    else:
                        delayed_until = now_utc + timedelta(seconds=5)

        # Build response from stored + in-memory overlay.
        stored_df, merged, updated_at = self._read_merged_bars(clean_ticker, st, wanted)
        shown_sessions = sorted({str(row["session_date"]) for row in merged.values()})
        if not shown_sessions:
            shown_sessions = list(wanted)
        # Keep at most the requested number of sessions (newest).
        if len(shown_sessions) > sessions:
            shown_sessions = shown_sessions[-sessions:]
            allowed = set(shown_sessions)
            merged = {k: v for k, v in merged.items() if str(v["session_date"]) in allowed}

        bars = [
            IntradayBar(
                t=int(bar_start),
                open=round_price(row.get("open")),
                high=round_price(row.get("high")),
                low=round_price(row.get("low")),
                close=round_price(row.get("close")),
                volume=None if is_idx else round_price(row.get("volume")),
            )
            for bar_start, row in sorted(merged.items())
        ]

        prev_close: Optional[float] = None
        if shown_sessions:
            prev_close = round_price(
                intraday_store.read_prev_daily_close(
                    clean_ticker, shown_sessions[0], prices_path=self._prices_path
                )
            )

        stored_finals = self._final_dates_from_frame(stored_df) | st.final_in_memory
        today_final = today_iso in stored_finals
        if delayed_until is not None or capped:
            status = "delayed"
        elif not bars:
            status = "none"
        elif market_open and live_enabled and not in_holiday:
            status = "live"
        else:
            status = "final"

        next_refresh = self._next_refresh_at(
            live_enabled=live_enabled,
            market_open=market_open,
            delayed_until=delayed_until,
            holiday_until=holiday_until,
            st=st,
            now_utc=now_utc,
            today=today,
            today_final=today_final,
        )
        return StockIntraday(
            symbol=out_symbol,
            source=SOURCE_LABEL,
            interval_min=intraday_store.INTERVAL_MIN,
            sessions=shown_sessions,
            prev_close=prev_close,
            bars=bars,
            market="open" if market_open else "closed",
            status=status,
            updated_at=updated_at,
            next_refresh_at=next_refresh,
        )

    def _forget_saved_bars(self, batch: dict[tuple[str, int, int], dict[str, object]]) -> None:
        """Drop saved bars from memory, so later corrections in the table are what viewers see."""
        with self._pending_lock:
            for (ticker, _, bar_start), row in batch.items():
                live_bars = self._state(ticker).live_bars
                if live_bars.get(bar_start) is row:
                    del live_bars[bar_start]

    def flush(self, *, force: bool = False) -> int:
        """Merge pending finished bars for all tickers in one commit. Never raises."""
        now_mono = self._mono_fn()
        if not force and (now_mono - self._last_flush_mono) < self._flush_interval_s:
            return 0
        with self._flush_lock:
            now_mono = self._mono_fn()
            if not force and (now_mono - self._last_flush_mono) < self._flush_interval_s:
                return 0
            with self._pending_lock:
                if not self._pending:
                    return 0
                batch = dict(self._pending)
                self._pending.clear()
            df = pd.DataFrame(list(batch.values()), columns=intraday_store.COLUMNS)
            try:
                written = intraday_store.upsert_bars(
                    df,
                    table_path=self._table_path,
                    lock_path=self._lock_path,
                    held_until=self._now()[0],
                    market=self._market,
                )
            except Exception:
                logger.exception("Failed to flush %d intraday bars; will retry on next flush.", len(batch))
                with self._pending_lock:
                    for key, row in batch.items():
                        self._pending.setdefault(key, row)
                return 0
            self._forget_saved_bars(batch)
            self._last_flush_mono = self._mono_fn()
            self._invalidate_sessions_cache()
            logger.info("Flushed %d finished intraday bar(s) to %s.", written, SOURCE_LABEL)
            return written

    def shutdown(self) -> int:
        """Stop the background flush thread, flush remaining finished bars, and stop the fetch pool."""
        self._flush_stop.set()
        thread = self._flush_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5.0)
            self._flush_thread = None
        already_closed = self._closed
        self._closed = True  # before the flush: from here on a late answer flushes itself
        written = self.flush(force=True)
        if not already_closed:
            self._executor.shutdown(wait=False, cancel_futures=True)
        return written

    @property
    def pending_count(self) -> int:
        with self._pending_lock:
            return len(self._pending)
