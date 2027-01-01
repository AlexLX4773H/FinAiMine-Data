"""Keeps the pages' data ready while jobs write new tables.

Most of what a page shows is worked out once from whole tables, which takes several seconds for the 500 US stocks.
Without this worker the first visitor after every write waits for that. With it, visitors keep the previous data until
the new data is complete; then the whole warehouse object on ``app.state`` is replaced, so no page mixes the two.
The new data is that of the tables as they are at the check: in the middle of a job, some of them can be newer than others.

The first pass prepares both countries before any visit. If the worker fails or stops, the warehouse looks for new
versions by itself again, as it does without the worker.
"""

import asyncio
import logging
import threading
import time
from concurrent.futures import Future
from pathlib import Path
from typing import Any

from config import store
from config.markets import IN, US, Market
from jobrunner.config import Settings
from jobrunner.platform.company_financials import load_shareholding_map
from jobrunner.platform.fund_calculator import load_scheme_index
from jobrunner.platform.funds import build_funds_response
from jobrunner.platform.instruments import load_instruments
from jobrunner.platform.market import build_market_overview
from jobrunner.platform.news import load_articles
from jobrunner.platform.predictions import load_prediction_snapshot
from jobrunner.platform.scores import load_scores_snapshot
from jobrunner.platform.stock_rows import build_stocks_response, load_snapshot, sector_pes
from jobrunner.platform.universe import load_universe
from jobrunner.platform.warehouse import Warehouse, release_build_memory

logger = logging.getLogger(__name__)

WAIT_S = 20.0
CHECK_S = 60.0
HOLD_S = 900.0  # longer than any build; renewed at every check
REST = 5  # a job that writes all the time: at most one part in six of the time goes into building
SERVICES: tuple[tuple[Market, str, str], ...] = (
    (IN, "warehouse", "config_store_path"), (US, "us_warehouse", "us_config_store_path"),
)


class DataLoading(Exception):
    """The first build is still running after the request's wait budget."""


def prepare(wh: Warehouse, config_root: Path, settings: Settings, *, first: bool = False) -> None:
    """Warm shared page values once, then refresh only those affected by a change."""
    wh.rebuild()
    uni = load_universe(config_root, wh)
    if first or wh.remembers("stock_views"):
        build_stocks_response(wh, uni, settings)
    if first or wh.remembers("overview_sentiment"):
        build_market_overview(wh, uni, settings)
    if first or wh.remembers("sector_pes"):
        sector_pes(wh, load_snapshot(wh), uni, settings)
    if first or wh.remembers("articles"):
        load_articles(wh, uni, prepare=True)
    if first or wh.remembers("predictions_snapshot"):
        load_prediction_snapshot(wh)
    if first or wh.remembers("scores_snapshot"):
        load_scores_snapshot(wh)
    if first:
        load_shareholding_map(wh)
        if wh.market == IN:
            build_funds_response(wh, uni)
            load_scheme_index(wh)
            load_instruments(wh)


class PageDataWorker:
    def __init__(self, state: Any, settings: Settings, check_s: float = CHECK_S) -> None:
        self._state = state
        self._settings = settings
        self._check_s = check_s
        self._stop = threading.Event()  # of the current thread; the next one gets its own
        self._thread: threading.Thread | None = None
        self._lifecycle_lock = threading.Lock()
        self.ready: dict[Market, Future] = {}  # no worker (including tests) means no wait

    async def wait(self, market: Market) -> None:
        # Waiting in the shared thread pool would starve sign-in and the other country.
        ready = self.ready.get(market)
        if ready is not None and not ready.done():
            try:
                if not await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(ready)), WAIT_S):
                    raise DataLoading(f"{market.label} data is loading.")
            except asyncio.TimeoutError:
                raise DataLoading(f"{market.label} data is loading.") from None

    def start(self) -> None:
        if self._thread is None:
            self._stop = threading.Event()
            self.ready = {market: Future() for market, _, _ in SERVICES}
            self._thread = threading.Thread(target=self._start, args=(self._stop, self.ready),
                                            name="page-data", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        with self._lifecycle_lock:
            self._stop.set()
            for ready in self.ready.values():
                if not ready.done():
                    ready.set_result(False)
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=2)  # a build can't be interrupted; the thread is a daemon

    def _start(self, stop: threading.Event, ready: dict[Market, Future]) -> None:
        for market, name, config_name in SERVICES:
            if stop.is_set():
                return
            wh = getattr(self._state, name)
            started = time.monotonic()
            try:
                # Use the existing warehouse and its per-name locks. Even an ungated
                # caller cannot build the same snapshot on a second warehouse.
                wh.hold(HOLD_S)
                prepare(wh, getattr(self._state, config_name) or store.root(market=market),
                        self._settings, first=True)
                logger.info("First page data for %s ready after %.1f s.", market.label, time.monotonic() - started)
            except Exception:
                with self._lifecycle_lock:
                    if not stop.is_set():
                        wh.release()
                logger.warning("Could not prepare the page data for %s; the pages build it themselves.",
                               market.label, exc_info=True)
            finally:
                with self._lifecycle_lock:
                    if not stop.is_set():
                        ready[market].set_result(True)
        self._run(stop)

    def _run(self, stop: threading.Event) -> None:
        wait = self._check_s
        while not stop.wait(wait):
            started = time.monotonic()
            self.check(stop)
            wait = min(max(self._check_s, REST * (time.monotonic() - started)), HOLD_S / 2)

    def check(self, stop: threading.Event | None = None) -> None:
        """Replace the warehouse of every country whose tables have changed, unless ``stop`` is set meanwhile."""
        for market, name, config_name in SERVICES:
            wh: Warehouse = getattr(self._state, name)
            try:
                wh.hold(HOLD_S)
                after = wh.successor()
                if after is None:
                    continue
                started = time.monotonic()
                after.hold(HOLD_S)
                prepare(after, getattr(self._state, config_name) or store.root(market=market), self._settings)
                after.adopt(wh)
                after.hold(HOLD_S)  # the full time again, after the build
                # Stopping and publishing are mutually exclusive. Adoption can
                # finish after a stop or restart, but must never publish then.
                with self._lifecycle_lock:
                    if stop is not None and stop.is_set():
                        return
                    if getattr(self._state, name) is not wh:
                        continue
                    setattr(self._state, name, after)
                logger.info("New page data for %s, ready after %.1f s.", market.label, time.monotonic() - started)
                wh = after  # requests that still use the old data keep it; nobody else does
                release_build_memory()
            except Exception:
                with self._lifecycle_lock:
                    if stop is None or not stop.is_set():
                        wh.release()
                logger.warning("Could not prepare the page data for %s; the pages build it themselves.", market.label, exc_info=True)
