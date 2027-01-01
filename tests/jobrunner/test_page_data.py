"""Visitors keep the previous page data while the new data is prepared."""

import shutil
import threading
from types import SimpleNamespace

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from config.markets import US
from jobrunner import page_data
from jobrunner.page_data import PageDataWorker
from jobrunner.platform.market import build_market_overview
from jobrunner.platform.news import load_articles
from jobrunner.platform.predictions import load_prediction_snapshot
from jobrunner.platform.stock_rows import build_detail, build_stocks_response, load_snapshot
from jobrunner.platform.universe import load_universe
from jobrunner.platform.warehouse import TABLES, Warehouse
from tests.jobrunner.platform_factories import make_config_store, make_warehouse

SETTINGS = SimpleNamespace(delivery_spike_ratio=2.0)


class Clock:
    now = 100.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def world(tmp_path):
    root, config = tmp_path / "warehouse", tmp_path / "config"
    make_warehouse(root)
    make_config_store(config)
    clock = Clock()
    state = SimpleNamespace(
        warehouse=Warehouse(root, clock=clock), config_store_path=config,
        us_warehouse=Warehouse(root, market=US, clock=clock), us_config_store_path=config / "us",
    )
    return SimpleNamespace(root=root, config=config, clock=clock, state=state, worker=PageDataWorker(state, SETTINGS))


def next_day(world, close: float = 3000.0) -> None:
    """A job adds a session for every stock and the index."""
    path = str(world.root / TABLES["gold_stock_features"])
    table = DeltaTable(path)
    frame = table.to_pandas()
    rows = frame[frame["date"].astype(str).str[:10] == str(frame["date"].astype(str).str[:10].max())].copy()
    rows["date"], rows["close"] = "2026-12-10", close
    write_deltalake(path, pa.Table.from_pandas(rows, schema=table.to_pyarrow_table().schema, preserve_index=False), mode="append")


def open_pages(world):
    """What the Markets, Stocks, News, Predictions and stock pages ask for."""
    wh = world.state.warehouse
    uni = load_universe(world.config, wh)
    load_articles(wh, uni)
    load_prediction_snapshot(wh)
    build_detail(wh, uni, SETTINGS, "RELIANCE")
    return build_market_overview(wh, uni, SETTINGS).as_of, build_stocks_response(wh, uni, SETTINGS).as_of


def test_visitors_keep_the_previous_data_until_the_new_data_is_complete(world, monkeypatch):
    assert open_pages(world) == ("2026-12-09", "2026-12-09")
    world.worker.check()
    first = world.state.warehouse
    next_day(world)
    world.clock.now += 61  # without the worker, the next visitor would now build the new data and wait
    building, go_on = threading.Event(), threading.Event()

    def stuck(*args):  # some values are built by now, some are not
        building.set()
        assert go_on.wait(20)
        return load_universe(*args)

    monkeypatch.setattr(page_data, "load_universe", stuck)
    check = threading.Thread(target=world.worker.check)
    check.start()
    assert building.wait(20)
    assert open_pages(world) == ("2026-12-09", "2026-12-09")  # answered while the build is stuck
    go_on.set()
    check.join(20)
    assert world.state.warehouse is not first
    assert open_pages(world) == ("2026-12-10", "2026-12-10")
    # A request that began before the change still sees one set of data.
    assert load_snapshot(first).as_of == "2026-12-09"


def test_everything_the_pages_used_is_ready_and_unchanged_parts_are_kept(world):
    open_pages(world)
    before = dict(world.state.warehouse._memos)
    next_day(world)
    world.worker.check()
    after = dict(world.state.warehouse._memos)
    assert after["articles"].value is before["articles"].value  # no news was added
    assert after["stock_views"].value is not before["stock_views"].value
    tokens = {name: memo.token for name, memo in after.items()}
    open_pages(world)
    assert {name: memo.token for name, memo in world.state.warehouse._memos.items()} == tokens
    assert all(world.state.warehouse._memos[name].value is memo.value for name, memo in after.items())


def test_nothing_is_built_without_a_change_or_a_visitor(world, monkeypatch):
    monkeypatch.setattr(page_data, "prepare", lambda *a: pytest.fail("built"))
    next_day(world)
    world.worker.check()  # nobody has opened a page
    open_pages(world)
    same = world.state.warehouse
    world.worker.check()
    assert world.state.warehouse is same and not world.state.us_warehouse._memos


def test_a_failed_build_leaves_the_pages_on_their_own(world, monkeypatch, caplog):
    open_pages(world)
    world.worker.check()
    next_day(world)
    world.clock.now += 61
    monkeypatch.setattr(page_data, "prepare", lambda *a: 1 / 0)
    world.worker.check()
    assert "Could not prepare the page data for India" in caplog.text
    assert open_pages(world) == ("2026-12-10", "2026-12-10")


def test_a_worker_that_stopped_does_not_freeze_the_pages(world):
    open_pages(world)
    world.worker.check()
    next_day(world)
    world.clock.now += 61
    assert open_pages(world)[0] == "2026-12-09"
    world.clock.now += page_data.HOLD_S
    assert open_pages(world)[0] == "2026-12-10"


def test_one_country_in_trouble_does_not_stop_the_other(world, monkeypatch):
    open_pages(world)
    next_day(world)
    monkeypatch.setattr(world.state.us_warehouse, "successor", lambda: 1 / 0)
    monkeypatch.setattr(page_data, "SERVICES", page_data.SERVICES[::-1])
    world.worker.check()
    assert open_pages(world)[0] == "2026-12-10"


def test_the_thread_checks_and_stops(world):
    checked = threading.Event()
    worker = PageDataWorker(world.state, SETTINGS, check_s=0.01)
    worker.check = lambda stop: checked.set()
    worker.start()
    assert checked.wait(5)
    worker.stop()
    assert not any(thread.name == "page-data" for thread in threading.enumerate())


def test_what_a_visitor_opens_during_a_build_is_kept(world, monkeypatch):
    wh = world.state.warehouse
    uni = load_universe(world.config, wh)
    build_stocks_response(wh, uni, SETTINGS)
    next_day(world)
    prepare = page_data.prepare

    def visited(*args):
        prepare(*args)
        load_articles(wh, uni)

    monkeypatch.setattr(page_data, "prepare", visited)
    world.worker.check()
    assert world.state.warehouse is not wh
    assert world.state.warehouse._memos["articles"].value is wh._memos["articles"].value
    # Its tables are watched from now on.
    path = str(world.root / TABLES["silver_news"])
    write_deltalake(path, DeltaTable(path).to_pyarrow_table(), mode="overwrite")
    seen = world.state.warehouse
    monkeypatch.setattr(page_data, "prepare", prepare)
    world.worker.check()
    assert world.state.warehouse is not seen


def test_a_late_failure_does_not_release_newer_data(world, monkeypatch):
    open_pages(world)
    next_day(world)
    newer = Warehouse(world.root)
    newer.hold(900)
    held = newer._held_until

    def fails(*args):
        world.state.warehouse = newer
        raise RuntimeError

    monkeypatch.setattr(page_data, "prepare", fails)
    world.worker.check()
    assert newer._held_until == held


def test_a_build_from_before_a_restart_does_not_replace_newer_data(world, monkeypatch):
    open_pages(world)
    next_day(world)
    building, go_on = threading.Event(), threading.Event()
    prepare = page_data.prepare

    def stuck(*args, **kwargs):
        if not kwargs.get("first"):
            building.set()
            assert go_on.wait(20)
        prepare(*args, **kwargs)

    monkeypatch.setattr(page_data, "prepare", stuck)
    worker = PageDataWorker(world.state, SETTINGS, check_s=0.01)
    worker.start()
    old = worker._thread
    assert building.wait(20)
    monkeypatch.setattr(old, "join", lambda timeout: None)  # the build takes longer than the stop waits
    worker.stop()
    worker._check_s = 60.0
    worker.start()
    newer = world.state.warehouse = Warehouse(world.root)
    monkeypatch.undo()
    go_on.set()
    old.join(20)
    assert not old.is_alive() and world.state.warehouse is newer
    worker.stop()


def test_a_table_made_anew_is_noticed_at_the_same_version(world):
    open_pages(world)
    first = world.state.warehouse
    path = world.root / TABLES["gold_stock_features"]
    table = DeltaTable(str(path))
    assert table.version() == 0
    rows = table.to_pyarrow_table()
    shutil.rmtree(path)
    write_deltalake(str(path), rows.slice(0, rows.num_rows - 1), partition_by=table.metadata().partition_columns)
    world.worker.check()
    assert DeltaTable(str(path)).version() == 0 and world.state.warehouse is not first


def test_the_hold_outlives_the_longest_pause(world, monkeypatch):
    waits = []

    class Stop:
        def wait(self, seconds):
            waits.append(seconds)
            return len(waits) == 2

    times = iter((0.0, 600.0))
    monkeypatch.setattr(page_data, "time", SimpleNamespace(monotonic=lambda: next(times)))
    world.worker.check = lambda stop: None
    world.worker._run(Stop())
    assert waits == [60.0, page_data.HOLD_S / 2]


def test_start_prepares_both_countries_without_visitors(world, monkeypatch):
    order = []
    original = page_data.prepare

    def prepare(wh, *args, **kwargs):
        order.append(wh.market.id)
        original(wh, *args, **kwargs)

    monkeypatch.setattr(page_data, "prepare", prepare)
    world.worker.start()
    try:
        world.worker.ready[US].result(timeout=10)
        assert order == ["IN", "US"]
        for wh in (world.state.warehouse, world.state.us_warehouse):
            for name in ("stock_views", "sector_pes", "map_returns", "articles", "predictions_snapshot",
                         "scores_snapshot", "shareholding_by_ticker"):
                assert wh.remembers(name)
        before = dict(world.state.warehouse._memos)
        open_pages(world)
        assert all(world.state.warehouse._memos[name] is memo for name, memo in before.items())
    finally:
        world.worker.stop()


def test_first_failure_releases_pages_and_continues(world, monkeypatch, caplog):
    original = page_data.prepare

    def prepare(wh, *args, **kwargs):
        if wh.market != US:
            raise RuntimeError("first load failed")
        original(wh, *args, **kwargs)

    monkeypatch.setattr(page_data, "prepare", prepare)
    world.worker.start()
    try:
        world.worker.ready[US].result(timeout=10)
        assert "first load failed" in caplog.text
        assert world.state.us_warehouse.remembers("articles")
        assert open_pages(world)[0] == "2026-12-09"
        next_day(world)
        world.clock.now += 61
        assert open_pages(world)[0] == "2026-12-10"
    finally:
        world.worker.stop()


def test_job_during_first_load_is_published_on_next_check(world, monkeypatch):
    original = page_data.build_market_overview
    first = world.state.warehouse

    def job(wh, *args):
        if wh is first:
            next_day(world)
            world.clock.now += 61
        return original(wh, *args)

    monkeypatch.setattr(page_data, "build_market_overview", job)
    world.worker.start()
    try:
        world.worker.ready[US].result(timeout=10)
        assert open_pages(world) == ("2026-12-09", "2026-12-09")
        world.worker.check()
        assert open_pages(world) == ("2026-12-10", "2026-12-10")
        assert load_snapshot(first).as_of == "2026-12-09"
    finally:
        world.worker.stop()


def test_stop_during_first_build_wakes_both_countries(world, monkeypatch):
    building, resume = threading.Event(), threading.Event()

    def blocked(*args, **kwargs):
        building.set()
        assert resume.wait(10)

    monkeypatch.setattr(page_data, "prepare", blocked)
    world.worker.start()
    thread = world.worker._thread
    try:
        assert building.wait(5)
        world.worker.stop()
        assert all(future.done() and not future.result() for future in world.worker.ready.values())
    finally:
        resume.set()
        thread.join(timeout=5)
    assert not thread.is_alive()


def test_stop_during_adoption_prevents_a_late_swap(world, monkeypatch):
    open_pages(world)
    next_day(world)
    before = world.state.warehouse
    stop = threading.Event()
    adopt = Warehouse.adopt

    def stopping(after, previous):
        adopt(after, previous)
        stop.set()

    monkeypatch.setattr(Warehouse, "adopt", stopping)
    world.worker.check(stop)
    assert world.state.warehouse is before
