"""Column projection, cache isolation and simultaneous first requests."""

import threading
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import pyarrow as pa
import pytest
from deltalake import write_deltalake

from config.markets import US
from jobrunner.platform import company_financials, funds, warehouse
from jobrunner.platform.fund_calculator import load_scheme_index
from jobrunner.platform.instruments import load_instruments
from jobrunner.platform.logos import logos_for
from jobrunner.platform.news import load_articles
from jobrunner.platform.predictions import load_prediction_snapshot
from jobrunner.platform.scores import load_scores_snapshot
from jobrunner.platform.stock_rows import load_snapshot
from jobrunner.platform.universe import load_universe
from jobrunner.platform.warehouse import TABLES, Warehouse
from tests.jobrunner.platform_factories import make_config_store, make_warehouse

KEY = "gold_stock_features"


def test_market_isolation(tmp_path):
    for prefix, ticker in [("", "IN"), ("us_", "US")]:
        write_deltalake(str(tmp_path / (prefix + TABLES[KEY])), pa.table({"ticker": [ticker]}))
    assert Warehouse(tmp_path, US).table(KEY)["ticker"].tolist() == ["US"]
    assert Warehouse(tmp_path).table(KEY)["ticker"].tolist() == ["IN"]


def test_projection_missing_columns_and_mutable_copy(tmp_path):
    data = pa.table({"ticker": ["X", None], "close": [1.12345678901234, None], "unused": [1, 2]})
    write_deltalake(str(tmp_path / TABLES[KEY]), data)
    wh = Warehouse(tmp_path)
    frame = wh.table(KEY)
    assert set(frame) == {"ticker", "close"}
    assert isinstance(frame.ticker.dtype, pd.CategoricalDtype)
    frame.loc[0, "close"] = 9
    assert wh.table(KEY).close.iloc[0] == 1.12345678901234
    assert wh.table(KEY).iloc[1].isna().all()


def test_single_build_and_independent_names(tmp_path):
    wh = Warehouse(tmp_path)
    start = threading.Barrier(8)
    release = threading.Event()
    entered = threading.Event()
    builds = []

    def build():
        builds.append(1)
        entered.set()
        assert release.wait(5)
        return object()

    def request():
        start.wait(5)
        return wh.memo("same", 1, build)

    with ThreadPoolExecutor(9) as pool:
        tasks = [pool.submit(request) for _ in range(8)]
        try:
            assert entered.wait(5)
            other = pool.submit(wh.memo, "other", 1, lambda: wh.table(KEY))
            assert other.result(timeout=5).empty
        finally:
            release.set()
        assert len({id(task.result()) for task in tasks}) == 1
        assert builds == [1]


def test_failed_build_releases_waiter(tmp_path):
    wh = Warehouse(tmp_path)
    entered = threading.Event()
    release = threading.Event()

    def fail():
        entered.set()
        assert release.wait(5)
        raise ValueError("failed")

    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(wh.memo, "x", 1, fail)
        assert entered.wait(5)
        waiting = pool.submit(wh.memo, "x", 1, lambda: 42)
        try:
            assert not waiting.done()
        finally:
            release.set()
        with pytest.raises(ValueError, match="failed"):
            first.result(timeout=5)
        assert waiting.result(timeout=5) == 42


def test_all_builders_preserve_cached_tables(tmp_path):
    make_warehouse(tmp_path)
    make_config_store(tmp_path / "config")
    for key in ("silver_company_profile", "silver_financial_results", "silver_shareholding"):
        write_deltalake(str(tmp_path / TABLES[key]), pa.table({"ticker": ["X", "Y"]}))
    for key in ("gold_prediction_guesses", "gold_prediction_outcomes", "gold_prediction_backtests"):
        row = {"model_id": ["stock-gb"], "horizon": ["1D"], "guess_id": ["1"], "ticker": ["X"],
               "as_of_date": ["2026-01-01"], "direction": ["up"], "predicted_return": [0.1],
               "counted": [True], "right": [True], "always_up_right": [True], "abs_error": [0.2]}
        write_deltalake(str(tmp_path / TABLES[key]), pa.table(row))
    wh = Warehouse(tmp_path)
    uni = load_universe(tmp_path / "config", wh)
    before = {key: wh.table(key) for key in TABLES}
    for builder in (load_snapshot, load_prediction_snapshot, load_scores_snapshot, logos_for, company_financials.load_profiles_map,
                    company_financials.load_results_map, company_financials.load_shareholding_map,
                    funds._fund_frames, load_scheme_index, load_instruments):
        builder(wh)
    load_articles(wh, uni)
    for key, expected in before.items():
        pd.testing.assert_frame_equal(wh.table(key), expected)


def test_snapshot_keeps_duplicate_order_and_full_table_available(tmp_path):
    data = pa.table({
        "ticker": ["X", "^NSEI", "X", "X", "Y", "X"],
        "date": ["2026-01-01", "2026-01-02", "2026-01-02", "2026-01-02", None, "2026-01-03"],
        "close": [1.0, 2.0, 3.0, None, 4.0, 5.0],
        "macd": [1.0, 2.0, 3.0, 4.12345678901234, None, 6.0],
    })
    write_deltalake(str(tmp_path / TABLES[KEY]), data)
    wh = Warehouse(tmp_path)
    snap = load_snapshot(wh)
    assert snap.as_of == "2026-01-02"
    assert len(snap.features["X"]) == 4
    assert snap.features["Y"].date.isna().all()
    assert pd.isna(snap.latest_rows["X"]["close"])
    assert snap.latest_rows["X"]["macd"] == 4.12345678901234
    assert "Y" not in snap.latest_rows
    assert wh.table(KEY).macd.iloc[-1] == 6.0
    assert load_snapshot(wh) is snap


def test_builder_can_never_modify_another_builders_input(tmp_path):
    write_deltalake(str(tmp_path / TABLES[KEY]), pa.table({"ticker": ["X"], "close": [3.0]}))
    wh = Warehouse(tmp_path)

    def mutate(frame):
        frame.loc[0, "close"] = 1.0
        return frame

    changed = wh.derived((KEY,), "mutate", mutate)
    fresh = wh.derived((KEY,), "other", lambda frame: frame)
    assert changed.close.iloc[0] == 1.0
    assert fresh.close.iloc[0] == wh.table(KEY).close.iloc[0] == 3.0


def test_pinned_filtered_projection(tmp_path):
    key = "silver_news"
    path = str(tmp_path / ("us_" + TABLES[key]))
    data = pa.table({"ticker": ["X", "Y"], "url": ["a'b", "z"], "content": ["old", "other"]})
    write_deltalake(path, data)
    wh = Warehouse(tmp_path, US, recheck_s=0)
    pinned = wh.pin((key,))
    columns = ("ticker", "content", "missing")
    filters = [("url", "in", ["a'b"])]
    frame = wh.rows(key, columns, filters)
    assert frame.to_dict("records") == [{"ticker": "X", "content": "old"}]
    frame.loc[0, "content"] = "changed"
    write_deltalake(path, data.slice(1), mode="overwrite")
    assert wh.rows(key, columns, filters).empty
    assert pinned.rows(key, columns, filters).content.tolist() == ["old"]
    assert wh.rows("gold_prediction_guesses", columns, filters).empty


def test_growing_tables_never_use_the_whole_frame_reader(tmp_path, monkeypatch):
    make_warehouse(tmp_path)
    make_config_store(tmp_path / "config")
    wh = Warehouse(tmp_path)
    uni = load_universe(tmp_path / "config", wh)
    read = warehouse._read
    batches = Warehouse.batches

    def bounded(key, *args, **kwargs):
        assert key not in {"silver_news", "gold_prediction_guesses", "gold_prediction_outcomes"}
        return read(key, *args, **kwargs)

    def projected(self, key, columns, **kwargs):
        if key == "silver_news":
            assert {"headline", "content"}.isdisjoint(columns)
        return batches(self, key, columns, **kwargs)

    monkeypatch.setattr(warehouse, "_read", bounded)
    monkeypatch.setattr(Warehouse, "batches", projected)
    load_prediction_snapshot(wh)
    load_articles(wh, uni)


def test_streamed_batches_restore_partition_columns_and_row_order(tmp_path):
    key = "silver_news"
    path = str(tmp_path / TABLES[key])
    data = pa.table({"ticker": ["A", "B", "A"], "url": ["1", "2", "3"]})
    write_deltalake(path, data, partition_by=["ticker"])
    wh = Warehouse(tmp_path)
    expected = wh.table(key)
    actual = pd.concat(wh.batches(key, ("ticker", "missing", "url")), ignore_index=True)
    assert actual.to_dict("records") == expected.to_dict("records")


def test_news_combines_small_partitions_in_scan_order(tmp_path):
    data = pa.table({"ticker": ["A", "B", "C", "A"], "url": ["1", "2", "3", "4"]})
    write_deltalake(tmp_path / TABLES["silver_news"], data, partition_by=["ticker"])
    wh = Warehouse(tmp_path)
    batches = list(wh.batches("silver_news", ("ticker", "url")))
    assert len(batches) == 1
    assert batches[0].to_dict("records") == wh.table("silver_news").to_dict("records")
