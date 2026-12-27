"""Run state (NEW_PLAN_06 Task 2): fetch windows, results, bootstrap from Bronze, success/failure records."""

from datetime import date

import pandas as pd
import pytest

from config import spark_config, store
from config.store import KeyRange
from etl import run_state
from etl.run_state import Window, apply_results, plan_sessions, plan_windows, wanted_start

TODAY = date(2026, 12, 9)          # a Wednesday
KNOWN = {"TCS.NS": KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))}


@pytest.fixture
def cfg(load_settings, tmp_path, monkeypatch):
    # tmp_path is local to this process, so a Spark cluster (DELTA_ENGINE=spark in the image) can't use it.
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    return load_settings({"CONFIG_STORE_PATH": str(tmp_path / "cfg")})


def test_new_key_gets_the_full_backfill():
    assert plan_windows(["INFY.NS"], {}, TODAY, 5, 5) == [Window(date(2021, 12, 9), TODAY, ("INFY.NS",))]


def test_known_key_fetches_from_last_date_minus_overlap():
    assert plan_windows(["TCS.NS"], KNOWN, TODAY, 5, 5) == [Window(date(2026, 12, 3), TODAY, ("TCS.NS",))]


def test_new_and_known_keys_in_one_run():
    got = set(plan_windows(["TCS.NS", "INFY.NS"], KNOWN, TODAY, 5, 5))
    assert got == {Window(date(2026, 12, 3), TODAY, ("TCS.NS",)), Window(date(2021, 12, 9), TODAY, ("INFY.NS",))}


def test_known_keys_share_one_window():
    state = {**KNOWN, "INFY.NS": KNOWN["TCS.NS"]}
    assert plan_windows(["TCS.NS", "INFY.NS"], state, TODAY, 5, 5) == [
        Window(date(2026, 12, 3), TODAY, ("INFY.NS", "TCS.NS"))]


def test_raising_backfill_years_fills_the_gap_once():
    windows = plan_windows(["TCS.NS"], KNOWN, TODAY, 10, 5)
    assert Window(date(2016, 12, 9), date(2021, 12, 8), ("TCS.NS",)) in windows
    new, no_data = apply_results(KNOWN, windows, {"TCS.NS": (date(2016, 12, 12), TODAY)})
    assert new["TCS.NS"] == KeyRange(covered_from=date(2016, 12, 9), last_date=TODAY) and no_data == []
    assert plan_windows(["TCS.NS"], new, TODAY, 10, 5) == [Window(date(2026, 12, 4), TODAY, ("TCS.NS",))]


def test_raising_backfill_years_for_stock_listed_later_fills_once():
    recent = {"NEW.NS": KeyRange(covered_from=date(2023, 5, 1), last_date=date(2026, 12, 8))}
    windows = plan_windows(["NEW.NS"], recent, TODAY, 10, 5)
    assert Window(date(2016, 12, 9), date(2023, 4, 30), ("NEW.NS",)) in windows
    # Backward window returns nothing (pre-IPO), forward window returns recent rows.
    new, no_data = apply_results(recent, windows, {"NEW.NS": (date(2026, 12, 3), TODAY)})
    assert new["NEW.NS"] == KeyRange(covered_from=date(2016, 12, 9), last_date=TODAY) and no_data == []
    assert plan_windows(["NEW.NS"], new, TODAY, 10, 5) == [Window(date(2026, 12, 4), TODAY, ("NEW.NS",))]


def test_backward_and_forward_windows_that_touch_merge():
    short = {"TCS.NS": KeyRange(covered_from=date(2026, 12, 5), last_date=date(2026, 12, 8))}  # backward ends 12-04
    assert plan_windows(["TCS.NS"], short, TODAY, 5, 5) == [Window(date(2021, 12, 9), TODAY, ("TCS.NS",))]


def test_key_without_rows_keeps_its_state_and_is_reported():
    state = {**KNOWN, "OLDCO.NS": KeyRange(covered_from=date(2021, 12, 9), last_date=date(2025, 1, 10))}
    windows = plan_windows(["TCS.NS", "OLDCO.NS"], state, TODAY, 5, 5)
    new, no_data = apply_results(state, windows, {"TCS.NS": (date(2026, 12, 3), TODAY)})
    assert new["OLDCO.NS"] == state["OLDCO.NS"] and no_data == ["OLDCO.NS"]


def test_new_key_without_rows_gets_no_state():
    windows = plan_windows(["NOSUCH.NS"], {}, TODAY, 5, 5)
    new, no_data = apply_results({}, windows, {})
    assert new == {} and no_data == ["NOSUCH.NS"]


def test_a_stock_listed_late_is_not_refetched_every_run():
    windows = plan_windows(["NEWIPO.NS"], {}, TODAY, 5, 5)
    new, _ = apply_results({}, windows, {"NEWIPO.NS": (date(2024, 3, 1), TODAY)})
    assert new["NEWIPO.NS"].covered_from == date(2021, 12, 9)
    assert plan_windows(["NEWIPO.NS"], new, TODAY, 5, 5) == [Window(date(2026, 12, 4), TODAY, ("NEWIPO.NS",))]


def test_last_date_never_moves_back():
    windows = plan_windows(["TCS.NS"], KNOWN, TODAY, 5, 5)
    new, _ = apply_results(KNOWN, windows, {"TCS.NS": (date(2026, 12, 3), date(2026, 12, 5))})
    assert new["TCS.NS"].last_date == date(2026, 12, 8)


def test_keys_outside_the_run_keep_their_state():
    state = {**KNOWN, "INFY.NS": KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 11, 1))}
    windows = plan_windows(["TCS.NS"], state, TODAY, 5, 5)
    new, _ = apply_results(state, windows, {"TCS.NS": (date(2026, 12, 3), TODAY)})
    assert new["INFY.NS"] == state["INFY.NS"]


def test_force_backfill_ignores_last_date():
    assert plan_windows(["TCS.NS"], KNOWN, TODAY, 5, 5, force_backfill=True) == [
        Window(date(2021, 12, 9), TODAY, ("TCS.NS",))]


def test_leap_day():
    assert wanted_start(date(2028, 2, 29), 5) == date(2023, 2, 28)


def test_bhavcopy_continues_oldest_first_weekdays_only_and_capped():
    days = plan_sessions(date(2026, 10, 1), TODAY, backfill_sessions=15, overlap_days=5, max_per_run=30)
    assert days[0] == date(2026, 9, 28)            # 26 Sep is a Saturday
    assert len(days) == 30 and all(d.weekday() < 5 for d in days) and days == sorted(days)


def test_bhavcopy_without_state_takes_the_newest_backfill_sessions():
    days = plan_sessions(None, TODAY, backfill_sessions=15, overlap_days=5, max_per_run=30)
    assert len(days) == 15 and days[-1] == TODAY and all(d.weekday() < 5 for d in days)


def test_bhavcopy_up_to_date_fetches_only_the_overlap():
    days = plan_sessions(date(2026, 12, 8), TODAY, backfill_sessions=15, overlap_days=5, max_per_run=30)
    assert days == [date(2026, 12, 3), date(2026, 12, 4), date(2026, 12, 7), date(2026, 12, 8), TODAY]


def test_bootstrap_from_frame_takes_min_and_max_per_key():
    df = pd.DataFrame({"ticker": ["TCS.NS", "TCS.NS", "INFY.NS", "INFY.NS"],
                       "date": ["2021-12-10", "2026-12-08", "2023-01-02", "bad"]})
    assert run_state.bootstrap_from_frame(df, "ticker", "date") == {
        "TCS.NS": KeyRange(covered_from=date(2021, 12, 10), last_date=date(2026, 12, 8)),
        "INFY.NS": KeyRange(covered_from=date(2023, 1, 2), last_date=date(2023, 1, 2)),
    }


def test_loaded_ranges_gives_first_and_last_row_per_key():
    df = pd.DataFrame({"ticker": ["TCS.NS", "TCS.NS"], "date": ["2026-12-03", "2026-12-09"]})
    assert run_state.loaded_ranges(df, "ticker", "date") == {"TCS.NS": (date(2026, 12, 3), TODAY)}


def test_period_windows_move_covered_from_only_to_rows_actually_loaded():
    loaded = {"TCS.NS": (date(2026, 11, 9), TODAY)}
    windows = run_state.period_windows(["TCS.NS", "OLDCO.NS"], loaded, TODAY)
    new, no_data = apply_results(KNOWN, windows, loaded)
    assert new["TCS.NS"] == KeyRange(covered_from=date(2021, 12, 9), last_date=TODAY)
    assert no_data == ["OLDCO.NS"]
    fresh, _ = apply_results({}, windows, loaded)
    assert fresh["TCS.NS"].covered_from == date(2026, 11, 9)


def test_bootstrap_from_an_empty_frame_is_empty():
    assert run_state.bootstrap_from_frame(pd.DataFrame(), "ticker", "date") == {}


def _bronze_prices(settings_module):
    df = pd.DataFrame({"ticker": ["TCS.NS", "TCS.NS"], "date": ["2021-12-10", "2026-12-08"], "close": [1.0, 2.0]})
    spark_config.write_delta_table(df, settings_module.TABLE_PATHS["bronze_prices"])


def test_load_or_bootstrap_builds_and_writes_the_state_from_bronze(cfg):
    _bronze_prices(cfg)
    st = run_state.load_or_bootstrap("prices")
    assert st.keys == {"TCS.NS": KeyRange(covered_from=date(2021, 12, 10), last_date=date(2026, 12, 8))}
    assert store.has_state("prices")


def test_load_or_bootstrap_leaves_an_existing_state_alone(cfg):
    _bronze_prices(cfg)
    store.save_state("prices", store.SourceState(source="prices", keys=dict(KNOWN)))
    assert run_state.load_or_bootstrap("prices").keys == KNOWN


def test_after_every_key_was_reset_the_state_is_not_rebuilt(cfg):
    _bronze_prices(cfg)
    store.save_state("prices", store.SourceState(source="prices"))     # reset all keys
    assert run_state.load_or_bootstrap("prices").keys == {}


def test_load_or_bootstrap_with_no_table_writes_nothing(cfg):
    assert run_state.load_or_bootstrap("prices").keys == {}
    assert not store.has_state("prices")


def test_bhavcopy_bootstraps_one_market_key(cfg):
    df = pd.DataFrame({"symbol": ["TCS", "INFY"], "series": ["EQ", "EQ"], "bhav_date": ["2026-11-02", "2026-12-08"]})
    spark_config.write_delta_table(df, cfg.TABLE_PATHS["bronze_bhavcopy"])
    st = run_state.load_or_bootstrap("bhavcopy")
    assert st.keys == {"NSE": KeyRange(covered_from=date(2026, 11, 2), last_date=date(2026, 12, 8))}


def test_recording_writes_last_success(cfg, monkeypatch):
    monkeypatch.setenv("FINAIMINE_JOB_RUN_ID", "9c41e0d2a7b3")
    with run_state.recording("transform_gold", "run1") as rec:
        rec.rows = 42
    st = store.load_state("transform_gold")
    assert (st.last_success.run_id, st.last_success.job_run_id, st.last_success.rows) == ("run1", "9c41e0d2a7b3", 42)
    assert st.last_attempt.status == "succeeded"


def test_recording_stores_keys_and_no_data(cfg):
    with run_state.recording("prices", "run1") as rec:
        rec.keys = dict(KNOWN)
        rec.no_data = ["OLDCO.NS"]
    st = store.load_state("prices")
    assert st.keys == KNOWN and st.last_attempt.no_data == ["OLDCO.NS"]


def test_recording_a_failure_keeps_keys_and_raises_again(cfg):
    store.save_state("prices", store.SourceState(source="prices", keys=dict(KNOWN)))
    with pytest.raises(RuntimeError, match="boom"):
        with run_state.recording("prices", "run2") as rec:
            rec.keys = {}
            raise RuntimeError("boom\nsecond line")
    st = store.load_state("prices")
    assert st.keys == KNOWN and st.last_success is None
    assert st.last_attempt.status == "failed" and st.last_attempt.error == "RuntimeError: boom"


def _break_state(source):
    folder = store.root() / "state"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{source}.json").write_text("{broken", encoding="utf-8")


def test_rebuild_replaces_a_broken_state_file(cfg):
    _bronze_prices(cfg)
    _break_state("prices")
    rebuilt = run_state.bootstrap("prices", write=True)
    assert rebuilt.keys == {"TCS.NS": KeyRange(covered_from=date(2021, 12, 10), last_date=date(2026, 12, 8))}
    assert store.load_state("prices").keys == rebuilt.keys


def test_a_broken_state_file_heals_on_the_next_success(cfg):
    _break_state("news")
    with run_state.recording("news", "r1") as rec:
        rec.rows = 3
    assert store.load_state("news").last_success.rows == 3


def test_a_windowed_ingest_with_a_broken_state_file_stops_and_names_the_fix(cfg):
    _break_state("prices")
    with pytest.raises(store.ConfigError, match="Rebuild run state from tables"):
        run_state.load_or_bootstrap("prices")


def test_a_failed_windowed_step_never_swaps_a_broken_file_for_empty_dates(cfg):
    # An empty key list would read as "reset everything" and refetch years; a broken file stops runs instead.
    _break_state("prices")
    with pytest.raises(RuntimeError):
        with run_state.recording("prices", "r1"):
            raise RuntimeError("boom")
    assert (store.root() / "state" / "prices.json").read_text(encoding="utf-8") == "{broken"
