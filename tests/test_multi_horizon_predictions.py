"""Tests for multi-horizon features, pooled-gb model, scoring, legacy import, QA, and runtime."""

from datetime import date, datetime, time as dt_time, timezone
import logging
import time

import numpy as np
import pandas as pd
import pytest

import run_pipeline
from config import spark_config
from config.markets import IN
from config.spark_config import read_delta_table, write_delta_table
from etl import qa, score_predictions
from models import train
from models.base import Forecaster
from models.features import FEATURE_COLS, attach_horizon_label, build_feature_panel, market_calendar
from models.horizons import HORIZON_IDS, LEGACY_MODEL_ID, make_guess_id
from models.pooled_gb import PooledGBForecaster


@pytest.fixture
def warehouse(tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    for name in list(train.TABLE_PATHS):
        monkeypatch.setitem(train.TABLE_PATHS, name, str(tmp_path / name))
    monkeypatch.setattr(train, "ARTIFACTS_DIR", tmp_path / "artifacts")
    monkeypatch.setattr(qa, "TABLE_PATHS", train.TABLE_PATHS)
    monkeypatch.setattr(score_predictions, "TABLE_PATHS", train.TABLE_PATHS)
    return train.TABLE_PATHS


def _synthetic_gold(
    tickers=("AAA.NS", "BBB.NS", "CCC.NS", "DDD.NS"),
    n_sessions=360,
    seed=7,
    dates=None,
    drift=0.0006,
):
    rng = np.random.default_rng(seed)
    if dates is None:
        dates = pd.bdate_range("2023-01-02", periods=n_sessions).strftime("%Y-%m-%d").tolist()
    else:
        n_sessions = len(dates)
    rows = []
    # Market index
    n_px = 10000.0 * np.cumprod(1.0 + rng.normal(drift, 0.008, n_sessions))
    for d, p in zip(dates, n_px):
        rows.append({"ticker": "^NSEI", "date": d, "close": p, "adj_close": p, "high": p * 1.005, "low": p * 0.995})
    for t in tickers:
        rets = rng.normal(drift, 0.015, n_sessions)
        px = 100.0 * np.cumprod(1.0 + rets)
        for d, p in zip(dates, px):
            rows.append({
                "ticker": t,
                "date": d,
                "close": p,
                "adj_close": p,
                "high": p * 1.01,
                "low": p * 0.99,
            })
    return pd.DataFrame(rows)


def test_label_alignment_skips_holidays_by_market_calendar():
    # Wednesday 2026-01-07 is a holiday (absent from ^NSEI dates).
    cal = ["2026-01-05", "2026-01-06", "2026-01-08", "2026-01-09", "2026-01-12"]
    prices = [100.0, 102.0, 110.0, 121.0, 132.0]
    rows = [{"ticker": "^NSEI", "date": d, "close": 20000.0, "adj_close": 20000.0} for d in cal]
    rows += [{"ticker": "AAA.NS", "date": d, "close": p, "adj_close": p} for d, p in zip(cal, prices)]
    # Add a holiday row for AAA.NS that isn't on ^NSEI calendar (must not count as a session).
    rows.append({"ticker": "AAA.NS", "date": "2026-01-07", "close": 999.0, "adj_close": 999.0})
    panel, calendar, cal_adj = build_feature_panel(pd.DataFrame(rows))
    assert calendar == cal
    # A row on a market holiday never starts a guess and never counts as history.
    assert "2026-01-07" not in set(panel["date"])
    assert panel["history_count"].max() == len(cal)

    l1 = attach_horizon_label(panel, cal_adj, 1)
    l2 = attach_horizon_label(panel, cal_adj, 2)
    by_date = panel.assign(l1=l1, l2=l2).set_index("date")
    # 1 session after 2026-01-06 is 2026-01-08 (skipping holiday 2026-01-07).
    assert by_date.loc["2026-01-06", "l1"] == pytest.approx(110.0 / 102.0 - 1.0)
    assert by_date.loc["2026-01-05", "l2"] == pytest.approx(110.0 / 100.0 - 1.0)
    assert pd.isna(by_date.loc["2026-01-12", "l1"])
    assert pd.isna(by_date.loc["2026-01-09", "l2"])


def test_no_leakage_changing_future_rows_never_changes_past_features_or_guess():
    df = _synthetic_gold(n_sessions=260, seed=11)
    cutoff_date = sorted(df["date"].unique())[200]

    panel_a, cal_a, adj_a = build_feature_panel(df)
    df_mut = df.copy()
    future_mask = df_mut["date"] > cutoff_date
    df_mut.loc[future_mask, "adj_close"] = df_mut.loc[future_mask, "adj_close"] * 5.0
    df_mut.loc[future_mask, "close"] = df_mut.loc[future_mask, "close"] * 5.0
    panel_b, cal_b, adj_b = build_feature_panel(df_mut)

    past_a = panel_a[panel_a["date"] <= cutoff_date].reset_index(drop=True)
    past_b = panel_b[panel_b["date"] <= cutoff_date].reset_index(drop=True)
    pd.testing.assert_frame_equal(
        past_a[["ticker", "date", *FEATURE_COLS]],
        past_b[["ticker", "date", *FEATURE_COLS]],
    )

    # Purged training set for a fold starting right after cutoff_date must match exactly.
    h = 10
    cal_pos = {d: i for i, d in enumerate(cal_a)}
    test_start_idx = cal_pos[cutoff_date] + 1
    la = attach_horizon_label(panel_a, adj_a, h)
    lb = attach_horizon_label(panel_b, adj_b, h)
    tr_a = panel_a[(panel_a["cal_idx"] + h < test_start_idx) & la.notna()].copy()
    tr_a["label"] = la.loc[tr_a.index]
    tr_b = panel_b[(panel_b["cal_idx"] + h < test_start_idx) & lb.notna()].copy()
    tr_b["label"] = lb.loc[tr_b.index]
    pd.testing.assert_series_equal(tr_a["label"].reset_index(drop=True), tr_b["label"].reset_index(drop=True))

    ma, mb = PooledGBForecaster(), PooledGBForecaster()
    ma.fit(tr_a, h)
    mb.fit(tr_b, h)
    probe = past_a[past_a["date"] == cutoff_date]
    np.testing.assert_allclose(ma.predict(probe), mb.predict(probe), rtol=0, atol=0)


def test_pooled_gb_produces_both_directions_and_is_deterministic():
    df = _synthetic_gold(tickers=("A.NS", "B.NS", "C.NS", "D.NS", "E.NS"), n_sessions=300, seed=42, drift=0.002)
    panel, _, cal_adj = build_feature_panel(df)
    labels = attach_horizon_label(panel, cal_adj, 5)
    train_df = panel[labels.notna()].copy()
    train_df["label"] = labels.loc[train_df.index]

    m1, m2 = PooledGBForecaster(random_state=42), PooledGBForecaster(random_state=42)
    m1.fit(train_df, 5)
    m2.fit(train_df, 5)
    p1 = m1.predict(train_df)
    p2 = m2.predict(train_df)
    np.testing.assert_array_equal(p1, p2)
    assert np.any(p1 > 0.0) and np.any(p1 < 0.0)


def test_few_rows_skips_short_history_stocks(warehouse):
    df = _synthetic_gold(tickers=("LONG.NS", "SHORT.NS"), n_sessions=160, seed=3)
    # Keep only 50 sessions for SHORT.NS (below 80-session minimum).
    short_dates = set(sorted(df["date"].unique())[-50:])
    df = df[~((df["ticker"] == "SHORT.NS") & (~df["date"].isin(short_dates)))]
    write_delta_table(df, warehouse["gold_stock_features"])

    preds = train.train_and_predict_all(run_id="r-short", persist_artifacts=False)
    guesses = read_delta_table(warehouse["gold_prediction_guesses"])
    assert set(guesses["ticker"].unique()) == {"LONG.NS"}
    assert set(preds["ticker"].unique()) == {"LONG.NS"}
    assert set(preds["horizon"].unique()) == {"1-session"}
    assert set(preds["direction"].unique()) <= {"BULLISH", "BEARISH"}


def test_stock_behind_the_newest_session_gets_no_new_guess(warehouse):
    df = _synthetic_gold(n_sessions=360, seed=3)
    newest = sorted(df["date"].unique())
    # AAA.NS stopped trading five sessions ago; the other stocks' later returns are in the final fit.
    df = df[~((df["ticker"] == "AAA.NS") & (df["date"] > newest[-6]))]
    write_delta_table(df, warehouse["gold_stock_features"])
    train.train_and_predict_all(persist_artifacts=False)
    guesses = read_delta_table(warehouse["gold_prediction_guesses"])
    assert set(guesses["ticker"]) == {"BBB.NS", "CCC.NS", "DDD.NS"}
    assert set(guesses["as_of_date"]) == {newest[-1]}
    assert set(guesses["model_id"]) == {"pooled-gb", "stock-gb"}
    preds = read_delta_table(warehouse["gold_predictions"])
    assert set(preds["model_version"]) == {"3.0"}


def test_stock_without_a_current_adjusted_price_gets_no_guess(warehouse):
    df = _synthetic_gold(n_sessions=360, seed=4)
    df.loc[(df["ticker"] == "AAA.NS") & (df["date"] == df["date"].max()), "adj_close"] = np.nan
    write_delta_table(df, warehouse["gold_stock_features"])
    train.train_and_predict_all(persist_artifacts=False)
    guesses = read_delta_table(warehouse["gold_prediction_guesses"])
    assert set(guesses["ticker"]) == {"BBB.NS", "CCC.NS", "DDD.NS"}


def test_past_tests_leave_out_rows_too_young_for_a_live_guess(warehouse):
    df = _synthetic_gold(n_sessions=360, seed=5)
    dates = sorted(df["date"].unique())
    write_delta_table(df[~((df["ticker"] == "AAA.NS") & (df["date"] < dates[250]))], warehouse["gold_stock_features"])
    train.train_and_predict_all(persist_artifacts=False)
    backtests = read_delta_table(warehouse["gold_prediction_backtests"])
    pooled_bt = backtests[backtests["model_id"] == "pooled-gb"].set_index("horizon")
    # Three full stocks over sessions 180..358, and the new one only from its 80th session (329) on.
    assert pooled_bt.loc["1D", "n"] == 3 * 179 + 30


def test_failing_model_does_not_stop_other_models(warehouse):
    class BrokenModel(Forecaster):
        id = "broken-model"
        label = "Broken"
        version = "0.1"
        description = "Always raises."

        def fit(self, train_frame: pd.DataFrame, horizon_sessions: int) -> None:
            raise RuntimeError("boom")

        def predict(self, frame: pd.DataFrame) -> np.ndarray:
            raise RuntimeError("boom")

    df = _synthetic_gold(tickers=("AAA.NS", "BBB.NS"), n_sessions=140, seed=5)
    write_delta_table(df, warehouse["gold_stock_features"])

    preds, report = train.train_and_predict_with_report(
        run_id="r-fail",
        forecasters=(BrokenModel, PooledGBForecaster),
        persist_artifacts=False,
    )
    assert not preds.empty
    assert report.failed == ["broken-model"]
    assert report.succeeded == ["pooled-gb"]
    assert not report.ok
    guesses = read_delta_table(warehouse["gold_prediction_guesses"])
    assert set(guesses["model_id"].unique()) == {"pooled-gb"}


def test_all_three_models_run_and_sector_skips_without_profiles(warehouse, monkeypatch, tmp_path):
    monkeypatch.setitem(warehouse, "silver_shareholding", str(tmp_path / "silver_shareholding"))
    monkeypatch.setitem(warehouse, "silver_company_profile", str(tmp_path / "silver_company_profile"))
    tickers = ("IT1.NS", "IT2.NS", "IT3.NS", "IT4.NS")
    df = _synthetic_gold(tickers=tickers, n_sessions=360, seed=21)
    write_delta_table(df, warehouse["gold_stock_features"])

    # Without profiles: sector-gb is skipped cleanly (not failed); pooled-gb and stock-gb succeed.
    preds_no_prof, rep_no_prof = train.train_and_predict_with_report(
        run_id="r-noprof",
        persist_artifacts=False,
    )
    assert not preds_no_prof.empty
    assert rep_no_prof.ok
    assert rep_no_prof.skipped == ["sector-gb"]
    assert set(rep_no_prof.succeeded) == {"pooled-gb", "stock-gb"}

    # With profiles and shareholding: all three succeed and gold_predictions stays default-only.
    profiles = pd.DataFrame([
        {"ticker": t, "as_of_date": "2024-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"}
        for t in tickers
    ])
    sh = pd.DataFrame([
        {
            "ticker": t, "quarter_end": "2023-06-30", "published_at": "2023-07-15",
            "filing_id": f"{t}-q1", "promoters_pct": 50.0, "dii_pct": 20.0, "fii_pct": 15.0,
        }
        for t in tickers
    ])
    write_delta_table(profiles, warehouse["silver_company_profile"])
    write_delta_table(sh, warehouse["silver_shareholding"])

    preds_all, rep_all = train.train_and_predict_with_report(
        run_id="r-all3",
        persist_artifacts=False,
    )
    assert rep_all.ok
    assert set(rep_all.succeeded) == {"pooled-gb", "stock-gb", "sector-gb"}
    assert rep_all.skipped == []
    guesses = read_delta_table(warehouse["gold_prediction_guesses"])
    guesses_all3 = guesses[guesses["run_id"] == "r-all3"]
    assert set(guesses_all3["model_id"].unique()) == {"pooled-gb", "stock-gb", "sector-gb"}
    assert set(preds_all["model_version"].unique()) == {"3.0"}
    assert len(preds_all) == len(tickers)


def test_scoring_rules_and_idempotence(warehouse):
    dates = pd.bdate_range("2026-01-05", periods=20).strftime("%Y-%m-%d").tolist()
    # Index calendar covers all 20 sessions.
    feat_rows = [{"ticker": "^NSEI", "date": d, "close": 20000.0, "adj_close": 20000.0} for d in dates]
    # AAA: normal move +10% from d0 to d1, flat 0% from d1 to d2.
    aaa_px = [100.0, 110.0, 110.0] + [110.0] * 17
    for d, p in zip(dates, aaa_px):
        feat_rows.append({"ticker": "AAA.NS", "date": d, "close": p, "adj_close": p})
    # BBB: missing target price for d0->d1 (>=10 sessions elapsed -> no_price) and d17->d18 (<10 -> pending).
    for i, d in enumerate(dates):
        if i in (1, 18):
            continue
        feat_rows.append({"ticker": "BBB.NS", "date": d, "close": 100.0, "adj_close": 100.0})
    # CCC: price break (-40% in one session) between d0 and d1.
    ccc_px = [100.0, 60.0] + [60.0] * 18
    for d, p in zip(dates, ccc_px):
        feat_rows.append({"ticker": "CCC.NS", "date": d, "close": p, "adj_close": p})
    write_delta_table(pd.DataFrame(feat_rows), warehouse["gold_stock_features"])

    def g(run_id, ticker, as_of, h_id, h_sess, issued_at, direction, pred_ret=0.01):
        return {
            "guess_id": make_guess_id("pooled-gb", "3.0", run_id, ticker, as_of, h_id),
            "model_id": "pooled-gb",
            "model_version": "3.0",
            "run_id": run_id,
            "ticker": ticker,
            "as_of_date": as_of,
            "horizon": h_id,
            "horizon_sessions": h_sess,
            "issued_at": issued_at,
            "origin_close": 100.0,
            "predicted_return": pred_ret,
            "implied_close": 101.0,
            "direction": direction,
            "train_end_date": dates[0],
            "target_date_est": dates[min(len(dates) - 1, dates.index(as_of) + h_sess)],
        }

    # d0 = 2026-01-05, d1 = 2026-01-06 -> 09:15 IST cutoff is 03:45 UTC on 2026-01-06.
    guesses = pd.DataFrame([
        # On-time first run (counted, right)
        g("r1", "AAA.NS", dates[0], "1D", 1, "2026-01-05T14:00:00+00:00", "UP"),
        # Repeat on-time run for same slot (not counted, reason=repeat, still stores realized_return/right)
        g("r2", "AAA.NS", dates[0], "1D", 1, "2026-01-05T15:00:00+00:00", "UP"),
        # Late run at exactly 09:15 IST = 03:45 UTC on next session (not counted, reason=late, still stores realized)
        g("r3", "AAA.NS", dates[0], "1D", 1, "2026-01-06T03:45:00+00:00", "DOWN"),
        # Realized 0% counts as wrong for both UP and DOWN
        g("r1", "AAA.NS", dates[1], "1D", 1, "2026-01-06T14:00:00+00:00", "UP"),
        g("r1", "AAA.NS", dates[1], "1D", 1, "2026-01-06T14:00:00+00:00", "DOWN") | {
            "guess_id": "zero-down-test", "model_id": "other-m"
        },
        # Missing price with >=10 sessions elapsed -> no_price
        g("r1", "BBB.NS", dates[0], "1D", 1, "2026-01-05T14:00:00+00:00", "UP"),
        # Price break (-40%) -> price_break, still stores realized_return/right
        g("r1", "CCC.NS", dates[0], "1D", 1, "2026-01-05T14:00:00+00:00", "DOWN"),
        # Pending: target session beyond end of calendar (no outcome row yet)
        g("r1", "AAA.NS", dates[-1], "1D", 1, "2026-01-30T14:00:00+00:00", "UP"),
        # Pending no_price: missing price on d18 with <10 sessions past target
        g("r1", "BBB.NS", dates[17], "1D", 1, "2026-01-28T14:00:00+00:00", "UP"),
    ])
    write_delta_table(guesses, warehouse["gold_prediction_guesses"])

    scored_first = score_predictions.score_predictions()
    assert len(scored_first) == 7  # 9 guesses minus 2 pending

    out = read_delta_table(warehouse["gold_prediction_outcomes"]).set_index("guess_id")
    r1_id = make_guess_id("pooled-gb", "3.0", "r1", "AAA.NS", dates[0], "1D")
    r2_id = make_guess_id("pooled-gb", "3.0", "r2", "AAA.NS", dates[0], "1D")
    r3_id = make_guess_id("pooled-gb", "3.0", "r3", "AAA.NS", dates[0], "1D")
    z_up = make_guess_id("pooled-gb", "3.0", "r1", "AAA.NS", dates[1], "1D")
    b_id = make_guess_id("pooled-gb", "3.0", "r1", "BBB.NS", dates[0], "1D")
    c_id = make_guess_id("pooled-gb", "3.0", "r1", "CCC.NS", dates[0], "1D")

    assert bool(out.loc[r1_id, "counted"]) is True and bool(out.loc[r1_id, "right"]) is True
    assert bool(out.loc[r2_id, "counted"]) is False and out.loc[r2_id, "reason"] == "repeat"
    assert out.loc[r2_id, "realized_return"] == pytest.approx(0.10) and bool(out.loc[r2_id, "right"]) is True
    assert bool(out.loc[r3_id, "counted"]) is False and out.loc[r3_id, "reason"] == "late"
    assert out.loc[r3_id, "realized_return"] == pytest.approx(0.10) and bool(out.loc[r3_id, "right"]) is False
    assert bool(out.loc[z_up, "right"]) is False and bool(out.loc["zero-down-test", "right"]) is False
    assert bool(out.loc[b_id, "counted"]) is False and out.loc[b_id, "reason"] == "no_price"
    assert pd.isna(out.loc[b_id, "realized_return"])
    assert bool(out.loc[c_id, "counted"]) is False and out.loc[c_id, "reason"] == "price_break"
    assert out.loc[c_id, "realized_return"] == pytest.approx(-0.40) and bool(out.loc[c_id, "right"]) is True

    # Re-running scoring changes nothing (idempotent, insert-only).
    scored_second = score_predictions.score_predictions()
    assert scored_second.empty
    out_after = read_delta_table(warehouse["gold_prediction_outcomes"])
    assert len(out_after) == len(out)


def test_legacy_import_is_one_time_and_idempotent(warehouse):
    legacy = pd.DataFrame([{
        "ticker": "RELIANCE.NS",
        "as_of_date": "2026-12-08",
        "current_close": 2900.0,
        "predicted_return": 0.005,
        "implied_close": 2914.5,
        "baseline_return": 0.0,
        "direction": "BULLISH",
        "model_version": "v2.0-return-gb",
        "horizon": "1-session",
        "test_mae_return": 0.01,
        "test_direction_accuracy": 0.52,
        "baseline_mae_return": 0.011,
        "baseline_direction_accuracy": 0.50,
        "beats_baseline": True,
        "train_end_date": "2026-10-01",
        "_predicted_at": "2026-12-08T14:00:00+00:00",
    }])
    write_delta_table(legacy, warehouse["gold_predictions"])

    first = score_predictions.import_legacy_predictions()
    second = score_predictions.import_legacy_predictions()
    assert first == 1 and second == 0

    guesses = read_delta_table(warehouse["gold_prediction_guesses"])
    assert len(guesses) == 1
    row = guesses.iloc[0]
    assert row["model_id"] == LEGACY_MODEL_ID
    assert row["model_version"] == "v2.0-return-gb"
    assert row["horizon"] == "1D" and int(row["horizon_sessions"]) == 1
    assert row["direction"] == "UP"
    assert row["issued_at"] == "2026-12-08T14:00:00+00:00"


def test_qa_flags_stale_horizon_even_when_one_horizon_is_fresh(warehouse):
    gold = pd.DataFrame([
        {"ticker": "AAA.NS", "date": "2026-12-04", "close": 100.0, "adj_close": 100.0, "high": 101.0, "low": 99.0}
    ])
    write_delta_table(gold, warehouse["gold_stock_features"])
    guesses = pd.DataFrame([
        {
            "guess_id": f"g-{m.id}-{h}",
            "model_id": m.id,
            "model_version": m.version,
            "run_id": "r1",
            "ticker": "AAA.NS",
            "as_of_date": "2026-12-04" if h == "1D" else "2026-12-01",
            "horizon": h,
            "horizon_sessions": 1,
            "issued_at": "2026-12-04T14:00:00+00:00",
            "origin_close": 100.0,
            "predicted_return": 0.001,
            "implied_close": 100.1,
            "direction": "UP",
            "train_end_date": "2026-11-01",
            "target_date_est": "2026-12-05",
        }
        for m in (PooledGBForecaster,)
        for h in HORIZON_IDS
    ])
    write_delta_table(guesses, warehouse["gold_prediction_guesses"])

    issues = [i for i in qa.run_qa() if i.startswith("gold_prediction_guesses: pooled-gb/")]
    assert len(issues) == 7


def test_realistic_size_runtime_benchmark(warehouse, capsys):
    tickers = tuple(f"STK{i:02d}.NS" for i in range(75))
    df = _synthetic_gold(tickers=tickers, n_sessions=2460, seed=123)
    write_delta_table(df, warehouse["gold_stock_features"])

    t0 = time.perf_counter()
    preds = train.train_and_predict_all(
        run_id="r-bench",
        forecasters=(PooledGBForecaster,),
        persist_artifacts=False,
    )
    elapsed = time.perf_counter() - t0
    print(f"\n[benchmark] 75 stocks x 2460 sessions full train+backtest: {elapsed:.2f}s ({len(preds)} 1D rows)")

    guesses = read_delta_table(warehouse["gold_prediction_guesses"])
    backtests = read_delta_table(warehouse["gold_prediction_backtests"])
    assert len(preds) == 75
    assert len(guesses) == 75 * len(HORIZON_IDS)
    assert len(backtests) == len(HORIZON_IDS)
    assert set(guesses["direction"].unique()) == {"UP", "DOWN"}
    # Should finish comfortably within a few minutes.
    assert elapsed < 300.0


def test_score_predictions_ignores_open_session(warehouse):
    d1, d2 = "2026-12-23", "2026-12-24"
    feat = pd.DataFrame([
        {"ticker": "^NSEI", "date": d1, "close": 20000.0, "adj_close": 20000.0, "volume": 0.0},
        {"ticker": "^NSEI", "date": d2, "close": 20100.0, "adj_close": 20100.0, "volume": 0.0},
        {"ticker": "AAA.NS", "date": d1, "close": 100.0, "adj_close": 100.0, "volume": 1000.0},
        {"ticker": "AAA.NS", "date": d2, "close": 105.0, "adj_close": 105.0, "volume": 1000.0},
    ])
    write_delta_table(feat, warehouse["gold_stock_features"])
    gid = make_guess_id("pooled-gb", "3.0", "r-open", "AAA.NS", d1, "1D")
    guesses = pd.DataFrame([{
        "guess_id": gid,
        "model_id": "pooled-gb",
        "model_version": "3.0",
        "run_id": "r-open",
        "ticker": "AAA.NS",
        "as_of_date": d1,
        "horizon": "1D",
        "horizon_sessions": 1,
        "issued_at": "2026-12-23T14:00:00+00:00",
        "origin_close": 100.0,
        "predicted_return": 0.01,
        "implied_close": 101.0,
        "direction": "UP",
        "train_end_date": d1,
        "target_date_est": d2,
    }])
    write_delta_table(guesses, warehouse["gold_prediction_guesses"])

    # At d2 15:45:00 IST (not yet final), target session d2 must NOT be scored.
    at_close = datetime.combine(date.fromisoformat(d2), dt_time(15, 45, 0), tzinfo=IN.tz).astimezone(timezone.utc)
    assert score_predictions.score_predictions(now_fn=lambda: at_close).empty

    # At d2 15:45:01 IST (final), target session d2 IS scored.
    after_close = datetime.combine(date.fromisoformat(d2), dt_time(15, 45, 1), tzinfo=IN.tz).astimezone(timezone.utc)
    scored = score_predictions.score_predictions(now_fn=lambda: after_close)
    assert len(scored) == 1 and scored.iloc[0]["target_date"] == d2


def test_market_calendar_includes_active_trading_days_and_ignores_zero_volume(warehouse):
    # Equities trade 24, 28, 29 Dec with volume > 0; ^NSEI lacks 28 Dec.
    # Holiday 2026-01-15 has zero-volume / NaN rows only.
    rows = [
        {"ticker": "^NSEI", "date": "2026-12-24", "close": 24000.0, "adj_close": 24000.0, "volume": 0.0},
        {"ticker": "^NSEI", "date": "2026-12-29", "close": 24200.0, "adj_close": 24200.0, "volume": 0.0},
        {"ticker": "AAA.NS", "date": "2026-12-24", "close": 100.0, "adj_close": 100.0, "volume": 1000.0},
        {"ticker": "AAA.NS", "date": "2026-12-28", "close": 102.0, "adj_close": 102.0, "volume": 1000.0},
        {"ticker": "AAA.NS", "date": "2026-12-29", "close": 103.0, "adj_close": 103.0, "volume": 1000.0},
        {"ticker": "AAA.NS", "date": "2026-01-15", "close": 99.0, "adj_close": 99.0, "volume": 0.0},
        {"ticker": "BBB.NS", "date": "2026-01-15", "close": 50.0, "adj_close": 50.0, "volume": np.nan},
    ]
    df = pd.DataFrame(rows)
    cal = market_calendar(df)
    assert cal == ["2026-12-24", "2026-12-28", "2026-12-29"]

    # Threshold: 1 of 10 active (10%) counts; 1 of 11 active (<10%) does not.
    base_10 = [{"ticker": f"T{i}.NS", "date": "2026-12-24", "volume": 10.0} for i in range(10)]
    df_10 = pd.DataFrame(base_10 + [{"ticker": "T0.NS", "date": "2026-12-28", "volume": 5.0}])
    assert "2026-12-28" in market_calendar(df_10)
    df_11 = pd.DataFrame(
        base_10
        + [{"ticker": "T10.NS", "date": "2026-12-24", "volume": 10.0}]
        + [{"ticker": "T0.NS", "date": "2026-12-28", "volume": 5.0}]
    )
    assert "2026-12-28" not in market_calendar(df_11)

    # Feature panel works when ^NSEI lacks 2026-12-28: excess_return is NaN (not 0).
    panel, panel_cal, _ = build_feature_panel(df[df["date"] >= "2026-12-24"])
    assert panel_cal == ["2026-12-24", "2026-12-28", "2026-12-29"]
    aaa = panel[panel["ticker"] == "AAA.NS"].set_index("date")
    assert pd.isna(aaa.loc["2026-12-28", "excess_return"])
    assert pd.isna(aaa.loc["2026-12-29", "excess_return"])

    # Scoring: 1D guess as of 24 Dec issued after 28 Dec's close is `late`, target 28 Dec.
    write_delta_table(df[df["date"] >= "2026-12-24"], warehouse["gold_stock_features"])
    gid = make_guess_id("pooled-gb", "3.0", "r-cal", "AAA.NS", "2026-12-24", "1D")
    write_delta_table(pd.DataFrame([{
        "guess_id": gid,
        "model_id": "pooled-gb",
        "model_version": "3.0",
        "run_id": "r-cal",
        "ticker": "AAA.NS",
        "as_of_date": "2026-12-24",
        "horizon": "1D",
        "horizon_sessions": 1,
        "issued_at": "2026-12-28T11:00:00+00:00",  # 16:30 IST after 28 Dec close
        "origin_close": 100.0,
        "predicted_return": 0.01,
        "implied_close": 101.0,
        "direction": "UP",
        "train_end_date": "2026-12-24",
        "target_date_est": "2026-12-28",
    }]), warehouse["gold_prediction_guesses"])
    scored = score_predictions.score_predictions(
        now_fn=lambda: datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)
    )
    assert len(scored) == 1
    assert scored.iloc[0]["target_date"] == "2026-12-28"
    assert scored.iloc[0]["reason"] == "late"
    assert bool(scored.iloc[0]["counted"]) is False

    # Vectorised check on 180k rows completes quickly.
    big_dates = pd.bdate_range("2016-01-01", periods=2400).strftime("%Y-%m-%d").tolist()
    big_df = pd.DataFrame({
        "ticker": np.repeat([f"S{i:02d}.NS" for i in range(75)], len(big_dates)),
        "date": np.tile(big_dates, 75),
        "volume": 1000.0,
    })
    t0 = time.perf_counter()
    big_cal = market_calendar(big_df)
    assert len(big_cal) == 2400
    assert (time.perf_counter() - t0) < 5.0


def test_scoring_mixed_valid_and_null_issued_at(warehouse):
    feat = pd.DataFrame([
        {"ticker": "^NSEI", "date": "2026-01-05", "close": 20000.0, "adj_close": 20000.0, "volume": 0.0},
        {"ticker": "^NSEI", "date": "2026-01-06", "close": 20100.0, "adj_close": 20100.0, "volume": 0.0},
        {"ticker": "AAA.NS", "date": "2026-01-05", "close": 100.0, "adj_close": 100.0, "volume": 1000.0},
        {"ticker": "AAA.NS", "date": "2026-01-06", "close": 104.0, "adj_close": 104.0, "volume": 1000.0},
    ])
    write_delta_table(feat, warehouse["gold_stock_features"])
    id_valid = make_guess_id("pooled-gb", "3.0", "r-ok", "AAA.NS", "2026-01-05", "1D")
    id_null = make_guess_id("pooled-gb", "3.0", "r-null", "AAA.NS", "2026-01-05", "1D")
    guesses = pd.DataFrame([
        {
            "guess_id": id_valid, "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r-ok",
            "ticker": "AAA.NS", "as_of_date": "2026-01-05", "horizon": "1D", "horizon_sessions": 1,
            "issued_at": "2026-01-05T14:00:00+00:00", "origin_close": 100.0, "predicted_return": 0.02,
            "implied_close": 102.0, "direction": "UP", "train_end_date": "2026-01-05", "target_date_est": "2026-01-06",
        },
        {
            "guess_id": id_null, "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r-null",
            "ticker": "AAA.NS", "as_of_date": "2026-01-05", "horizon": "1D", "horizon_sessions": 1,
            "issued_at": None, "origin_close": 100.0, "predicted_return": 0.02,
            "implied_close": 102.0, "direction": "UP", "train_end_date": "2026-01-05", "target_date_est": "2026-01-06",
        },
    ])
    write_delta_table(guesses, warehouse["gold_prediction_guesses"])

    out = score_predictions.score_predictions().set_index("guess_id")
    assert bool(out.loc[id_valid, "counted"]) is True
    assert pd.isna(out.loc[id_valid, "reason"])
    assert bool(out.loc[id_null, "counted"]) is False
    assert out.loc[id_null, "reason"] == "late"


def test_guesses_are_append_only_for_same_run_id(warehouse, caplog):
    df = _synthetic_gold(tickers=("AAA.NS", "BBB.NS"), n_sessions=140, seed=9)
    write_delta_table(df, warehouse["gold_stock_features"])

    train.train_and_predict_all(run_id="r-same", persist_artifacts=False)
    original = read_delta_table(warehouse["gold_prediction_guesses"]).sort_values("guess_id").reset_index(drop=True)
    # Tamper with stored rows to prove the second run with the same run_id does NOT overwrite them.
    sentinel = original.copy()
    sentinel["issued_at"] = "2020-01-01T00:00:00+00:00"
    sentinel["predicted_return"] = 0.123456
    write_delta_table(sentinel, warehouse["gold_prediction_guesses"], mode="overwrite")

    with caplog.at_level(logging.INFO, logger="models.train"):
        train.train_and_predict_all(run_id="r-same", persist_artifacts=False)

    after = read_delta_table(warehouse["gold_prediction_guesses"]).sort_values("guess_id").reset_index(drop=True)
    assert len(after) == len(sentinel)
    assert (after["issued_at"] == "2020-01-01T00:00:00+00:00").all()
    assert (after["predicted_return"] == 0.123456).all()
    assert f"Skipped {len(sentinel)} existing guess(es)" in caplog.text
    # gold_predictions and gold_prediction_backtests remain populated via upsert.
    assert not read_delta_table(warehouse["gold_predictions"]).empty
    assert not read_delta_table(warehouse["gold_prediction_backtests"]).empty


def test_scoring_accepts_a_guesses_table_without_issued_at(warehouse):
    write_delta_table(pd.DataFrame([
        {"ticker": t, "date": d, "close": p, "adj_close": p, "volume": 1000.0}
        for t, p in (("^NSEI", 20000.0), ("AAA.NS", 100.0)) for d in ("2026-01-05", "2026-01-06")
    ]), warehouse["gold_stock_features"])
    gid = make_guess_id("pooled-gb", "3.0", "r", "AAA.NS", "2026-01-05", "1D")
    write_delta_table(pd.DataFrame([{
        "guess_id": gid, "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r",
        "ticker": "AAA.NS", "as_of_date": "2026-01-05", "horizon": "1D", "horizon_sessions": 1,
        "origin_close": 100.0, "predicted_return": 0.02, "implied_close": 102.0, "direction": "UP",
        "train_end_date": "2026-01-05", "target_date_est": "2026-01-06",
    }]), warehouse["gold_prediction_guesses"])
    out = score_predictions.score_predictions().set_index("guess_id")
    assert out.loc[gid, "reason"] == "late" and not bool(out.loc[gid, "counted"])


def test_model_with_zero_guesses_is_skipped_and_models_only_fails(warehouse, monkeypatch):
    df = _synthetic_gold(tickers=("A.NS",), n_sessions=10, seed=1)
    write_delta_table(df, warehouse["gold_stock_features"])

    _preds, report = train.train_and_predict_with_report(
        run_id="r-shallow",
        forecasters=(PooledGBForecaster,),
        persist_artifacts=False,
    )
    assert report.succeeded == []
    assert report.skipped == ["pooled-gb"]
    assert report.per_model["pooled-gb"]["status"] == "skipped"
    assert report.per_model["pooled-gb"]["reason"] == "insufficient_history"
    assert not report.ok
    with pytest.raises(RuntimeError, match="no model produced any guesses"):
        train.main()  # the Train models job

    monkeypatch.setattr(run_pipeline, "run_score_predictions", lambda **kw: None)
    monkeypatch.setattr(run_pipeline, "run_qa", lambda **kw: [])
    with pytest.raises(RuntimeError, match="no model produced any guesses"):
        run_pipeline.run_model_pipeline(run_id="r-shallow-pipeline")
