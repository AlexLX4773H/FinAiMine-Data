"""Tests for /api/predictions/*, StockDetail.forecasts, and model_overview top lists."""

import dataclasses
from pathlib import Path
import random
import re
from types import SimpleNamespace

from deltalake import write_deltalake
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.main import create_app
from jobrunner.platform import predictions as pred
from jobrunner.platform.calc import iso_dates
from jobrunner.platform.market import build_market_overview
from jobrunner.platform.predictions import _latest_backtest_map, _live_score, _with_results
from jobrunner.platform.stock_rows import model_for
from jobrunner.platform.universe import Universe, UniverseStock, load_universe
from jobrunner.platform.warehouse import TABLES, Warehouse
from models.horizons import HORIZON_IDS, make_guess_id
from tests.jobrunner.platform_factories import (
    PREDICTIONS_SCHEMA,
    make_config_store,
    make_warehouse,
    write_table,
)

TEST_PASSWORD = "test-password-123"
CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')


def _login_client(app, username="admin", password=TEST_PASSWORD) -> TestClient:
    c = TestClient(app)
    page = c.get("/login")
    token = CSRF_RE.search(page.text).group(1)
    r = c.post("/login", data={"username": username, "password": password, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 303
    return c


def _login_ui_client(app, username: str, password: str) -> TestClient:
    c = TestClient(app)
    page = c.get("/ui/login")
    token = CSRF_RE.search(page.text).group(1)
    r = c.post("/ui/login", data={"username": username, "password": password, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 303
    return c


def _make_app(tmp_path: Path, fake_queue, fake_scheduler, fake_sql, wh_root: Path, config_root: Path, *, viewer_predictions=False):
    settings = Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="192.168.1.50",
        username="admin",
        return_origins=("http://192.168.1.50:5173",),
        viewer_predictions=viewer_predictions,
    )
    db = Db(settings.db_path)
    db.init()
    return create_app(
        settings,
        queue=fake_queue,
        scheduler=fake_scheduler,
        db=db,
        sql_engine=fake_sql,
        warehouse=Warehouse(wh_root),
        config_store_path=config_root,
        start_background=False,
    )


def _seed_predictions_tables(wh_root: Path) -> None:
    g1 = make_guess_id("pooled-gb", "3.0", "r1", "RELIANCE.NS", "2026-12-08", "1D")
    g2 = make_guess_id("pooled-gb", "3.0", "r2", "RELIANCE.NS", "2026-12-09", "1D")
    g3 = make_guess_id("pooled-gb", "3.0", "r2", "RELIANCE.NS", "2026-12-09", "1W")
    g4 = make_guess_id("pooled-gb", "3.0", "r2", "RELIANCE.NS", "2026-12-08", "2D")
    g_legacy = make_guess_id("per-stock-gb", "v2.0-return-gb", "legacy-import", "RELIANCE.NS", "2026-12-08", "1D")

    guesses = pd.DataFrame([
        {
            "guess_id": g1, "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r1",
            "ticker": "RELIANCE.NS", "as_of_date": "2026-12-08", "horizon": "1D", "horizon_sessions": 1,
            "issued_at": "2026-12-08T14:00:00+00:00", "origin_close": 2900.0, "predicted_return": -0.003,
            "implied_close": 2891.3, "direction": "DOWN", "train_end_date": "2026-12-05", "target_date_est": "2026-12-09",
        },
        {
            "guess_id": g2, "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r2",
            "ticker": "RELIANCE.NS", "as_of_date": "2026-12-09", "horizon": "1D", "horizon_sessions": 1,
            "issued_at": "2026-12-09T14:00:00+00:00", "origin_close": 2936.25, "predicted_return": 0.0042,
            "implied_close": 2948.58, "direction": "UP", "train_end_date": "2026-12-08", "target_date_est": "2026-12-10",
        },
        {
            "guess_id": g3, "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r2",
            "ticker": "RELIANCE.NS", "as_of_date": "2026-12-09", "horizon": "1W", "horizon_sessions": 5,
            "issued_at": "2026-12-09T14:00:00+00:00", "origin_close": 2936.25, "predicted_return": 0.015,
            "implied_close": 2980.29, "direction": "UP", "train_end_date": "2026-12-01", "target_date_est": "2026-12-16",
        },
        {
            "guess_id": g4, "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r2",
            "ticker": "RELIANCE.NS", "as_of_date": "2026-12-08", "horizon": "2D", "horizon_sessions": 2,
            "issued_at": "2026-12-08T14:00:00+00:00", "origin_close": 2900.0, "predicted_return": -0.005,
            "implied_close": 2885.5, "direction": "DOWN", "train_end_date": "2026-12-04", "target_date_est": "2026-12-10",
        },
        {
            "guess_id": g_legacy, "model_id": "per-stock-gb", "model_version": "v2.0-return-gb", "run_id": "legacy-import",
            "ticker": "RELIANCE.NS", "as_of_date": "2026-12-08", "horizon": "1D", "horizon_sessions": 1,
            "issued_at": "2026-12-08T14:00:00+00:00", "origin_close": 2900.0, "predicted_return": 0.002,
            "implied_close": 2905.8, "direction": "UP", "train_end_date": "2026-12-05", "target_date_est": "2026-12-09",
        },
    ])
    outcomes = pd.DataFrame([
        {
            "guess_id": g1, "model_id": "pooled-gb", "model_version": "3.0", "ticker": "RELIANCE.NS",
            "as_of_date": "2026-12-08", "horizon": "1D", "target_date": "2026-12-09",
            "realized_return": -0.002, "right": True, "always_up_right": False,
            "abs_error": 0.001, "counted": True, "reason": None, "scored_at": "2026-12-09T15:00:00+00:00",
        },
    ])
    backtests = pd.DataFrame([
        {
            "model_id": "pooled-gb", "model_version": "3.0", "run_id": "r2", "horizon": "1D",
            "tested_from": "2021-01-01", "tested_to": "2026-12-08", "n": 1000,
            "right_pct": 52.5, "always_up_pct": 51.0, "up_said": 520, "up_right": 280,
            "down_said": 480, "down_right": 245, "mae": 0.012, "baseline_mae": 0.0125,
            "periods": 1000, "created_at": "2026-12-09T14:00:00+00:00",
        },
    ])
    write_deltalake(str(wh_root / "gold" / "prediction_guesses"), guesses, mode="overwrite")
    write_deltalake(str(wh_root / "gold" / "prediction_outcomes"), outcomes, mode="overwrite")
    write_deltalake(str(wh_root / "gold" / "prediction_backtests"), backtests, mode="overwrite")


def test_predictions_api_shapes_auth_and_validation(tmp_path, fake_queue, fake_scheduler, fake_sql):
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    make_warehouse(wh_root)
    make_config_store(cfg_root)
    _seed_predictions_tables(wh_root)

    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql, wh_root, cfg_root)
    app.state.users.create("val", "viewer", "val-password-123")
    app.state.users.create("rob", "reader", "rob-password-123")

    anon = TestClient(app)
    assert anon.get("/api/predictions/board").status_code == 401
    assert anon.get("/api/predictions/latest").status_code == 401
    assert anon.get("/api/predictions/stocks/RELIANCE").status_code == 401

    viewer = _login_ui_client(app, "val", "val-password-123")
    ui_h = {"X-FinAiMine-Session-Scope": "ui"}
    for path in ("/api/predictions/board", "/api/predictions/latest", "/api/predictions/stocks/RELIANCE"):
        r = viewer.get(path, headers=ui_h)
        assert r.status_code == 403, path
        assert r.headers.get("cache-control") == "private, no-store"
    # StockDetail forecasts is null when predictions are hidden from viewer.
    detail_v = viewer.get("/api/stocks/RELIANCE", headers=ui_h).json()
    assert detail_v["forecasts"] is None

    reader = _login_client(app, "rob", "rob-password-123")

    # Board
    rb = reader.get("/api/predictions/board")
    assert rb.status_code == 200
    assert rb.headers.get("cache-control") == "private, no-store"
    board = rb.json()
    assert board["default_model"] == "pooled-gb"
    assert [h["id"] for h in board["horizons"]] == list(HORIZON_IDS)
    assert board["horizons"][-2]["experimental"] is True
    assert board["horizons"][-1]["experimental"] is True
    assert board["horizons"][0]["experimental"] is False
    by_id = {m["id"]: m for m in board["models"]}
    assert "pooled-gb" in by_id and by_id["pooled-gb"]["active"] is True
    assert by_id["pooled-gb"]["label"] == "Market-wide"
    assert "stock-gb" in by_id and by_id["stock-gb"]["active"] is True
    assert by_id["stock-gb"]["label"] == "Stock-specific"
    assert "sector-gb" in by_id and by_id["sector-gb"]["active"] is True
    assert by_id["sector-gb"]["label"] == "Sector peers"
    assert "per-stock-gb" in by_id and by_id["per-stock-gb"]["active"] is False
    s_1d = next(s for s in by_id["pooled-gb"]["scores"] if s["horizon"] == "1D")
    assert s_1d["live"]["counted"] == 1 and s_1d["live"]["right"] == 1
    assert s_1d["live"]["right_pct"] == 100.0 and s_1d["live"]["pending"] == 1
    assert s_1d["live"]["from"] == "2026-12-08" and s_1d["live"]["to"] == "2026-12-08"
    assert s_1d["backtest"]["counted"] == 1000 and s_1d["backtest"]["periods"] == 1000
    assert s_1d["backtest"]["mean_abs_error_pct"] == 1.2
    assert s_1d["backtest"]["days"] is None and s_1d["backtest"]["stocks"] is None  # not recorded, so not 0

    # Latest
    rl = reader.get("/api/predictions/latest")
    assert rl.status_code == 200
    latest = rl.json()
    assert latest["model"] == "pooled-gb" and latest["horizon"] == "1D"
    assert len(latest["guesses"]) == 1
    rel = latest["guesses"][0]
    assert rel["symbol"] == "RELIANCE"
    assert rel["direction"] == "UP" and rel["predicted_return_pct"] == 0.42
    assert rel["previous"] == {"as_of_date": "2026-12-08", "direction": "DOWN", "predicted_return_pct": -0.3}

    # Unknown model/horizon -> 422
    assert reader.get("/api/predictions/latest", params={"model": "nope"}).status_code == 422
    assert reader.get("/api/predictions/latest", params={"horizon": "99Y"}).status_code == 422
    assert reader.get("/api/predictions/stocks/RELIANCE", params={"model": "nope"}).status_code == 422
    assert reader.get("/api/predictions/stocks/RELIANCE", params={"horizon": "5D"}).status_code == 422

    # Stock history (RELIANCE has 2 guesses for 1D)
    rs = reader.get("/api/predictions/stocks/RELIANCE")
    assert rs.status_code == 200
    hist = rs.json()
    assert hist["symbol"] == "RELIANCE"
    assert hist["score"]["counted"] == 1 and hist["score"]["pending"] == 1
    assert [g["result"] for g in hist["guesses"]] == ["pending", "right"]
    assert hist["guesses"][0]["target_final"] is False
    assert hist["guesses"][1]["target_final"] is True
    assert hist["guesses"][1]["realized_return_pct"] == -0.2

    # One stock with no guesses (TCS)
    rt = reader.get("/api/predictions/stocks/TCS")
    assert rt.status_code == 200
    tcs = rt.json()
    assert tcs["guesses"] == [] and tcs["score"]["counted"] == 0 and tcs["score"]["right_pct"] is None

    # Untracked stock -> 404
    assert reader.get("/api/predictions/stocks/NOPE").status_code == 404

    # StockDetail.forecasts for default model
    detail_r = reader.get("/api/stocks/RELIANCE").json()
    assert [f["horizon"] for f in detail_r["forecasts"]] == ["1D", "2D", "1W"]
    assert detail_r["forecasts"][0]["direction"] == "UP"
    assert viewer.get("/api/stocks/TCS", headers=ui_h).json()["forecasts"] is None
    assert reader.get("/api/stocks/TCS").json()["forecasts"] == []


def test_predictions_api_empty_tables(tmp_path, fake_queue, fake_scheduler, fake_sql):
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    make_warehouse(wh_root)
    make_config_store(cfg_root)

    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql, wh_root, cfg_root, viewer_predictions=True)
    reader = _login_client(app)

    board = reader.get("/api/predictions/board").json()
    assert board["as_of"] is None
    assert any(m["id"] == "pooled-gb" for m in board["models"])
    assert reader.get("/api/predictions/latest").json()["guesses"] == []
    assert reader.get("/api/predictions/stocks/RELIANCE").json()["guesses"] == []
    assert reader.get("/api/stocks/RELIANCE").json()["forecasts"] == []


def test_model_overview_top_lists_include_non_beating_eligible_stocks(tmp_path):
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    make_warehouse(wh_root)
    make_config_store(cfg_root)
    common = dict(
        as_of_date="2026-12-09",
        current_close=2936.25,
        implied_close=2948.58,
        test_direction_accuracy=0.541,
        baseline_direction_accuracy=0.503,
        beats_baseline=False,
        baseline_return=0.0,
        test_mae_return=0.0112,
        baseline_mae_return=0.0125,
        model_version="3.0",
        horizon="1-session",
        train_end_date="2026-06-30",
    )
    rows = [
        {"ticker": "RELIANCE.NS", "predicted_return": 0.02, **common},
        {"ticker": "TCS.NS", "predicted_return": -0.03, **common},
    ]
    write_table(wh_root, "gold_predictions", rows, PREDICTIONS_SCHEMA)

    settings = Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="192.168.1.50",
        username="admin",
    )
    wh = Warehouse(wh_root)
    uni = load_universe(cfg_root, wh)
    ov = build_market_overview(wh, uni, settings)
    assert ov.model.rows_total == 2
    assert ov.model.rows_beating == 0
    assert [t.symbol for t in ov.model.top_up] == ["RELIANCE"]
    assert [t.symbol for t in ov.model.top_down] == ["TCS"]


@pytest.mark.parametrize("newest_first", [True, False])
def test_the_version_issued_last_wins_when_two_share_a_day(newest_first):
    common = {"as_of_date": "2026-12-24", "baseline_return": 0.0, "implied_close": 101.0, "beats_baseline": False,
              "horizon": "1-session"}
    rows = [
        {**common, "model_version": "3.0", "predicted_return": -0.01, "_predicted_at": "2026-12-28T06:02:55+00:00"},
        {**common, "model_version": "v2.0-return-gb", "predicted_return": 0.02, "_predicted_at": "2026-12-27T17:03:41+00:00"},
    ]
    frame = pd.DataFrame(rows if newest_first else rows[::-1])
    model = model_for(SimpleNamespace(predictions={"TCS.NS": frame}), "TCS.NS")
    assert model.model_version == "3.0" and model.predicted_return_pct == -1.0


def test_latest_backtest_map_ignores_older_versions_for_active_models():
    bt = pd.DataFrame([
        {
            "model_id": "pooled-gb", "model_version": "2.0", "run_id": "r-old", "horizon": "1D",
            "created_at": "2026-12-10T00:00:00+00:00", "right_pct": 99.0,
        },
        {
            "model_id": "stock-gb", "model_version": "1.0", "run_id": "r-cur", "horizon": "1D",
            "created_at": "2026-12-09T00:00:00+00:00", "right_pct": 50.0,
        },
    ])
    got = _latest_backtest_map(bt, active_versions={"pooled-gb": "3.0", "stock-gb": "1.0"})
    assert ("pooled-gb", "1D") not in got
    assert got[("stock-gb", "1D")]["model_version"] == "1.0"


def test_a_second_run_on_the_same_day_waits_as_one_guess():
    guesses = pd.DataFrame([
        {"guess_id": f"{run}-{ticker}", "model_id": "pooled-gb", "ticker": ticker, "as_of_date": "2026-12-24",
         "horizon": "1M", "direction": "UP", "predicted_return": 0.01}
        for run in ("first", "second") for ticker in ("TCS.NS", "INFY.NS")
    ])
    assert _live_score(_with_results(guesses, pd.DataFrame())).pending == 2


def test_prediction_random_differential(tmp_path, monkeypatch):
    rng = random.Random(111)
    uni = Universe([UniverseStock(t, t, t) for t in "ABC"], [])
    guesses = pd.DataFrame([
        dict(guess_id=f"{i:032x}", model_id=rng.choice(["pooled-gb", "other"]),
             horizon=rng.choice(["1D", "1W", "X"]), ticker=rng.choice("ABCDa"),
             issued_at=rng.choice([None, "10", "11"]), as_of_date=f"2026-12-0{rng.randrange(1, 5)}",
             direction=rng.choice(["UP", "down", None]), predicted_return=rng.choice([rng.uniform(-1, 1), None]),
             target_date_est=None if i % 2 else "2027-01-02") for i in range(800)])
    outcomes = pd.DataFrame([
        dict(guess_id=f"{rng.randrange(850):032x}", counted=rng.choice([True, False, None]),
             right=rng.choice([True, False, None]), always_up_right=rng.choice([True, None]),
             abs_error=rng.choice([None, rng.random()]), realized_return=rng.random(), target_date="2027-01-01")
        for _ in range(900)])
    # Test the non-hex path and a padded ID that matches for display only.
    guesses.loc[0, "guess_id"] = "legacy"
    outcomes.loc[0, "guess_id"] = " legacy "
    for key, frame in zip(pred.PREDICTION_TABLES, [guesses, outcomes]):
        write_deltalake(str(tmp_path / TABLES[key]), frame)
    wh = Warehouse(tmp_path)
    g = iso_dates(wh.table(pred.PREDICTION_TABLES[0]), ("as_of_date", "target_date_est"))
    g["ticker"] = g.ticker.astype(str).str.upper()
    o = wh.table(pred.PREDICTION_TABLES[1])
    eager = _with_results(g, o)
    by_id = {r["guess_id"].strip(): r for r in o.to_dict("records")}
    scores = {k: _live_score(group) for k, group in eager.groupby(["model_id", "horizon"])}
    ref = SimpleNamespace(tables=SimpleNamespace(versions=lambda keys: "reference"), guesses=eager, outcomes_by_guess=by_id, live_scores=scores, as_of=g.as_of_date.max(),
                          models=tuple(pred.known_models(["other"])), backtests=pd.DataFrame())
    batches = Warehouse.batches

    def split(self, *args, **kwargs):
        for frame in batches(self, *args, **kwargs):
            for start in range(0, len(frame), 113):
                yield frame.iloc[start:start + 113].reset_index(drop=True)

    monkeypatch.setattr(Warehouse, "batches", split)
    snap = pred.load_prediction_snapshot(wh)
    assert len(snap.guesses) <= 2 * g.groupby(["model_id", "ticker", "horizon"]).ngroups
    assert snap.live_scores == scores
    for series, group in eager.groupby(["model_id", "ticker", "horizon"]):
        model, ticker, horizon = series
        expected = group.assign(issue=group.issued_at.fillna("")).sort_values(
            ["as_of_date", "issue", "guess_id"], ascending=False).drop_duplicates("as_of_date").head(2)
        recent = snap.guesses
        got = recent[(recent.model_id == model) & (recent.ticker == ticker) & (recent.horizon == horizon)]
        assert got.guess_id.tolist() == expected.guess_id.tolist()
    reads = []
    original = Warehouse.rows

    def observe(self, key, columns, filters):
        if key == pred.PREDICTION_TABLES[0]:
            reads.append(filters)
        return original(self, key, columns, filters)

    def reference_history(snapshot, ticker, model, horizon):
        sub = eager[(eager.ticker == ticker) & (eager.model_id == model) & (eager.horizon == horizon)]
        return sub, by_id

    def responses():
        yield pred.get_board(wh)
        for ticker in "ABC":
            yield pred.forecasts_for(wh, ticker)
        for model in ["pooled-gb", "other"]:
            for horizon in HORIZON_IDS:
                yield pred.get_latest(wh, uni, model=model, horizon=horizon)
                for ticker in "ABC":
                    yield pred.get_stock_predictions(wh, uni, ticker, model=model, horizon=horizon)

    monkeypatch.setattr(Warehouse, "rows", observe)
    actual = list(responses())
    assert reads and all(any(col == "ticker" and len(values) <= 2 for col, op, values in f) for f in reads)
    monkeypatch.setattr(pred, "load_prediction_snapshot", lambda wh: ref)
    monkeypatch.setattr(pred, "_history", reference_history)
    assert actual == list(responses())
