"""Tests for prediction ledger QA checks in etl/qa.py."""

import pandas as pd
import pytest

from config import spark_config
from config.spark_config import write_delta_table
from etl import qa
from models.horizons import HORIZON_IDS
from models.registry import active_models


@pytest.fixture
def qa_warehouse(tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    paths = {k: str(tmp_path / k) for k in qa.TABLE_PATHS}
    monkeypatch.setattr(qa, "TABLE_PATHS", paths)
    write_delta_table(pd.DataFrame([{
        "ticker": "AAA.NS", "date": "2026-12-04", "close": 100.0, "adj_close": 100.0, "high": 101.0, "low": 99.0,
    }]), paths["gold_stock_features"])
    return paths


def _fresh_guesses(date_s="2026-12-04", skip_models=()):
    rows = []
    for m in active_models():
        if m.id in skip_models:
            continue
        for h in HORIZON_IDS:
            rows.append({
                "guess_id": f"{m.id}-{h}",
                "model_id": m.id,
                "model_version": m.version,
                "run_id": "r1",
                "ticker": "AAA.NS",
                "as_of_date": date_s,
                "horizon": h,
                "horizon_sessions": 1,
                "issued_at": "2026-12-04T14:00:00+00:00",
                "origin_close": 100.0,
                "predicted_return": 0.002,
                "implied_close": 100.2,
                "direction": "UP",
                "train_end_date": "2026-11-01",
                "target_date_est": "2026-12-05",
            })
    return pd.DataFrame(rows)


def test_qa_flags_empty_ledger_when_predictions_expected(qa_warehouse):
    issues = qa.run_qa(expect_predictions=True)
    assert any("empty" in i and "gold_prediction_guesses" in i for i in issues)


def test_qa_skips_missing_sector_gb_without_profiles(qa_warehouse):
    write_delta_table(_fresh_guesses(skip_models=("sector-gb",)), qa_warehouse["gold_prediction_guesses"])
    issues = [i for i in qa.run_qa(expect_predictions=True) if i.startswith("gold_prediction")]
    assert issues == []


def test_qa_accepts_a_fall_so_small_that_it_is_stored_as_zero(qa_warehouse):
    g = _fresh_guesses()
    g.loc[0, ["predicted_return", "direction"]] = [-0.0, "DOWN"]
    write_delta_table(g, qa_warehouse["gold_prediction_guesses"])
    assert not any("direction disagrees" in i for i in qa.run_qa(expect_predictions=True))


def test_qa_flags_duplicates_bad_direction_stale_version_and_multi_counted_slots(qa_warehouse):
    g = _fresh_guesses()
    # Duplicate guess_id + direction mismatch + stale version on pooled-gb/1D
    bad = g.iloc[[0]].copy()
    bad["direction"] = "DOWN"
    bad["model_version"] = "0.1"
    g.loc[0, "model_version"] = "0.1"
    write_delta_table(pd.concat([g, bad], ignore_index=True), qa_warehouse["gold_prediction_guesses"])

    outcomes = pd.DataFrame([
        {
            "guess_id": "g1", "model_id": "pooled-gb", "ticker": "AAA.NS",
            "as_of_date": "2026-12-04", "horizon": "1D", "counted": True,
        },
        {
            "guess_id": "g2", "model_id": "pooled-gb", "ticker": "AAA.NS",
            "as_of_date": "2026-12-04", "horizon": "1D", "counted": True,
        },
    ])
    write_delta_table(outcomes, qa_warehouse["gold_prediction_outcomes"])

    issues = qa.run_qa(expect_predictions=True)
    assert any("duplicate guess_id" in i for i in issues)
    assert any("direction disagrees" in i for i in issues)
    assert any("latest version" in i for i in issues)
    assert any("duplicate counted outcome" in i for i in issues)
