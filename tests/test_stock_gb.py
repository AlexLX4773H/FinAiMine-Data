"""Tests for StockGBForecaster (stock-gb v1.0)."""

import joblib
import numpy as np
import pandas as pd
import pytest

from models.base import size_weight
from models.context import SHAREHOLDING_COLS
from models.features import FEATURE_COLS, attach_horizon_label, build_feature_panel
from models.stock_gb import StockGBForecaster


def _make_panel(n_sessions=320, seed=1):
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2023-01-02", periods=n_sessions).strftime("%Y-%m-%d").tolist()
    rows = [{"ticker": "^NSEI", "date": d, "close": 20000.0, "adj_close": 20000.0} for d in dates]
    for t in ("AAA.NS", "BBB.NS"):
        px = 100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.015, n_sessions))
        for d, p in zip(dates, px):
            rows.append({"ticker": t, "date": d, "close": p, "adj_close": p})
    panel, _, cal_adj = build_feature_panel(pd.DataFrame(rows))
    return panel, cal_adj


def test_stock_gb_uses_shareholding_only_at_63_sessions_and_above():
    assert StockGBForecaster.features_for_horizon(1) == FEATURE_COLS
    assert StockGBForecaster.features_for_horizon(21) == FEATURE_COLS
    assert StockGBForecaster.features_for_horizon(63) == FEATURE_COLS + SHAREHOLDING_COLS
    assert StockGBForecaster.features_for_horizon(252) == FEATURE_COLS + SHAREHOLDING_COLS


def test_stock_gb_order_sparse_history_determinism_and_reload(tmp_path):
    panel, cal_adj = _make_panel(n_sessions=320, seed=7)
    labels = attach_horizon_label(panel, cal_adj, 1)
    train_df = panel[labels.notna()].copy()
    train_df["label"] = labels.loc[train_df.index]
    # Keep only 100 rows for BBB.NS (below 250 minimum -> NaN predictions).
    bbb_keep = train_df[train_df["ticker"] == "BBB.NS"].tail(100).index
    train_trimmed = train_df[(train_df["ticker"] == "AAA.NS") | (train_df.index.isin(bbb_keep))]

    m1 = StockGBForecaster(random_state=42)
    m2 = StockGBForecaster(random_state=42)
    m1.fit(train_trimmed, 1)
    m2.fit(train_trimmed, 1)

    probe = panel.tail(20).sample(frac=1.0, random_state=3).reset_index(drop=True)
    p1 = m1.predict(probe)
    p2 = m2.predict(probe)
    np.testing.assert_array_equal(p1, p2)

    aaa_mask = (probe["ticker"] == "AAA.NS").to_numpy()
    bbb_mask = (probe["ticker"] == "BBB.NS").to_numpy()
    assert np.all(np.isfinite(p1[aaa_mask]))
    assert np.all(np.isnan(p1[bbb_mask]))

    art = tmp_path / "stock_gb.joblib"
    joblib.dump(m1, art)
    reloaded = joblib.load(art)
    np.testing.assert_array_equal(reloaded.predict(probe), p1)


def test_stock_gb_tolerates_missing_shareholding_columns_at_3m():
    panel, cal_adj = _make_panel(n_sessions=340, seed=11)
    labels = attach_horizon_label(panel, cal_adj, 63)
    train_df = panel[labels.notna()].copy()
    train_df["label"] = labels.loc[train_df.index]
    for col in SHAREHOLDING_COLS:
        train_df[col] = np.nan

    model = StockGBForecaster()
    model.fit(train_df, 63)
    preds = model.predict(train_df.tail(10))
    assert np.all(np.isfinite(preds))


def test_long_guesses_keep_their_direction_but_less_of_their_size(monkeypatch):
    dates = pd.Series(pd.bdate_range("2017-01-02", periods=2520))
    assert size_weight(dates, 1) > 0.98
    assert size_weight(dates, 252) == pytest.approx(0.25)
    assert size_weight(pd.concat([dates, dates]), 252) == pytest.approx(0.25)  # more stocks, same days

    panel, cal_adj = _make_panel(n_sessions=400, seed=5)
    labels = attach_horizon_label(panel, cal_adj, 63)
    train_df = panel[labels.notna()].copy()
    train_df["label"] = labels.loc[train_df.index]
    model = StockGBForecaster()
    model.fit(train_df, 63)
    scaled = model.predict(train_df)
    monkeypatch.setattr("models.stock_gb.size_weight", lambda *_: 1.0)
    model.fit(train_df, 63)
    full = model.predict(train_df)
    np.testing.assert_array_equal(np.sign(scaled), np.sign(full))
    assert np.abs(scaled).max() < 0.25 * np.abs(full).max()
