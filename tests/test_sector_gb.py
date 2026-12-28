"""Tests for SectorGBForecaster (sector-gb v1.0)."""

import joblib
import numpy as np
import pandas as pd

from models.context import SHAREHOLDING_COLS, attach_sector_context
from models.features import attach_horizon_label, build_feature_panel
from models.sector_gb import SECTOR_FEATURE_COLS, SectorGBForecaster


def _make_sector_panel(n_sessions=320, seed=5):
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2023-01-02", periods=n_sessions).strftime("%Y-%m-%d").tolist()
    tickers = ["IT1.NS", "IT2.NS", "IT3.NS", "IT4.NS", "NEW1.NS"]
    rows = [{"ticker": "^NSEI", "date": d, "close": 20000.0, "adj_close": 20000.0} for d in dates]
    for t in tickers:
        px = 100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.015, n_sessions))
        for d, p in zip(dates, px):
            rows.append({"ticker": t, "date": d, "close": p, "adj_close": p})
    panel, _, cal_adj = build_feature_panel(pd.DataFrame(rows))
    profiles = pd.DataFrame([
        {"ticker": "IT1.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "IT2.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "IT3.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "IT4.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "NEW1.NS", "as_of_date": "2026-01-01", "macro": "Rare", "sector": "Rare", "basic_industry": "Other"},
    ])
    return attach_sector_context(panel, profiles), cal_adj


def test_sector_gb_uses_no_shareholding_features():
    assert not any(col in SHAREHOLDING_COLS for col in SECTOR_FEATURE_COLS)


def test_sector_gb_order_small_group_nan_determinism_and_reload(tmp_path):
    panel, cal_adj = _make_sector_panel()
    labels = attach_horizon_label(panel, cal_adj, 5)
    train_df = panel[labels.notna()].copy()
    train_df["label"] = labels.loc[train_df.index]
    # Trim the lone Other group below 250 rows so it produces NaN.
    other_keep = train_df[train_df["sector_group"] == "Other"].tail(100).index
    train_trimmed = train_df[(train_df["sector_group"] == "IT") | (train_df.index.isin(other_keep))]

    m1 = SectorGBForecaster(random_state=42)
    m2 = SectorGBForecaster(random_state=42)
    m1.fit(train_trimmed, 5)
    m2.fit(train_trimmed, 5)

    probe = panel.tail(25).sample(frac=1.0, random_state=9).reset_index(drop=True)
    p1 = m1.predict(probe)
    p2 = m2.predict(probe)
    np.testing.assert_array_equal(p1, p2)

    it_mask = (probe["sector_group"] == "IT").to_numpy()
    other_mask = (probe["sector_group"] == "Other").to_numpy()
    assert np.all(np.isfinite(p1[it_mask]))
    assert np.all(np.isnan(p1[other_mask]))

    art = tmp_path / "sector_gb.joblib"
    joblib.dump(m1, art)
    reloaded = joblib.load(art)
    np.testing.assert_array_equal(reloaded.predict(probe), p1)
