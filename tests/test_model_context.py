"""Tests for point-in-time shareholding and sector peer context helpers."""

import numpy as np
import pandas as pd
import pytest

from models.context import (
    FUNDS_GROUP,
    OTHER_GROUP,
    SHAREHOLDING_COLS,
    ModelContext,
    attach_sector_context,
    attach_shareholding_features,
    build_shareholding_features,
    enrich_model_panel,
    profile_lookup_from_mapping,
)
from models.features import build_feature_panel


def test_shareholding_features_first_published_and_no_backfill_regression():
    raw = pd.DataFrame([
        # Quarter 2025-06-30 first published 2025-07-15, revised 2025-07-25 -> keep 2025-07-15.
        {
            "ticker": "AAA.NS", "quarter_end": "2025-06-30", "published_at": "2025-07-15T10:00:00+00:00",
            "filing_id": "f1", "promoters_pct": 50.0, "dii_pct": 20.0, "fii_pct": 10.0,
        },
        {
            "ticker": "AAA.NS", "quarter_end": "2025-06-30", "published_at": "2025-07-25T10:00:00+00:00",
            "filing_id": "f1-rev", "promoters_pct": 55.0, "dii_pct": 18.0, "fii_pct": 9.0,
        },
        # Non-quarter-end one-off filing -> ignored.
        {
            "ticker": "AAA.NS", "quarter_end": "2025-08-13", "published_at": "2025-08-14",
            "filing_id": "f-odd", "promoters_pct": 99.0, "dii_pct": 0.0, "fii_pct": 0.0,
        },
        # Quarter 2025-09-30 published 2025-10-15 -> 1Q delta computed against first version of Q2.
        {
            "ticker": "AAA.NS", "quarter_end": "2025-09-30", "published_at": "2025-10-15",
            "filing_id": "f2", "promoters_pct": 51.0, "dii_pct": 21.0, "fii_pct": 12.0,
        },
        # Late filing of older quarter 2025-03-31 published on 2025-10-20 -> must NOT replace Q3.
        {
            "ticker": "AAA.NS", "quarter_end": "2025-03-31", "published_at": "2025-10-20",
            "filing_id": "f0-late", "promoters_pct": 40.0, "dii_pct": 10.0, "fii_pct": 10.0,
        },
    ])

    feat = build_shareholding_features(raw)
    assert list(feat["avail"]) == ["2025-07-15", "2025-10-15"]
    assert feat.loc[0, "sh_prom"] == pytest.approx(50.0)
    assert pd.isna(feat.loc[0, "sh_prom_d1"])
    assert feat.loc[1, "sh_prom"] == pytest.approx(51.0)
    assert feat.loc[1, "sh_prom_d1"] == pytest.approx(1.0)
    assert feat.loc[1, "sh_dii_d1"] == pytest.approx(1.0)
    assert feat.loc[1, "sh_fii_d1"] == pytest.approx(2.0)
    assert pd.isna(feat.loc[1, "sh_prom_d4"])


def test_shareholding_join_is_strictly_before_session_date_and_preserves_order():
    panel = pd.DataFrame([
        {"ticker": "AAA.NS", "date": "2025-07-16"},
        {"ticker": "AAA.NS", "date": "2025-07-14"},
        {"ticker": "AAA.NS", "date": "2025-07-15"},  # exact match -> NOT eligible yet
        {"ticker": "BBB.NS", "date": "2025-07-16"},
    ])
    sh = pd.DataFrame([{
        "ticker": "AAA.NS", "quarter_end": "2025-06-30", "published_at": "2025-07-15",
        "promoters_pct": 42.5, "dii_pct": 20.0, "fii_pct": 15.0,
    }])

    joined = attach_shareholding_features(panel, sh)
    assert list(joined["ticker"]) == ["AAA.NS", "AAA.NS", "AAA.NS", "BBB.NS"]
    assert list(joined["date"]) == ["2025-07-16", "2025-07-14", "2025-07-15", "2025-07-16"]
    assert joined.loc[0, "sh_prom"] == pytest.approx(42.5)
    assert pd.isna(joined.loc[1, "sh_prom"])
    assert pd.isna(joined.loc[2, "sh_prom"])
    assert pd.isna(joined.loc[3, "sh_prom"])


def test_ist_evening_publication_becomes_eligible_next_session():
    # 2025-07-15T18:30:00Z is 2025-07-16T00:00:00+05:30 (IST), so NOT eligible on 2025-07-16.
    sh = pd.DataFrame([{
        "ticker": "AAA.NS", "quarter_end": "2025-06-30", "published_at": "2025-07-15T18:30:00+00:00",
        "promoters_pct": 60.0, "dii_pct": 10.0, "fii_pct": 10.0,
    }])
    panel = pd.DataFrame([
        {"ticker": "AAA.NS", "date": "2025-07-16"},
        {"ticker": "AAA.NS", "date": "2025-07-17"},
    ])
    joined = attach_shareholding_features(panel, sh)
    assert pd.isna(joined.loc[0, "sh_prom"])
    assert joined.loc[1, "sh_prom"] == pytest.approx(60.0)


def test_sector_loo_means_and_group_assignment():
    # 4 stocks in IT/IT (sector >= 4 -> sector_group "IT"), 1 ETF + 1 unknown -> "Funds" (<3 -> "Other"),
    # 3 stocks in Finance (different sectors -> macro >= 3 -> "Finance").
    tickers = ["IT1.NS", "IT2.NS", "IT3.NS", "IT4.NS", "F1.NS", "F2.NS", "F3.NS", "ETF1.NS"]
    dates = pd.bdate_range("2025-01-01", periods=30).strftime("%Y-%m-%d").tolist()
    rows = [{"ticker": "^NSEI", "date": d, "close": 20000.0, "adj_close": 20000.0} for d in dates]
    for i, t in enumerate(tickers):
        for j, d in enumerate(dates):
            px = 100.0 * (1.0 + 0.01 * (i + 1)) ** j
            rows.append({"ticker": t, "date": d, "close": px, "adj_close": px})

    panel, _, _ = build_feature_panel(pd.DataFrame(rows))
    profiles = pd.DataFrame([
        {"ticker": "IT1.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "IT2.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "IT3.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "IT4.NS", "as_of_date": "2026-01-01", "macro": "Tech", "sector": "IT", "basic_industry": "Software"},
        {"ticker": "F1.NS", "as_of_date": "2026-01-01", "macro": "Finance", "sector": "Banks", "basic_industry": "Bank"},
        {"ticker": "F2.NS", "as_of_date": "2026-01-01", "macro": "Finance", "sector": "NBFC", "basic_industry": "NBFC"},
        {"ticker": "F3.NS", "as_of_date": "2026-01-01", "macro": "Finance", "sector": "Ins", "basic_industry": "Life"},
        {"ticker": "ETF1.NS", "as_of_date": "2026-01-01", "macro": "Finance", "sector": "CM", "basic_industry": "Mutual Fund Scheme"},
    ])
    enriched = attach_sector_context(panel, profiles)
    last_day = enriched[enriched["date"] == dates[-1]].set_index("ticker")

    assert last_day.loc["IT1.NS", "sector_group"] == "IT"
    assert last_day.loc["F1.NS", "sector_group"] == "Finance"
    # Single ETF in Funds (<3 tickers) collapses to Other; macro/sector remain Funds.
    assert last_day.loc["ETF1.NS", "sector_macro"] == FUNDS_GROUP
    assert last_day.loc["ETF1.NS", "sector_group"] == OTHER_GROUP

    # Leave-one-out: IT1's sec_1 equals mean of IT2, IT3, IT4 (excluding IT1 itself).
    expected_it1 = np.mean([last_day.loc[t, "ret_1"] for t in ("IT2.NS", "IT3.NS", "IT4.NS")])
    assert last_day.loc["IT1.NS", "sec_1"] == pytest.approx(expected_it1)
    # F1 has no sector peers, falls back to macro peers F2 and F3 (2 valid peers).
    expected_f1 = np.mean([last_day.loc["F2.NS", "ret_1"], last_day.loc["F3.NS", "ret_1"]])
    assert last_day.loc["F1.NS", "sec_1"] == pytest.approx(expected_f1)
    # ETF1 has 0 peers (<2) -> NaN.
    assert pd.isna(last_day.loc["ETF1.NS", "sec_1"])


def test_profile_lookup_from_mapping_and_empty_context():
    lookup = profile_lookup_from_mapping({
        "GOLDBEES": ["Financial Services", "Financial Services", "Capital Markets", "Mutual Fund Scheme"],
        "UNKNOWN": [None, None, None, None],
        "TCS": ["Information Technology", "Information Technology", "IT - Software", "Software"],
    })
    assert lookup["GOLDBEES"] == (FUNDS_GROUP, FUNDS_GROUP)
    assert lookup["UNKNOWN"] == (FUNDS_GROUP, FUNDS_GROUP)
    assert lookup["TCS"] == ("Information Technology", "Information Technology")

    panel = pd.DataFrame([{"ticker": "TCS.NS", "date": "2026-01-01", "ret_1": 0.01}])
    empty_enriched = enrich_model_panel(panel, ModelContext(profiles=pd.DataFrame(), shareholding=pd.DataFrame()))
    for col in SHAREHOLDING_COLS:
        assert col in empty_enriched.columns and empty_enriched[col].isna().all()
    assert empty_enriched["sector_group"].isna().all()


def test_first_filing_picked_by_full_timestamp_on_same_ist_day():
    panel = pd.DataFrame({"ticker": ["A.NS"], "date": ["2026-05-04"]})
    early = {
        "ticker": "A.NS",
        "quarter_end": "2026-03-31",
        "published_at": "2026-04-30T03:00:00+00:00",  # 08:30 IST
        "revision": "1",
        "filing_id": "z",
        "promoters_pct": 55.0,
        "dii_pct": 10.0,
        "fii_pct": 10.0,
    }
    late = {
        **early,
        "published_at": "2026-04-30T08:00:00+00:00",  # 13:30 IST (same IST day)
        "filing_id": "a",
        "promoters_pct": 35.0,
    }
    baseline = attach_shareholding_features(panel, pd.DataFrame([early]))
    corrected = attach_shareholding_features(panel, pd.DataFrame([late, early]))
    assert corrected["sh_prom"].tolist() == baseline["sh_prom"].tolist()

    # Exact timestamp ties break by revision, then filing_id.
    rev1 = {**early, "revision": "1", "filing_id": "z", "promoters_pct": 51.0}
    rev2 = {**early, "revision": "2", "filing_id": "a", "promoters_pct": 49.0}
    assert build_shareholding_features(pd.DataFrame([rev2, rev1]))["sh_prom"].tolist() == [51.0]
