"""Tests for jobrunner.platform.company_financials."""

from types import SimpleNamespace

import pandas as pd
from deltalake import write_deltalake

from etl.nse_filings_store import results_frame, shareholding_frame
from jobrunner.platform import stock_rows
from jobrunner.platform.company_financials import (
    build_financial_performance,
    build_fundamentals,
    build_shareholding,
)
from jobrunner.platform.universe import Universe, UniverseStock
from jobrunner.platform.warehouse import Warehouse


def _uni(*symbols: str) -> Universe:
    return Universe(
        stocks=[UniverseStock(ticker=f"{s}.NS", symbol=s, name=s) for s in symbols],
        fund_codes=[],
    )


def test_fundamentals_swiggy_ratios_and_negative_pe():
    profile = pd.Series({
        "as_of_date": "2026-12-28",
        "sector": "Consumer Services",
        "basic_industry": "E-Retail/ E-Commerce",
        "issued_shares": 2_845_000_000.0,
        "face_value": 1.0,
        "market_cap": 1_000_000_000_000.0,
    })
    # Four consecutive quarters totaling -36,871,200,000 profit over latest equity 174,910,815,939 -> ROE -21.08%, EPS -12.96.
    rows = []
    for pe, inc, prof, eq in [
        ("2025-12-31", 50e9, -9.2e9, 180e9),
        ("2026-03-31", 60e9, -9.2e9, 178e9),
        ("2026-06-30", 70e9, -9.2512e9, 176e9),
        ("2026-09-30", 77.83e9, -9.22e9, 174.910815939e9),
    ]:
        rows.append({
            "period_end": pe,
            "period_type": "quarter",
            "consolidated": True,
            "total_income": inc,
            "profit": prof,
            "equity": eq,
            "owners_equity": None,
            "total_debt": None,
            "current_borrowings": None,
            "noncurrent_borrowings": None,
            "face_value": 1.0,
            "published_at": f"{pe}T10:00:00+00:00",
            "revision": "1",
            "filing_id": pe,
            "coverage": "complete",
        })
    fund = build_fundamentals(
        close=350.0,
        price_as_of="2026-12-28",
        yahoo_row=pd.Series({"pe_ratio": 99.0, "dividend_yield": 0.0, "debt_to_equity": 15.0, "source": "yfinance"}),
        profile_row=profile,
        results_df=pd.DataFrame(rows),
    )
    assert fund is not None
    assert fund.scope == "consolidated"
    assert fund.pe is None  # negative EPS -> P/E must be null, never Yahoo fallback
    assert round(fund.eps, 2) == -12.96
    assert round(fund.roe_pct, 2) == -21.08
    assert fund.debt_to_equity == 0.15  # Yahoo debtToEquity normalised /100
    assert fund.metric_sources["debt_to_equity"] == "Yahoo"


def test_fundamentals_gap_disables_ttm_and_uses_yahoo_fallback():
    rows = [
        {"period_end": "2025-06-30", "period_type": "quarter", "consolidated": True, "total_income": 10e9, "profit": 1e9, "coverage": "complete"},
        {"period_end": "2025-12-31", "period_type": "quarter", "consolidated": True, "total_income": 11e9, "profit": 1e9, "coverage": "complete"},
        {"period_end": "2026-03-31", "period_type": "quarter", "consolidated": True, "total_income": 12e9, "profit": 1e9, "coverage": "complete"},
        {"period_end": "2026-06-30", "period_type": "quarter", "consolidated": True, "total_income": 13e9, "profit": 1e9, "coverage": "complete"},
    ]
    fund = build_fundamentals(
        close=100.0,
        price_as_of="2026-12-28",
        yahoo_row=pd.Series({"eps": 5.0, "pe_ratio": 20.0, "debt_to_equity": 42.0, "source": "yfinance"}),
        profile_row=None,
        results_df=pd.DataFrame(rows),
    )
    assert fund is not None
    assert fund.ttm_end is None
    assert fund.eps == 5.0
    assert fund.pe == 20.0
    assert fund.debt_to_equity == 0.42


def test_shareholding_and_financial_performance_endpoints_on_empty_and_filled_warehouse(tmp_path):
    wh = Warehouse(tmp_path)
    uni = _uni("SWIGGY")

    # Missing tables return empty arrays (never fail).
    sh_empty = build_shareholding(wh, uni, "SWIGGY")
    assert sh_empty is not None and sh_empty.quarters == []
    fp_empty = build_financial_performance(wh, uni, "SWIGGY")
    assert fp_empty is not None and fp_empty.quarters == [] and fp_empty.scope is None
    assert build_shareholding(wh, uni, "UNKNOWN") is None

    write_deltalake(
        str(tmp_path / "silver" / "shareholding"),
        shareholding_frame([
            {"ticker": "SWIGGY.NS", "quarter_end": "2026-09-30", "filing_id": "a", "published_at": "2026-10-15T00:00:00+00:00",
             "revision": "1", "source": "NSE", "promoters_pct": 0.0, "dii_pct": 34.49, "fii_pct": 8.86,
             "public_pct": 56.65, "mutual_funds_pct": 20.0, "government_pct": 0.0, "coverage": "complete"},
        ]),
    )
    write_deltalake(
        str(tmp_path / "silver" / "financial_results"),
        results_frame([
            {"ticker": "SWIGGY.NS", "period_start": "2026-04-01", "period_end": "2026-06-30", "period_type": "quarter",
             "consolidated": True, "filing_id": "q1", "published_at": "2026-07-30T00:00:00+00:00", "revision": "1",
             "source": "NSE", "total_income": 7000e7, "profit": -1000e7, "coverage": "complete"},
            {"ticker": "SWIGGY.NS", "period_start": "2026-07-01", "period_end": "2026-09-30", "period_type": "quarter",
             "consolidated": True, "filing_id": "q2", "published_at": "2026-10-30T00:00:00+00:00", "revision": "1",
             "source": "NSE", "total_income": 7783e7, "profit": -922e7, "coverage": "complete"},
        ]),
    )
    wh2 = Warehouse(tmp_path)
    sh = build_shareholding(wh2, uni, "SWIGGY")
    assert len(sh.quarters) == 1
    assert sh.quarters[0].public_pct == 56.65

    fp = build_financial_performance(wh2, uni, "SWIGGY")
    assert fp.scope == "consolidated"
    assert len(fp.quarters) == 2
    assert fp.quarters[1].comparison_end == "2026-06-30"
    assert fp.quarters[1].profit_change == 78e7
    assert fp.quarters[1].profit_change_pct == 7.8


def test_ttm_rejects_overlapping_and_invalid_span_quarters():
    overlap = [
        dict(consolidated=True, period_type="quarter", coverage="complete", period_start=s, period_end=e, profit=50, total_income=200)
        for s, e in [
            ("2025-10-01", "2025-12-31"),
            ("2026-01-01", "2026-03-31"),
            ("2026-03-18", "2026-06-30"),
            ("2026-07-01", "2026-09-30"),
        ]
    ]
    res = build_fundamentals(
        close=100, price_as_of="2026-10-31", yahoo_row=None,
        profile_row=pd.Series({"issued_shares": 100}), results_df=pd.DataFrame(overlap),
    )
    assert res is not None and res.ttm_end is None and res.eps is None

    # Gap beyond 3-day tolerance (starts 5 days after prior end) also disables TTM.
    gapped = [
        dict(consolidated=True, period_type="quarter", coverage="complete", period_start=s, period_end=e, profit=50, total_income=200)
        for s, e in [
            ("2025-10-01", "2025-12-31"),
            ("2026-01-01", "2026-03-31"),
            ("2026-04-06", "2026-06-30"),
            ("2026-07-01", "2026-09-30"),
        ]
    ]
    res_gap = build_fundamentals(
        close=100, price_as_of="2026-10-31", yahoo_row=None,
        profile_row=pd.Series({"issued_shares": 100}), results_df=pd.DataFrame(gapped),
    )
    assert res_gap is not None and res_gap.ttm_end is None and res_gap.eps is None

    # Valid span with 2-day tolerance (within 3-day tolerance) still produces TTM.
    tolerant = [
        dict(consolidated=True, period_type="quarter", coverage="complete", period_start=s, period_end=e, profit=50, total_income=200)
        for s, e in [
            ("2025-10-01", "2025-12-31"),
            ("2026-01-01", "2026-03-31"),
            ("2026-04-03", "2026-06-30"),
            ("2026-07-01", "2026-09-30"),
        ]
    ]
    res_ok = build_fundamentals(
        close=100, price_as_of="2026-10-31", yahoo_row=None,
        profile_row=pd.Series({"issued_shares": 100}), results_df=pd.DataFrame(tolerant),
    )
    assert res_ok is not None and res_ok.ttm_end == "2026-09-30" and res_ok.eps == 2.0


def test_negative_or_zero_eps_without_close_suppresses_yahoo_pe():
    for eps in (-5.0, 0.0):
        f = build_fundamentals(
            close=None,
            price_as_of=None,
            yahoo_row=pd.Series({"eps": eps, "pe_ratio": 20.0}),
            profile_row=None,
            results_df=None,
        )
        assert f is not None and f.pe is None


def test_bank_debt_to_equity_stays_null_without_summing_borrowings_or_yahoo():
    # Parser left total_debt=None intentionally; API must not sum borrowings.
    res_df = pd.DataFrame([{
        "consolidated": True,
        "period_type": "quarter",
        "period_end": "2026-09-30",
        "coverage": "complete",
        "equity": 100.0,
        "current_borrowings": 20.0,
        "noncurrent_borrowings": 30.0,
        "total_debt": None,
    }])
    f_no_sum = build_fundamentals(
        close=100.0, price_as_of="2026-11-01", yahoo_row=None, profile_row=None, results_df=res_df
    )
    assert f_no_sum is not None and f_no_sum.debt_to_equity is None

    # Bank profile suppresses Yahoo debt_to_equity too.
    for ind in ("Private Sector Bank", "Public Sector Bank", "Other Bank"):
        f_bank = build_fundamentals(
            close=100.0,
            price_as_of="2026-11-01",
            yahoo_row=pd.Series({"debt_to_equity": 120.0}),
            profile_row=pd.Series({"sector": "Financial Services", "basic_industry": ind}),
            results_df=res_df,
        )
        assert f_bank is not None and f_bank.debt_to_equity is None

    # NBFC is not suppressed as a bank.
    f_nbfc = build_fundamentals(
        close=100.0,
        price_as_of="2026-11-01",
        yahoo_row=pd.Series({"debt_to_equity": 120.0}),
        profile_row=pd.Series({"sector": "Financial Services", "basic_industry": "Non Banking Financial Company (NBFC)"}),
        results_df=None,
    )
    assert f_nbfc is not None and f_nbfc.debt_to_equity == 1.2


def test_sector_pe_is_the_middle_of_profitable_tracked_companies(tmp_path, monkeypatch):
    figures = {"A.NS": ("IT", 10.0), "B.NS": ("IT", 30.0), "C.NS": ("IT", 14.0), "D.NS": ("IT", None),
               "E.NS": ("Banks", 12.0), "F.NS": ("Banks", 16.0), "G.NS": (None, 99.0)}
    monkeypatch.setattr(stock_rows, "_latest", lambda t, ticker, s: None)
    monkeypatch.setattr(
        stock_rows, "_fundamentals",
        lambda t, ticker, latest, profiles, results, market: SimpleNamespace(sector=figures[ticker][0], pe=figures[ticker][1]),
    )
    uni = SimpleNamespace(stocks=[SimpleNamespace(ticker=ticker) for ticker in figures])
    # The loss-making company is left out, and two banks are too few to describe their sector.
    assert dict(stock_rows.sector_pes(Warehouse(tmp_path), SimpleNamespace(versions=()), uni, None)) == {"IT": 14.0}
