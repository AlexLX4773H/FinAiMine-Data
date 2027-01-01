"""Tests for etl.build_stock_scores (pure Piotroski and Magic Formula calculations + job)."""

import logging
from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import pytest

from config import spark_config, store
from config.markets import IN, US
from etl import build_stock_scores as mod


def _stmt_row(ticker: str, period_end: str, **fields) -> dict:
    base = {
        "ticker": ticker,
        "period_end": period_end,
        "currency": "INR",
        "net_income": 100.0,
        "total_revenue": 1000.0,
        "gross_profit": 400.0,
        "ebit": 180.0,
        "total_assets": 2000.0,
        "long_term_debt": 200.0,
        "total_debt": 250.0,
        "current_assets": 600.0,
        "current_liabilities": 300.0,
        "current_debt": 50.0,
        "cash_and_st_investments": 100.0,
        "net_ppe": 500.0,
        "minority_interest": 0.0,
        "shares": 100.0,
        "operating_cash_flow": 150.0,
    }
    base.update(fields)
    return base


def _fx_series(start: str, end: str, rate: float = 85.0) -> pd.DataFrame:
    days = pd.bdate_range(start, end)
    return pd.DataFrame({
        "rate_date": [d.strftime("%Y-%m-%d") for d in days],
        "base": "USD",
        "quote": "INR",
        "rate": float(rate),
    })


def test_piotroski_hand_worked_example_score_7():
    # Year t-1 (2025-03-31):
    #   ROA = 100/2000 = 0.05
    #   LT debt/assets = 200/2000 = 0.10
    #   Current ratio = 600/300 = 2.00
    #   Shares = 100
    #   Gross margin = 400/1000 = 0.40
    #   Asset turnover = 1000/2000 = 0.50
    # Year t (2026-03-31, 365 days later):
    #   1. profit: NI=120 > 0 -> True
    #   2. cash_flow: OCF=150 > 0 -> True
    #   3. roa_up: 120/2500 = 0.048 < 0.05 -> False
    #   4. cash_over_profit: 150 > 120 -> True
    #   5. debt_down: 200/2500 = 0.08 < 0.10 -> True
    #   6. liquidity_up: 700/300 = 2.333 > 2.00 -> True
    #   7. no_new_shares: 105 <= 100 -> False
    #   8. margin_up: 462/1100 = 0.42 > 0.40 -> True
    #   9. turnover_up: 1100/2500 = 0.44 < 0.50? Wait make rev=1300 -> 1300/2500 = 0.52 > 0.50 -> True!
    #      Keep gross margin 546/1300 = 0.42 > 0.40 -> True!
    # Total passes = 7 (roa_up False, no_new_shares False).
    stmts = pd.DataFrame([
        _stmt_row("ABC.NS", "2025-03-31"),
        _stmt_row(
            "ABC.NS", "2026-03-31",
            net_income=120.0,
            operating_cash_flow=150.0,
            total_assets=2500.0,
            long_term_debt=200.0,
            current_assets=700.0,
            current_liabilities=300.0,
            shares=105.0,
            total_revenue=1300.0,
            gross_profit=546.0,
        ),
    ])
    results = pd.DataFrame([
        {"ticker": "ABC.NS", "period_type": "year", "period_end": "2026-03-31", "published_at": "2026-05-20T12:00:00+05:30", "coverage": "complete"},
        {"ticker": "ABC.NS", "period_type": "year", "period_end": "2026-03-31", "published_at": "2026-06-10T12:00:00+05:30", "coverage": "complete"},
        # Quarterly filing with same period_end must be ignored.
        {"ticker": "ABC.NS", "period_type": "quarter", "period_end": "2026-03-31", "published_at": "2026-05-01T12:00:00+05:30", "coverage": "complete"},
    ])
    before = stmts.copy()
    out = mod.compute_piotroski_scores(stmts, results, market=IN, computed_at="2027-01-01T00:00:00+00:00", run_id="r1")
    pd.testing.assert_frame_equal(stmts, before)  # pure: input untouched

    y25 = out[out["period_end"] == "2025-03-31"].iloc[0]
    assert y25["known_from"] == "2025-05-30"  # 2025-03-31 + 60 days
    assert bool(y25["known_from_estimated"]) is True
    assert bool(y25["profit"]) is True
    assert bool(y25["cash_flow"]) is True
    assert bool(y25["cash_over_profit"]) is True
    assert pd.isna(y25["roa_up"]) and pd.isna(y25["score"])

    y26 = out[out["period_end"] == "2026-03-31"].iloc[0]
    assert y26["known_from"] == "2026-05-20"
    assert bool(y26["known_from_estimated"]) is False
    assert int(y26["score"]) == 7
    assert {c: bool(y26[c]) for c in mod.PIOTROSKI_CHECKS} == {
        "profit": True,
        "cash_flow": True,
        "roa_up": False,
        "cash_over_profit": True,
        "debt_down": True,
        "liquidity_up": True,
        "no_new_shares": False,
        "margin_up": True,
        "turnover_up": True,
    }


def test_piotroski_edge_cases_spacing_zero_debt_bank_and_us_estimate():
    stmts = pd.DataFrame([
        # Zero debt in both years -> debt_down passes. Same shares -> no_new_shares passes.
        _stmt_row("ZERO.NS", "2025-03-31", long_term_debt=0.0, shares=50.0),
        _stmt_row("ZERO.NS", "2026-03-31", long_term_debt=0.0, shares=50.0, net_income=100.0),
        # Gap = 349 days -> comparing checks null.
        _stmt_row("SHORT.NS", "2025-04-16"),
        _stmt_row("SHORT.NS", "2026-03-31"),
        # Gap = 350 days -> comparing checks computed.
        _stmt_row("MIN350.NS", "2025-04-15"),
        _stmt_row("MIN350.NS", "2026-03-31"),
        # Gap = 380 days -> comparing checks computed.
        _stmt_row("MAX380.NS", "2025-03-16"),
        _stmt_row("MAX380.NS", "2026-03-31"),
        # Gap = 381 days -> comparing checks null.
        _stmt_row("LONG.NS", "2025-03-15"),
        _stmt_row("LONG.NS", "2026-03-31"),
        # Bank: missing gross_profit, current_assets, current_liabilities -> score is null.
        _stmt_row("BANK.NS", "2025-03-31", gross_profit=np.nan, current_assets=np.nan, current_liabilities=np.nan),
        _stmt_row("BANK.NS", "2026-03-31", gross_profit=np.nan, current_assets=np.nan, current_liabilities=np.nan),
    ])
    out = mod.compute_piotroski_scores(stmts, pd.DataFrame(), market=IN, computed_at="2027-01-01T00:00:00+00:00", run_id="r1")
    row = lambda t: out[(out["ticker"] == t) & (out["period_end"] == "2026-03-31")].iloc[0]

    assert bool(row("ZERO.NS")["debt_down"]) is True
    assert bool(row("ZERO.NS")["no_new_shares"]) is True
    assert bool(row("ZERO.NS")["roa_up"]) is False  # unchanged is not "rose"
    assert bool(row("ZERO.NS")["liquidity_up"]) is False
    assert bool(row("ZERO.NS")["margin_up"]) is False
    assert bool(row("ZERO.NS")["turnover_up"]) is False
    assert int(row("ZERO.NS")["score"]) == 5

    assert pd.isna(row("SHORT.NS")["roa_up"]) and pd.isna(row("SHORT.NS")["score"])
    assert pd.notna(row("MIN350.NS")["roa_up"]) and pd.notna(row("MIN350.NS")["score"])
    assert pd.notna(row("MAX380.NS")["roa_up"]) and pd.notna(row("MAX380.NS")["score"])
    assert pd.isna(row("LONG.NS")["roa_up"]) and pd.isna(row("LONG.NS")["score"])

    bank = row("BANK.NS")
    assert bool(bank["profit"]) is True
    assert pd.isna(bank["margin_up"]) and pd.isna(bank["liquidity_up"]) and pd.isna(bank["score"])

    # US estimated known_from = period_end + 90 days.
    us_out = mod.compute_piotroski_scores(
        pd.DataFrame([_stmt_row("AAPL", "2026-09-30", currency="USD")]),
        pd.DataFrame(), market=US, computed_at="2027-01-01T00:00:00+00:00", run_id="r1",
    )
    assert us_out.iloc[0]["known_from"] == "2026-12-29"
    assert bool(us_out.iloc[0]["known_from_estimated"]) is True


def test_magic_formula_hand_worked_and_ties():
    # 10 tracked non-excluded stocks with simple numbers on one ranking day 2026-12-31.
    # For each stock: shares=10, close=10, total_debt=0, minority_interest=NaN (treated as 0),
    # cash=0, current_assets=0, current_liabilities=0, current_debt=0, net_ppe=100.
    # So EV = 100 and Capital = 100, hence ROC = EY = ebit / 100!
    # Plus two tied stocks to verify tie-break: higher EY first, then ticker ASC.
    rows = []
    profiles = []
    prices = []
    tickers = [f"S{i:02d}.NS" for i in range(1, 13)]
    # Make S02 and S03 tie on combined rank with DIFFERENT EY:
    #   S01: ebit=100, net_ppe=100 -> EY=1.00, ROC=1.00
    #   S02: ebit=60, ev=100 (close=10), capital=300 (net_ppe=300) -> EY=0.60, ROC=0.20
    #   S03: ebit=60, ev=300 (close=30), capital=100 (net_ppe=100) -> EY=0.20, ROC=0.60
    custom = {
        "S01.NS": (100.0, 100.0, 10.0),
        "S02.NS": (60.0, 300.0, 10.0),  # EY=0.60 (high), ROC=0.20 (low)
        "S03.NS": (60.0, 100.0, 30.0),  # EY=0.20 (low), ROC=0.60 (high)
        "S04.NS": (50.0, 100.0, 10.0),
        "S05.NS": (40.0, 100.0, 10.0),
        "S06.NS": (30.0, 100.0, 10.0),
        "S07.NS": (25.0, 100.0, 10.0),
        "S08.NS": (20.0, 100.0, 10.0),
        "S09.NS": (15.0, 100.0, 10.0),
        "S10.NS": (10.0, 100.0, 10.0),
        "S11.NS": (35.0, 100.0, 10.0),  # tied with S12 on both EY and ROC -> S11 before S12 by ticker
        "S12.NS": (35.0, 100.0, 10.0),
    }
    for t in tickers:
        ebit, ppe, close = custom[t]
        rows.append(_stmt_row(
            t, "2026-03-31",
            ebit=ebit, net_ppe=ppe, current_assets=0.0, current_liabilities=0.0,
            current_debt=0.0, cash_and_st_investments=0.0, total_debt=0.0,
            minority_interest=np.nan, shares=10.0,
        ))
        profiles.append({"ticker": t, "sector": "Technology", "market_cap": 10.0 * close})
        prices.append({"ticker": t, "date": "2026-12-31", "close": close})
    prices.append({"ticker": "^NSEI", "date": "2026-12-31", "close": 20000.0})

    stmts = pd.DataFrame(rows)
    pio = mod.compute_piotroski_scores(stmts, pd.DataFrame(), market=IN, computed_at="2027-01-01T00:00:00+00:00", run_id="r1")
    out = mod.compute_magic_formula_ranks(
        stmts,
        pio[["ticker", "period_end", "known_from"]],
        pd.DataFrame(prices),
        pd.DataFrame(profiles),
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
        tracked_tickers=tickers,
        market=IN,
        computed_at="2027-01-01T00:00:00+00:00",
        run_id="r1",
    )
    assert len(out) == 12
    assert set(out["date"]) == {"2026-12-31"}
    assert set(out["ranked"]) == {12}
    ordered = out.sort_values("rank")
    by_t = ordered.set_index("ticker")

    # S01: EY=1.0 (rank 1), ROC=1.0 (rank 1) -> sum 2 -> rank 1
    assert by_t.loc["S01.NS", "rank"] == 1
    assert by_t.loc["S01.NS", "earnings_yield"] == pytest.approx(1.0)
    assert by_t.loc["S01.NS", "return_on_capital"] == pytest.approx(1.0)

    # S02: EY=0.60 (rank 2), ROC=0.20 (rank 8) -> sum 10
    # S03: EY=0.20 (rank 8), ROC=0.60 (rank 2) -> sum 10
    # Tie broken by higher EY -> S02 ranks strictly before S03!
    assert (by_t.loc["S02.NS", "earnings_yield_rank"] + by_t.loc["S02.NS", "return_on_capital_rank"]) == (
        by_t.loc["S03.NS", "earnings_yield_rank"] + by_t.loc["S03.NS", "return_on_capital_rank"]
    )
    assert by_t.loc["S02.NS", "rank"] < by_t.loc["S03.NS", "rank"]

    # S11 and S12 identical EY=0.35, ROC=0.35 -> S11 before S12 by ticker ASC.
    assert by_t.loc["S11.NS", "rank"] + 1 == by_t.loc["S12.NS", "rank"]


def _ranked_on_new_years_eve(last_close_of_s01: str) -> pd.DataFrame:
    """Eleven stocks with a close on 2026-12-31, except S01.NS, whose last one is on the given day."""
    tickers = [f"S{i:02d}.NS" for i in range(1, 12)]
    stmts = pd.DataFrame([
        _stmt_row(
            t, "2026-03-31", ebit=10.0 + i, net_ppe=100.0, current_assets=0.0, current_liabilities=0.0,
            current_debt=0.0, cash_and_st_investments=0.0, total_debt=0.0, minority_interest=np.nan, shares=10.0,
        )
        for i, t in enumerate(tickers)
    ])
    pio = mod.compute_piotroski_scores(stmts, None, market=IN, computed_at="2027-01-01T00:00:00+00:00", run_id="r1")
    out = mod.compute_magic_formula_ranks(
        stmts,
        pio[["ticker", "period_end", "known_from"]],
        pd.DataFrame([
            {"ticker": "^NSEI", "date": "2026-12-31", "close": 20000.0},
            *({"ticker": t, "date": last_close_of_s01 if t == "S01.NS" else "2026-12-31", "close": 10.0} for t in tickers),
        ]),
        pd.DataFrame({"ticker": tickers, "sector": "Technology", "market_cap": 100.0}),
        pd.DataFrame(), pd.DataFrame(), pd.DataFrame(),
        tracked_tickers=tickers, market=IN, computed_at="2027-01-01T00:00:00+00:00", run_id="r1",
    )
    return out[out["date"] == "2026-12-31"]


def test_a_late_price_keeps_its_stock_ranked_for_a_week():
    on_time = _ranked_on_new_years_eve("2026-12-24")
    assert len(on_time) == 11 and on_time.set_index("ticker").loc["S01.NS", "earnings_yield"] == pytest.approx(0.10)
    assert "S01.NS" not in set(_ranked_on_new_years_eve("2026-12-23")["ticker"])


def test_magic_formula_working_capital_and_ev_exact_formula():
    # Single stock formulas verified with 9 fillers so N >= 10:
    # Target TEST.NS:
    #   ebit = 120
    #   net_ppe = 300
    #   current_assets = 250, cash_and_st = 50 -> non-cash CA = 200
    #   current_liabilities = 150, current_debt = 30 -> non-debt CL = 120
    #   working_capital = max(0, 200 - 120) = 80
    #   capital = 300 + 80 = 380 -> ROC = 120 / 380
    #   shares = 10, close = 100 -> mcap = 1000
    #   total_debt = 200, minority_interest = 40, cash_and_st = 50
    #   EV = 1000 + 200 + 40 - 50 = 1190 -> EY = 120 / 1190
    # Also test NEGWC.NS where non-cash CA - non-debt CL = -100 -> clamped to 0 (capital = net_ppe = 300).
    fillers = [f"F{i}.NS" for i in range(8)]
    tickers = ["TEST.NS", "NEGWC.NS", *fillers]
    stmts = pd.DataFrame([
        _stmt_row(
            "TEST.NS", "2026-03-31",
            ebit=120.0, net_ppe=300.0, current_assets=250.0, cash_and_st_investments=50.0,
            current_liabilities=150.0, current_debt=30.0, shares=10.0, total_debt=200.0, minority_interest=40.0,
        ),
        _stmt_row(
            "NEGWC.NS", "2026-03-31",
            ebit=90.0, net_ppe=300.0, current_assets=100.0, cash_and_st_investments=50.0,
            current_liabilities=200.0, current_debt=50.0, shares=10.0, total_debt=0.0, minority_interest=np.nan,
        ),
        *[_stmt_row(t, "2026-03-31") for t in fillers],
    ])
    pio = pd.DataFrame([{"ticker": t, "period_end": "2026-03-31", "known_from": "2026-05-30"} for t in tickers])
    prices = pd.DataFrame([
        {"ticker": t, "date": "2026-12-31", "close": 100.0} for t in tickers
    ] + [{"ticker": "^NSEI", "date": "2026-12-31", "close": 20000.0}])
    profiles = pd.DataFrame([{"ticker": t, "sector": "Industrials"} for t in tickers])
    out = mod.compute_magic_formula_ranks(
        stmts, pio, prices, profiles, pd.DataFrame(), pd.DataFrame(), pd.DataFrame(),
        tracked_tickers=tickers, market=IN, computed_at="2027-01-01T00:00:00+00:00", run_id="r1",
    )
    by_t = out.set_index("ticker")
    assert by_t.loc["TEST.NS", "return_on_capital"] == pytest.approx(120.0 / 380.0)
    assert by_t.loc["TEST.NS", "earnings_yield"] == pytest.approx(120.0 / 1190.0)
    assert by_t.loc["NEGWC.NS", "return_on_capital"] == pytest.approx(90.0 / 300.0)
    assert by_t.loc["NEGWC.NS", "earnings_yield"] == pytest.approx(90.0 / 950.0)


def test_magic_formula_exclusions_fx_guard_and_lookahead(caplog):
    fillers = [f"G{i}.NS" for i in range(10)]
    excluded = ["BANK.NS", "UTIL.NS", "ETF.NS", "NOSEC.NS", "NEG_EV.NS", "NEG_CAP.NS", "NO_CD.NS", "BAD_FX.NS", "EUR_CO.NS", "BAD_CAP.NS", "USD_OK.NS"]
    tickers = [*fillers, *excluded]

    rows = [_stmt_row(t, "2026-03-31", shares=10.0) for t in fillers]
    rows += [
        _stmt_row("BANK.NS", "2026-03-31", shares=10.0),
        _stmt_row("UTIL.NS", "2026-03-31", shares=10.0),
        _stmt_row("ETF.NS", "2026-03-31", shares=10.0),
        _stmt_row("NOSEC.NS", "2026-03-31", shares=10.0),
        # Negative EV: cash 2000 > mcap 1000 + debt 0
        _stmt_row("NEG_EV.NS", "2026-03-31", shares=10.0, total_debt=0.0, cash_and_st_investments=2000.0),
        # Non-positive capital: net_ppe = 0 and working_capital clamped to 0
        _stmt_row("NEG_CAP.NS", "2026-03-31", shares=10.0, net_ppe=0.0, current_assets=100.0, cash_and_st_investments=100.0),
        # Missing current_debt -> excluded
        _stmt_row("NO_CD.NS", "2026-03-31", shares=10.0, current_debt=np.nan),
        # Unknown currency EUR -> excluded
        _stmt_row("EUR_CO.NS", "2026-03-31", currency="EUR", shares=10.0),
        # USD stock with too-few FX days on 2025-03-31 -> excluded on 2025-06-30; valid FX on 2026-03-31 -> included on 2026-12-31
        _stmt_row("BAD_FX.NS", "2025-03-31", currency="USD", shares=10.0),
        # Valid USD stock: avg FX = 84.0, end FX = 86.0 (ebit * 84, balances * 86)
        _stmt_row("USD_OK.NS", "2026-03-31", currency="USD", ebit=2.0, net_ppe=10.0,
                  current_assets=0.0, current_liabilities=0.0, current_debt=0.0,
                  cash_and_st_investments=0.0, total_debt=1.0, minority_interest=0.0, shares=10.0),
        # Market cap guard: shares*close = 1000, warehouse market_cap = 3000 (3x > 2x) -> excluded & logged
        _stmt_row("BAD_CAP.NS", "2026-03-31", shares=10.0),
    ]
    stmts = pd.DataFrame(rows)
    pio = pd.DataFrame([
        {"ticker": r["ticker"], "period_end": r["period_end"], "known_from": "2026-05-30"}
        for r in rows
    ])
    # Add a 2024-03-31 row known early for fillers only (only 10 stocks? test look-ahead with 2026-05-29 vs 2026-05-30)
    prices = pd.DataFrame([
        {"ticker": t, "date": d, "close": 100.0}
        for t in tickers for d in ("2026-05-29", "2026-12-31")
    ] + [{"ticker": "^NSEI", "date": d, "close": 20000.0} for d in ("2026-05-29", "2026-12-31")])
    profiles = pd.DataFrame([
        *[{"ticker": t, "sector": "Technology", "market_cap": 1000.0} for t in fillers],
        {"ticker": "BANK.NS", "sector": "Financial Services", "market_cap": 1000.0},
        {"ticker": "UTIL.NS", "sector": "Power", "market_cap": 1000.0},
        {"ticker": "ETF.NS", "sector": "Technology", "market_cap": 1000.0},
        {"ticker": "NOSEC.NS", "sector": None, "market_cap": 1000.0},
        {"ticker": "NEG_EV.NS", "sector": "Technology", "market_cap": 1000.0},
        {"ticker": "NEG_CAP.NS", "sector": "Technology", "market_cap": 1000.0},
        {"ticker": "NO_CD.NS", "sector": "Technology", "market_cap": 1000.0},
        {"ticker": "EUR_CO.NS", "sector": "Technology", "market_cap": 1000.0},
        {"ticker": "BAD_FX.NS", "sector": "Technology", "market_cap": 1000.0},
        {"ticker": "USD_OK.NS", "sector": "Technology", "market_cap": 1000.0},
        {"ticker": "BAD_CAP.NS", "sector": "Technology", "market_cap": 3000.0},
    ])
    stocks_table = pd.DataFrame([{"ticker": "ETF.NS", "kind": "ETF"}])
    # FX: 2025-04-01..2026-03-31 has avg = 84.0 and end (2026-03-31) = 86.0.
    fx = _fx_series("2025-04-01", "2026-03-30", rate=84.0)
    fx_end = pd.DataFrame([{"rate_date": "2026-03-31", "base": "USD", "quote": "INR", "rate": 86.0}])
    fx_all = pd.concat([fx, fx_end], ignore_index=True)
    expected_avg = fx_all["rate"].mean()

    with caplog.at_level(logging.WARNING):
        out = mod.compute_magic_formula_ranks(
            stmts, pio, prices, profiles, pd.DataFrame(), fx_all, stocks_table,
            tracked_tickers=tickers, market=IN, computed_at="2027-01-01T00:00:00+00:00", run_id="r1",
        )

    assert "BAD_CAP.NS" in caplog.text
    # On 2026-05-29, nothing is known yet -> zero rows emitted!
    assert "2026-05-29" not in set(out["date"])
    assert set(out["date"]) == {"2026-12-31"}
    assert set(out["ticker"]) == set(fillers) | {"USD_OK.NS"}
    usd_row = out[out["ticker"] == "USD_OK.NS"].iloc[0]
    assert usd_row["return_on_capital"] == pytest.approx((2.0 * expected_avg) / (10.0 * 86.0))
    assert usd_row["earnings_yield"] == pytest.approx((2.0 * expected_avg) / (1000.0 + 1.0 * 86.0))


def test_magic_formula_us_utilities_staleness_and_min_10():
    # US excludes "Utilities"; 18-month staleness drops 2025-03-31 on 2026-10-01 (2025-03-31 + 18m = 2026-09-30).
    tickers = [f"U{i}" for i in range(10)]
    stmts = pd.DataFrame([_stmt_row(t, "2025-03-31", currency="USD", shares=10.0) for t in tickers] + [
        _stmt_row("POWERUS", "2025-03-31", currency="USD", shares=10.0),
    ])
    pio = pd.DataFrame([{"ticker": t, "period_end": "2025-03-31", "known_from": "2025-06-29"} for t in [*tickers, "POWERUS"]])
    prices = pd.DataFrame([
        {"ticker": t, "date": d, "close": 100.0}
        for t in [*tickers, "POWERUS"]
        for d in ("2026-09-30", "2026-10-30")
    ] + [{"ticker": "^GSPC", "date": d, "close": 5000.0} for d in ("2026-09-30", "2026-10-30")])
    profiles = pd.DataFrame([
        *[{"ticker": t, "sector": "Technology"} for t in tickers],
        {"ticker": "POWERUS", "sector": "Utilities"},
    ])
    out = mod.compute_magic_formula_ranks(
        stmts, pio, prices, profiles, pd.DataFrame(), pd.DataFrame(), pd.DataFrame(),
        tracked_tickers=[*tickers, "POWERUS"], market=US, computed_at="2027-01-01T00:00:00+00:00", run_id="r1",
    )
    assert set(out["date"]) == {"2026-09-30"}
    assert "POWERUS" not in set(out["ticker"])


def test_run_build_stock_scores_handles_missing_tables_and_records_state(load_settings, tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    s = load_settings({
        "DELTA_WAREHOUSE_PATH": str(tmp_path / "wh"),
        "CONFIG_STORE_PATH": str(tmp_path / "cfg"),
    })
    store.ensure_seeded(env={})
    pio, magic = mod.run_build_stock_scores(run_id="r-empty", now=datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert pio.empty and magic.empty
    assert store.load_state("stock_scores").last_success.run_id == "r-empty"
    assert spark_config.read_delta_table(s.TABLE_PATHS["gold_piotroski_scores"]).empty
    assert spark_config.read_delta_table(s.TABLE_PATHS["gold_magic_formula_ranks"]).empty
