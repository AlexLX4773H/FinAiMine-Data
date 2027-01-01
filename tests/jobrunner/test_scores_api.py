"""Tests for stock scores API, StockRow score fields, caching, page data and US access."""

import dataclasses
import gc
import weakref
from types import SimpleNamespace

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from config.markets import US
from jobrunner import page_data
from jobrunner.platform import scores as scores_mod
from jobrunner.platform.stock_rows import build_stocks_response
from jobrunner.platform.universe import load_universe
from jobrunner.platform.warehouse import TABLES, Warehouse
from tests.jobrunner.platform_factories import make_config_store, make_warehouse
from tests.jobrunner.us_world import LAST, world  # noqa: F401

SETTINGS = SimpleNamespace(delivery_spike_ratio=2.0)

PIO_SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("period_end", pa.string()),
    ("known_from", pa.string()),
    ("known_from_estimated", pa.bool_()),
    ("score", pa.int64()),
    ("profit", pa.bool_()),
    ("cash_flow", pa.bool_()),
    ("roa_up", pa.bool_()),
    ("cash_over_profit", pa.bool_()),
    ("debt_down", pa.bool_()),
    ("liquidity_up", pa.bool_()),
    ("no_new_shares", pa.bool_()),
    ("margin_up", pa.bool_()),
    ("turnover_up", pa.bool_()),
])

MAGIC_SCHEMA = pa.schema([
    ("date", pa.string()),
    ("ticker", pa.string()),
    ("rank", pa.int64()),
    ("ranked", pa.int64()),
    ("earnings_yield", pa.float64()),
    ("return_on_capital", pa.float64()),
])

PROFILE_SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("as_of_date", pa.string()),
    ("_ingested_at", pa.string()),
    ("sector", pa.string()),
])


def _write(root, key, rows, schema, prefix=""):
    table = pa.Table.from_pylist(rows, schema=schema)
    write_deltalake(str(root / (prefix + TABLES[key])), table, mode="overwrite")


def _pio_row(ticker, period_end, known_from, score=7, estimated=False):
    return {
        "ticker": ticker,
        "period_end": period_end,
        "known_from": known_from,
        "known_from_estimated": estimated,
        "score": score,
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


def test_scores_missing_tables_return_empty_and_no_data(world):
    c = world.client("reader")
    r = c.get("/api/stocks/RELIANCE/scores")
    assert r.status_code == 200
    assert r.json() == {
        "symbol": "RELIANCE",
        "source": "gold_piotroski_scores,gold_magic_formula_ranks",
        "piotroski": [],
        "magic": {"reason": "no_data", "points": []},
    }
    # Even a bank gets reason: "no_data" when the magic table is missing.
    assert c.get("/api/stocks/HDFCBANK/scores").json()["magic"]["reason"] == "no_data"
    # StockRow carries explicit nulls for the three new fields.
    row = next(s for s in c.get("/api/stocks").json()["stocks"] if s["symbol"] == "RELIANCE")
    assert row["f_score"] is None
    assert row["magic_rank"] is None
    assert row["magic_ranked"] is None
    assert c.get("/api/stocks/UNKNOWN/scores").status_code == 404


def test_scores_contract_stock_row_staleness_and_reasons(world):
    _write(world.root, "gold_piotroski_scores", [
        _pio_row("RELIANCE.NS", "2024-03-31", "2024-05-20", score=5, estimated=True),  # >18m old at 2026-12-09
        _pio_row("RELIANCE.NS", "2026-03-31", "2026-05-20", score=7, estimated=False),
        _pio_row("RELIANCE.NS", "2027-03-31", "2027-05-20", score=9, estimated=False),  # future known_from
        # TCS newest eligible year has score=None -> StockRow f_score must be None (no borrowing older year).
        _pio_row("TCS.NS", "2025-03-31", "2025-05-20", score=6),
        _pio_row("TCS.NS", "2026-03-31", "2026-05-20", score=None),
        # INFY only has stale (>18m old at 2026-12-09) score -> StockRow f_score is None.
        _pio_row("INFY.NS", "2025-03-31", "2025-05-20", score=8),
    ], PIO_SCHEMA)
    _write(world.root, "gold_magic_formula_ranks", [
        {"date": "2026-11-30", "ticker": "RELIANCE.NS", "rank": 15, "ranked": 48, "earnings_yield": 0.055, "return_on_capital": 0.31},
        {"date": "2026-12-09", "ticker": "RELIANCE.NS", "rank": 12, "ranked": 48, "earnings_yield": 0.061, "return_on_capital": 0.34},
    ], MAGIC_SCHEMA)
    _write(world.root, "silver_company_profile", [
        {"ticker": "HDFCBANK.NS", "as_of_date": "2026-12-09", "_ingested_at": "2026-12-09T00:00:00+00:00", "sector": "Financial Services"},
        {"ticker": "INFY.NS", "as_of_date": "2026-12-09", "_ingested_at": "2026-12-09T00:00:00+00:00", "sector": "Technology"},
    ], PROFILE_SCHEMA)

    c = world.client("reader")
    rel = c.get("/api/stocks/RELIANCE/scores").json()
    assert rel == {
        "symbol": "RELIANCE",
        "source": "gold_piotroski_scores,gold_magic_formula_ranks",
        "piotroski": [
            {
                "period_end": "2024-03-31",
                "known_from": "2024-05-20",
                "known_from_estimated": True,
                "score": 5,
                "checks": {
                    "profit": True, "cash_flow": True, "roa_up": False,
                    "cash_over_profit": True, "debt_down": True, "liquidity_up": True,
                    "no_new_shares": False, "margin_up": True, "turnover_up": True,
                },
            },
            {
                "period_end": "2026-03-31",
                "known_from": "2026-05-20",
                "known_from_estimated": False,
                "score": 7,
                "checks": {
                    "profit": True, "cash_flow": True, "roa_up": False,
                    "cash_over_profit": True, "debt_down": True, "liquidity_up": True,
                    "no_new_shares": False, "margin_up": True, "turnover_up": True,
                },
            },
            {
                "period_end": "2027-03-31",
                "known_from": "2027-05-20",
                "known_from_estimated": False,
                "score": 9,
                "checks": {
                    "profit": True, "cash_flow": True, "roa_up": False,
                    "cash_over_profit": True, "debt_down": True, "liquidity_up": True,
                    "no_new_shares": False, "margin_up": True, "turnover_up": True,
                },
            },
        ],
        "magic": {
            "reason": None,
            "points": [
                {"date": "2026-11-30", "rank": 15, "ranked": 48, "earnings_yield_pct": 5.5, "return_on_capital_pct": 31.0},
                {"date": "2026-12-09", "rank": 12, "ranked": 48, "earnings_yield_pct": 6.1, "return_on_capital_pct": 34.0},
            ],
        },
    }
    assert c.get("/api/stocks/HDFCBANK/scores").json()["magic"] == {"reason": "sector", "points": []}
    assert c.get("/api/stocks/INFY/scores").json()["magic"] == {"reason": "no_data", "points": []}

    rows = {s["symbol"]: s for s in c.get("/api/stocks").json()["stocks"]}
    assert (rows["RELIANCE"]["f_score"], rows["RELIANCE"]["magic_rank"], rows["RELIANCE"]["magic_ranked"]) == (7, 12, 48)
    assert (rows["TCS"]["f_score"], rows["TCS"]["magic_rank"], rows["TCS"]["magic_ranked"]) == (None, None, None)
    assert (rows["INFY"]["f_score"], rows["INFY"]["magic_rank"], rows["INFY"]["magic_ranked"]) == (None, None, None)


def test_us_scores_access_and_isolation(world):
    _write(world.root, "gold_piotroski_scores", [_pio_row("AAPL", "2026-09-30", "2026-11-03", score=8)], PIO_SCHEMA, prefix="us_")
    _write(world.root, "gold_magic_formula_ranks", [
        {"date": LAST, "ticker": "AAPL", "rank": 5, "ranked": 400, "earnings_yield": 0.042, "return_on_capital": 0.55},
    ], MAGIC_SCHEMA, prefix="us_")

    assert world.client("reader").get("/api/stocks/AAPL/scores?market=us").status_code == 403
    r = world.client("reader_plus").get("/api/stocks/AAPL/scores?market=us")
    assert r.status_code == 200
    assert r.headers["cache-control"] == "private, no-store"
    body = r.json()
    assert body["symbol"] == "AAPL"
    assert body["piotroski"][0]["score"] == 8
    assert body["magic"]["points"][0]["rank"] == 5

    # India does not see US scores.
    assert world.client("writer").get("/api/stocks/RELIANCE/scores").json()["piotroski"] == []
    # Dot share-class alias works for US.
    assert world.client("reader_plus").get("/api/stocks/BRK.B/scores?market=us").json()["symbol"] == "BRK-B"


def test_scores_memoized_and_warmed_by_page_data(tmp_path):
    root, config = tmp_path / "wh", tmp_path / "config"
    make_warehouse(root)
    make_config_store(config)
    _write(root, "gold_piotroski_scores", [_pio_row("RELIANCE.NS", "2026-03-31", "2026-05-20", score=6)], PIO_SCHEMA)
    wh = Warehouse(root, recheck_s=0)
    page_data.prepare(wh, config, SETTINGS, first=True)
    assert wh.remembers("scores_snapshot")

    first = scores_mod.load_scores_snapshot(wh)
    assert scores_mod.load_scores_snapshot(wh) is first
    old_ref = weakref.ref(first)
    del first

    # Updating Delta table refreshes both scores_snapshot and stock_views.
    _write(root, "gold_piotroski_scores", [_pio_row("RELIANCE.NS", "2026-03-31", "2026-05-20", score=8)], PIO_SCHEMA)
    uni = load_universe(config, wh)
    rows = {s.symbol: s for s in build_stocks_response(wh, uni, SETTINGS).stocks}
    assert rows["RELIANCE"].f_score == 8
    gc.collect()
    assert old_ref() is None
