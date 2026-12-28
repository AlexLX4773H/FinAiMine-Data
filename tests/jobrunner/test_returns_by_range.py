"""Tests for timeframe returns on MapEntry, HoldingRow and calc.returns_by_range."""

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.main import create_app
from jobrunner.platform import portfolio, stock_rows
from jobrunner.platform.calc import returns_by_range
from jobrunner.platform.schemas import MAP_RANGES
from jobrunner.platform.warehouse import Warehouse
from jobrunner.portfolio_store import Holding
from tests.jobrunner.platform_factories import (
    MUTUAL_FUNDS_SCHEMA,
    STOCK_FEATURES_SCHEMA,
    make_config_store,
    make_warehouse,
    write_table,
)
from tests.jobrunner.test_platform_api import TEST_PASSWORD, _login_client


def _series(pairs: list[tuple[date, float | None]]) -> pd.Series:
    idx = pd.Index([d for d, _ in pairs], dtype=object)
    return pd.Series([float("nan") if v is None else float(v) for _, v in pairs], index=idx, dtype=float)


def test_returns_by_range_all_keys_and_2d_weekend():
    # Fri 2026-12-04 -> Mon 2026-12-07 -> Tue 2026-12-08
    s = _series([
        (date(2026, 12, 4), 100.0),
        (date(2026, 12, 7), 105.0),
        (date(2026, 12, 8), 110.0),
    ])
    out = returns_by_range(s, ret_1d=(110.0 / 105.0 - 1) * 100)
    assert tuple(out.keys()) == MAP_RANGES
    assert len(out) == 15
    assert out["1D"] == pytest.approx((110.0 / 105.0 - 1) * 100)
    assert out["2D"] == pytest.approx(10.0)
    assert out["All"] == pytest.approx(10.0)
    for k in ("1W", "2W", "1M", "2M", "3M", "6M", "YTD", "1Y", "2Y", "3Y", "5Y", "10Y"):
        assert out[k] is None


def test_returns_by_range_2d_null_session_is_null_not_older():
    s = _series([
        (date(2026, 12, 3), 90.0),
        (date(2026, 12, 4), None),
        (date(2026, 12, 7), 105.0),
        (date(2026, 12, 8), 110.0),
    ])
    out = returns_by_range(s, ret_1d=(110.0 / 105.0 - 1) * 100)
    assert out["2D"] is None
    assert out["1D"] == pytest.approx((110.0 / 105.0 - 1) * 100)


def test_returns_by_range_holiday_gap_and_ten_day_rule():
    # End = 2026-12-09. 1M cutoff = 2026-11-09.
    # Base on 2026-10-30 (10 days before cutoff) is allowed; 2026-10-29 (11 days) is null.
    ok_base = _series([
        (date(2026, 10, 30), 100.0),
        (date(2026, 11, 20), 110.0),
        (date(2026, 12, 9), 120.0),
    ])
    assert returns_by_range(ok_base)["1M"] == pytest.approx(20.0)

    stale_base = _series([
        (date(2026, 10, 29), 100.0),
        (date(2026, 11, 20), 110.0),
        (date(2026, 12, 9), 120.0),
    ])
    assert returns_by_range(stale_base)["1M"] is None


def test_returns_by_range_long_range_slack_and_ipo():
    # End = 2026-12-09. 10Y cutoff = 2016-12-09.
    within_slack = _series([
        (date(2016, 12, 16), 50.0),  # exactly 7 days after cutoff
        (date(2026, 12, 9), 150.0),
    ])
    assert returns_by_range(within_slack)["10Y"] == pytest.approx(200.0)

    beyond_slack = _series([
        (date(2016, 12, 17), 50.0),  # 8 days after cutoff
        (date(2026, 12, 9), 150.0),
    ])
    out = returns_by_range(beyond_slack)
    assert out["10Y"] is None
    assert out["All"] == pytest.approx(200.0)

    # No slack on shorter ranges like 6M.
    short_no_slack = _series([
        (date(2026, 6, 10), 100.0),  # 1 day after 2026-06-09 cutoff
        (date(2026, 12, 9), 110.0),
    ])
    assert returns_by_range(short_no_slack)["6M"] is None

    # Single point IPO: All must be None.
    single = _series([(date(2026, 12, 9), 100.0)])
    assert all(v is None for v in returns_by_range(single).values())


def test_returns_by_range_leap_day_and_year_boundary():
    s = _series([
        (date(2020, 2, 29), 50.0),
        (date(2023, 2, 28), 80.0),
        (date(2023, 12, 29), 95.0),
        (date(2024, 2, 29), 100.0),
    ])
    out = returns_by_range(s)
    assert out["YTD"] == pytest.approx((100.0 / 95.0 - 1) * 100)
    assert out["1Y"] == pytest.approx((100.0 / 80.0 - 1) * 100)
    assert out["2Y"] is None
    assert out["3Y"] is None
    assert out["All"] == pytest.approx((100.0 / 50.0 - 1) * 100)

    # 11-day gap before Dec 31 -> YTD is null.
    gap_ytd = _series([
        (date(2023, 12, 20), 90.0),
        (date(2024, 1, 5), 100.0),
    ])
    assert returns_by_range(gap_ytd)["YTD"] is None

    # Zero start -> null, never divide by zero or return 0.
    zero_base = _series([
        (date(2026, 12, 4), 0.0),
        (date(2026, 12, 7), 100.0),
        (date(2026, 12, 8), 100.0),
    ])
    out_z = returns_by_range(zero_base, ret_1d=0.0)
    assert out_z["1D"] == 0.0
    assert out_z["2D"] is None
    assert out_z["All"] is None


def test_market_map_returns_memoised_and_not_on_stocks_list(tmp_path, fake_queue, fake_scheduler, fake_sql, monkeypatch):
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    make_warehouse(wh_root)
    make_config_store(cfg_root)
    settings = Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="localhost",
        username="admin",
    )
    db = Db(settings.db_path)
    db.init()
    wh = Warehouse(wh_root)
    app = create_app(
        settings,
        queue=fake_queue,
        scheduler=fake_scheduler,
        db=db,
        sql_engine=fake_sql,
        warehouse=wh,
        config_store_path=cfg_root,
        start_background=False,
    )
    client = _login_client(app)

    calls = 0
    real_build = stock_rows._build_map_returns

    def counted_build(t, tickers):
        nonlocal calls
        calls += 1
        return real_build(t, tickers)

    monkeypatch.setattr(stock_rows, "_build_map_returns", counted_build)

    ov1 = client.get("/api/market/overview").json()
    ov2 = client.get("/api/market/overview").json()
    assert calls == 1  # computed once per snapshot via Warehouse.memo
    assert ov1["map"] == ov2["map"]

    by_sym = {entry["symbol"]: entry for entry in ov1["map"]}
    rel = by_sym["RELIANCE"]
    assert tuple(rel["returns_pct"].keys()) == MAP_RANGES
    assert rel["returns_pct"]["1D"] == rel["ret_1d_pct"] == 1.25
    assert rel["returns_pct"]["1M"] == 46.8125
    assert rel["returns_pct"]["1Y"] == pytest.approx((2936.25 / 1600.0 - 1) * 100, abs=1e-4)
    assert rel["returns_pct"]["5Y"] is None
    assert rel["returns_pct"]["10Y"] is None
    assert rel["returns_pct"]["All"] == pytest.approx((2936.25 / 1600.0 - 1) * 100, abs=1e-4)

    infy = by_sym["INFY"]
    assert tuple(infy["returns_pct"].keys()) == MAP_RANGES
    assert all(v is None for v in infy["returns_pct"].values())
    assert infy["returns_pct"]["1D"] == infy["ret_1d_pct"] is None

    stocks = client.get("/api/stocks").json()["stocks"]
    assert all("returns_pct" not in row for row in stocks)


def test_portfolio_holding_returns_fund_lag_stale_missing_and_null_2d(tmp_path):
    root = tmp_path / "wh"
    days = pd.bdate_range("2026-11-20", "2026-12-09")
    stock_rows_data = []
    for i, d in enumerate(days):
        iso = d.strftime("%Y-%m-%d")
        stock_rows_data.append({"ticker": "^NSEI", "date": iso, "close": 20000.0 + i})
        stock_rows_data.append({"ticker": "SYN.NS", "date": iso, "close": 100.0 + i})
        # GAP.NS has a null close exactly two market sessions before 2026-12-09 (i.e. 2026-12-07).
        gap_close = None if iso == "2026-12-07" else 50.0 + i
        stock_rows_data.append({"ticker": "GAP.NS", "date": iso, "close": gap_close})
    write_table(root, "gold_stock_features", stock_rows_data, STOCK_FEATURES_SCHEMA, ["ticker"])

    fund_rows = [
        {"scheme_code": "111111", "scheme_name": "Lag Fund", "nav": 100.0, "date": "2026-12-04"},
        {"scheme_code": "111111", "scheme_name": "Lag Fund", "nav": 102.0, "date": "2026-12-07"},
        {"scheme_code": "111111", "scheme_name": "Lag Fund", "nav": 105.0, "date": "2026-12-08"},  # 1 day behind
        {"scheme_code": "222222", "scheme_name": "Old Fund", "nav": 10.0, "date": "2026-11-01"},   # stale (>10d)
        {"scheme_code": "333333", "scheme_name": "Null 2D Fund", "nav": None, "date": "2026-12-04"},
        {"scheme_code": "333333", "scheme_name": "Null 2D Fund", "nav": 50.0, "date": "2026-12-07"},
        {"scheme_code": "333333", "scheme_name": "Null 2D Fund", "nav": 55.0, "date": "2026-12-08"},
    ]
    write_table(root, "silver_mutual_funds", fund_rows, MUTUAL_FUNDS_SCHEMA)

    held = [
        Holding("EQ:SYN", "EQUITY", "Syn", "SYN.NS", None, 10, 1000.0),
        Holding("EQ:GAP", "EQUITY", "Gap", "GAP.NS", None, 10, None),
        Holding("EQ:NONE", "EQUITY", "Missing", "MISSING.NS", None, 1, None),
        Holding("MF:111111", "MUTUALFUND", "Lag Fund", None, "111111", 5, None),
        Holding("MF:222222", "MUTUALFUND", "Old Fund", None, "222222", 5, None),
        Holding("MF:333333", "MUTUALFUND", "Null 2D Fund", None, "333333", 5, None),
    ]
    overview = portfolio.build_portfolio_overview(
        Warehouse(root), held, {h.key: "configured" for h in held}, include_predictions=False
    )
    by_key = {h.key: h for h in overview.holdings}
    for h in by_key.values():
        assert tuple(h.returns_pct.keys()) == MAP_RANGES
        assert h.returns_pct["1D"] == h.day_pct

    assert by_key["EQ:SYN"].returns_pct["2D"] == pytest.approx((113.0 / 111.0 - 1) * 100, abs=1e-4)
    assert by_key["EQ:GAP"].returns_pct["2D"] is None
    assert all(v is None for v in by_key["EQ:NONE"].returns_pct.values())

    lag = by_key["MF:111111"]
    assert lag.price_date == "2026-12-08"
    assert lag.returns_pct["1D"] == pytest.approx((105.0 / 102.0 - 1) * 100, abs=1e-4)
    assert lag.returns_pct["2D"] == pytest.approx(5.0)

    assert by_key["MF:222222"].reason == "old_price"
    assert all(v is None for v in by_key["MF:222222"].returns_pct.values())

    assert by_key["MF:333333"].returns_pct["2D"] is None
    assert by_key["MF:333333"].returns_pct["1D"] == pytest.approx(10.0)
