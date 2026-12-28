import datetime
import logging

import numpy as np
import pandas as pd
import pytest

from config import spark_config
from config.spark_config import read_delta_table, write_delta_table
from etl import ingest_fundamentals, qa, transform_silver


class Resp:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class FakeTicker:
    def __init__(self, symbol, infos=None, fx_frames=None, fx_calls=None, fx_error=None):
        self.symbol = symbol
        self._infos = infos or {}
        self._fx_frames = fx_frames or {}
        self._fx_calls = fx_calls
        self._fx_error = fx_error

    @property
    def info(self):
        return self._infos.get(self.symbol, {})

    def history(self, start=None, end=None):
        if self._fx_calls is not None:
            self._fx_calls.append((self.symbol, start, end))
        if self._fx_error is not None:
            raise self._fx_error
        if (self.symbol, end) in self._fx_frames:
            return self._fx_frames[(self.symbol, end)]
        return self._fx_frames.get(self.symbol, pd.DataFrame())


def _fx_df(closes):
    return pd.DataFrame({"Close": closes})


@pytest.fixture
def warehouse(tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    for name in list(ingest_fundamentals.TABLE_PATHS):
        monkeypatch.setitem(ingest_fundamentals.TABLE_PATHS, name, str(tmp_path / name))
    monkeypatch.setattr(ingest_fundamentals, "FMP_KEY", "")
    return ingest_fundamentals.TABLE_PATHS


def test_fmp_rejected_key_falls_back_and_warns_once(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    monkeypatch.setattr("requests.get", lambda *a, **k: Resp(403))
    monkeypatch.setattr(ingest_fundamentals, "_fmp_warned", False)
    assert ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "secret-key-123") == []
    assert ingest_fundamentals.fetch_fmp_fundamentals("INFY.NS", "secret-key-123") == []
    warnings = [r for r in caplog.records if "FMP returned HTTP 403" in r.getMessage()]
    assert len(warnings) == 1
    assert "secret-key-123" not in caplog.text


def test_fmp_error_body_with_http_200_is_a_rejection(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    body = {"Error Message": "Invalid API KEY. Feel free to create a Free API Key."}
    monkeypatch.setattr("requests.get", lambda *a, **k: Resp(200, body))
    monkeypatch.setattr(ingest_fundamentals, "_fmp_warned", False)
    assert ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "secret-key-123") == []
    assert ingest_fundamentals.fetch_fmp_fundamentals("INFY.NS", "secret-key-123") == []
    warnings = [r for r in caplog.records if "FMP rejected the request" in r.getMessage()]
    assert len(warnings) == 1
    assert "secret-key-123" not in caplog.text


def test_fmp_uses_stable_endpoint_with_key_as_param(monkeypatch):
    calls = []

    def fake_get(url, params=None, timeout=None):
        calls.append((url, params, timeout))
        return Resp(200, [{"date": "2026-03-31", "revenue": 1.0, "netIncome": 2.0, "eps": 3.0}])

    monkeypatch.setattr("requests.get", fake_get)
    rows = ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "k")
    assert calls == [("https://financialmodelingprep.com/stable/income-statement",
                      {"symbol": "TCS.NS", "limit": 4, "apikey": "k"}, 10)]
    assert (rows[0]["period"], rows[0]["revenue"], rows[0]["net_income"], rows[0]["eps"]) == ("2026-03-31", 1.0, 2.0, 3.0)


def test_fmp_network_error_never_logs_the_key(monkeypatch, caplog):
    import requests

    caplog.set_level(logging.WARNING)

    def boom(*args, **kwargs):
        raise requests.ConnectionError(
            "HTTPSConnectionPool: Max retries exceeded with url: /stable/income-statement?symbol=TCS.NS&apikey=secret-key-123")

    monkeypatch.setattr("requests.get", boom)
    monkeypatch.setattr(ingest_fundamentals, "_fmp_warned", False)
    assert ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "secret-key-123") == []
    assert "ConnectionError" in caplog.text
    assert "secret-key-123" not in caplog.text


def test_yfinance_inr_unchanged_with_zero_rate_calls(monkeypatch):
    fx_calls = []
    infos = {
        "TCS.NS": {
            "currency": "INR",
            "financialCurrency": "INR",
            "totalRevenue": 2.5e12,
            "netIncomeToCommon": 4.8e11,
            "trailingEps": 132.0,
            "trailingPE": 25.0,
            "marketCap": 1.2e13,
            "debtToEquity": 8.0,
            "priceToBook": 10.0,
            "dividendYield": 1.5,
        }
    }
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, infos=infos, fx_calls=fx_calls),
    )

    rows = ingest_fundamentals.fetch_yfinance_fundamentals("TCS.NS")
    assert fx_calls == []
    assert rows[0]["revenue"] == 2.5e12
    assert rows[0]["net_income"] == 4.8e11
    assert rows[0]["eps"] == 132.0
    assert rows[0]["market_cap"] == 1.2e13


def test_yfinance_usd_converts_only_revenue_and_net_income(monkeypatch):
    fx_calls = []
    # 125 days at 80.0 and 125 days at 90.0 -> average 85.0
    closes = [80.0] * 125 + [90.0] * 125
    infos = {
        "INFY.NS": {
            "currency": "INR",
            "financialCurrency": "USD",
            "totalRevenue": 20_000_000_000.0,
            "netIncomeToCommon": 3_000_000_000.0,
            "trailingEps": 75.1,
            "trailingPE": 14.4,
            "marketCap": 4.4e12,
            "debtToEquity": 9.5,
            "priceToBook": 4.5,
            "dividendYield": 3.2,
        }
    }
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, infos=infos, fx_frames={"USDINR=X": _fx_df(closes)}, fx_calls=fx_calls),
    )

    rows = ingest_fundamentals.fetch_yfinance_fundamentals(
        "INFY.NS", as_of=datetime.date(2026, 12, 28)
    )
    assert fx_calls == [("USDINR=X", "2025-12-28", "2026-12-29")]
    r = rows[0]
    assert r["revenue"] == pytest.approx(20_000_000_000.0 * 85.0)
    assert r["net_income"] == pytest.approx(3_000_000_000.0 * 85.0)
    # Ratios, market cap and trailing EPS stay untouched (already in INR or unitless).
    assert r["eps"] == 75.1
    assert r["pe_ratio"] == 14.4
    assert r["market_cap"] == 4.4e12
    assert r["debt_to_equity"] == 9.5
    assert r["pb_ratio"] == 4.5
    assert r["dividend_yield"] == 3.2


def test_two_usd_companies_fetch_fx_rate_once(warehouse, monkeypatch):
    fx_calls = []
    infos = {
        "INFY.NS": {"currency": "INR", "financialCurrency": "USD", "totalRevenue": 20e9, "netIncomeToCommon": 3e9},
        "HCLTECH.NS": {"currency": "INR", "financialCurrency": "USD", "totalRevenue": 15e9, "netIncomeToCommon": 2e9},
        "TCS.NS": {"currency": "INR", "financialCurrency": "INR", "totalRevenue": 2.5e12, "netIncomeToCommon": 4.8e11},
    }
    fx_frames = {"USDINR=X": _fx_df([86.0] * 250)}
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, infos=infos, fx_frames=fx_frames, fx_calls=fx_calls),
    )

    df = ingest_fundamentals._ingest_fundamentals(["INFY.NS", "HCLTECH.NS", "TCS.NS"], "run-1")
    assert len(fx_calls) == 1
    assert fx_calls[0][0] == "USDINR=X"
    by_t = df.set_index("ticker")
    assert by_t.loc["INFY.NS", "revenue"] == pytest.approx(20e9 * 86.0)
    assert by_t.loc["HCLTECH.NS", "revenue"] == pytest.approx(15e9 * 86.0)
    assert by_t.loc["TCS.NS", "revenue"] == 2.5e12


@pytest.mark.parametrize("fx_kwargs", [
    {"fx_error": RuntimeError("boom")},
    {"fx_frames": {"USDINR=X": pd.DataFrame()}},
    {"fx_frames": {"USDINR=X": _fx_df([85.0] * 50)}},
    {"fx_frames": {"USDINR=X": _fx_df([float("nan")] * 250)}},
    {"fx_frames": {"USDINR=X": _fx_df([float("inf")] * 250)}},
    {"fx_frames": {"USDINR=X": _fx_df([0.0] * 250)}},
    {"fx_frames": {"USDINR=X": _fx_df([-85.0] * 250)}},
])
def test_bad_or_missing_fx_rate_stores_null_and_warns_once(warehouse, monkeypatch, caplog, fx_kwargs):
    caplog.set_level(logging.WARNING)
    fx_calls = []
    infos = {
        "INFY.NS": {"currency": "INR", "financialCurrency": "USD", "totalRevenue": 20e9, "netIncomeToCommon": 3e9, "trailingEps": 75.0},
        "HCLTECH.NS": {"currency": "INR", "financialCurrency": "USD", "totalRevenue": 15e9, "netIncomeToCommon": 2e9, "trailingEps": 67.0},
    }
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, infos=infos, fx_calls=fx_calls, **fx_kwargs),
    )

    df = ingest_fundamentals._ingest_fundamentals(["INFY.NS", "HCLTECH.NS"], "run-bad-fx")
    assert len(fx_calls) == 1
    assert df["revenue"].isna().all()
    assert df["net_income"].isna().all()
    assert df["eps"].tolist() == [75.0, 67.0]
    fx_warnings = [r for r in caplog.records if "USDINR=X" in r.getMessage()]
    assert len(fx_warnings) == 1


def test_missing_and_odd_currency_codes(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    fx_calls = []
    infos = {
        "DOM.NS": {"currency": "INR", "totalRevenue": 100.0, "netIncomeToCommon": 10.0},
        "MISSUSD.NS": {"currency": "USD", "totalRevenue": 100.0, "netIncomeToCommon": 10.0},
        "PENCE.NS": {"currency": "INR", "financialCurrency": "GBp", "totalRevenue": 100.0, "netIncomeToCommon": 10.0},
        "GBX.NS": {"currency": "INR", "financialCurrency": "GBX", "totalRevenue": 100.0, "netIncomeToCommon": 10.0},
        "LOWER.NS": {"currency": "INR", "financialCurrency": "usd", "totalRevenue": 100.0, "netIncomeToCommon": 10.0},
        "ETF.NS": {"currency": "INR", "financialCurrency": "USD", "trailingPE": 20.0},
    }
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, infos=infos, fx_calls=fx_calls),
    )
    warned = set()
    dom = ingest_fundamentals.fetch_yfinance_fundamentals("DOM.NS", warned_currencies=warned)[0]
    assert (dom["revenue"], dom["net_income"]) == (100.0, 10.0)

    for sym in ("MISSUSD.NS", "PENCE.NS", "GBX.NS", "LOWER.NS", "ETF.NS"):
        row = ingest_fundamentals.fetch_yfinance_fundamentals(sym, warned_currencies=warned)[0]
        assert row["revenue"] is None and row["net_income"] is None

    # No FX rate should have been queried for any of these.
    assert fx_calls == []
    assert len(warned) == 4


def test_yfinance_loss_stays_negative_when_converted(monkeypatch):
    infos = {
        "LOSS.NS": {"currency": "INR", "financialCurrency": "USD", "totalRevenue": 100.0, "netIncomeToCommon": -25.0},
    }
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, infos=infos, fx_frames={"USDINR=X": _fx_df([80.0] * 250)}),
    )
    row = ingest_fundamentals.fetch_yfinance_fundamentals("LOSS.NS")[0]
    assert row["revenue"] == pytest.approx(8000.0)
    assert row["net_income"] == pytest.approx(-2000.0)


def test_fmp_reported_currency_converts_with_period_date_window(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    fx_calls = []
    payload = [
        {"date": "2026-03-31", "reportedCurrency": "USD", "revenue": 100.0, "netIncome": 20.0, "eps": 2.0, "peRatio": 15.0, "marketCap": 300.0},
        {"date": "2025-03-31", "reportedCurrency": "USD", "revenue": 100.0, "netIncome": -10.0, "eps": -1.0},
        {"date": "2024-03-31", "reportedCurrency": "INR", "revenue": 500.0, "netIncome": 50.0, "eps": 5.0},
        {"date": "2023-03-31", "revenue": 400.0, "netIncome": 40.0, "eps": 4.0},
    ]
    monkeypatch.setattr("requests.get", lambda *a, **k: Resp(200, payload))
    fx_frames = {
        ("USDINR=X", "2026-04-01"): _fx_df([86.0] * 250),
        ("USDINR=X", "2025-04-01"): _fx_df([84.0] * 250),
    }
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, fx_frames=fx_frames, fx_calls=fx_calls),
    )

    rows = ingest_fundamentals.fetch_fmp_fundamentals("INFY.NS", "k")
    assert fx_calls == [
        ("USDINR=X", "2025-03-31", "2026-04-01"),
        ("USDINR=X", "2024-03-31", "2025-04-01"),
    ]
    by_p = {r["period"]: r for r in rows}
    assert by_p["2026-03-31"]["revenue"] == pytest.approx(8600.0)
    assert by_p["2026-03-31"]["net_income"] == pytest.approx(1720.0)
    assert by_p["2026-03-31"]["eps"] == pytest.approx(172.0)
    assert by_p["2026-03-31"]["pe_ratio"] == 15.0
    assert by_p["2026-03-31"]["market_cap"] == 300.0
    assert by_p["2025-03-31"]["net_income"] == pytest.approx(-840.0)
    assert by_p["2025-03-31"]["eps"] == pytest.approx(-84.0)
    assert (by_p["2024-03-31"]["revenue"], by_p["2024-03-31"]["eps"]) == (500.0, 5.0)
    assert (by_p["2023-03-31"]["revenue"], by_p["2023-03-31"]["eps"]) == (400.0, 4.0)


def test_fmp_missing_fx_and_odd_currency_and_bad_date_store_nulls(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    payload = [
        {"date": "2026-03-31", "reportedCurrency": "USD", "revenue": 100.0, "netIncome": 20.0, "eps": 2.0},
        {"date": "2025-03-31", "reportedCurrency": "USD", "revenue": 90.0, "netIncome": 18.0, "eps": 1.8},
        {"date": "2024-03-31", "reportedCurrency": "GBp", "revenue": 80.0, "netIncome": 16.0, "eps": 1.6},
        {"date": "not-a-date", "reportedCurrency": "EUR", "revenue": 70.0, "netIncome": 14.0, "eps": 1.4},
    ]
    monkeypatch.setattr("requests.get", lambda *a, **k: Resp(200, payload))
    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, fx_frames={}),
    )

    rows = ingest_fundamentals.fetch_fmp_fundamentals("INFY.NS", "k")
    for r in rows:
        assert r["revenue"] is None and r["net_income"] is None and r["eps"] is None
    # One warning for USD across the two historical years.
    usd_warnings = [r for r in caplog.records if "USDINR=X" in r.getMessage()]
    assert len(usd_warnings) == 1


def test_bronze_to_silver_end_to_end_and_null_replace(warehouse, monkeypatch):
    infos = {
        "INFY.NS": {"currency": "INR", "financialCurrency": "USD", "totalRevenue": 20e9, "netIncomeToCommon": 3e9, "trailingEps": 75.0, "marketCap": 4.4e12},
        "LOSS.NS": {"currency": "INR", "financialCurrency": "USD", "totalRevenue": 10e9, "netIncomeToCommon": -2e9, "trailingEps": -5.0},
        "BAD.NS": {"currency": "INR", "financialCurrency": "GBp", "totalRevenue": 5e9, "netIncomeToCommon": 1e9, "trailingEps": 2.0},
    }
    # Seed old wrong rows first (unconverted USD numbers stored as INR).
    old = pd.DataFrame([
        {"ticker": "INFY.NS", "period": "TTM", "revenue": 20e9, "net_income": 3e9, "eps": 75.0, "pe_ratio": np.nan, "market_cap": 4.4e12, "debt_to_equity": np.nan, "pb_ratio": np.nan, "dividend_yield": np.nan, "market": "IN", "currency": "INR", "source": "yfinance", "_run_id": "old", "_ingested_at": "2026-01-01T00:00:00+00:00", "symbol": "INFY"},
        {"ticker": "BAD.NS", "period": "TTM", "revenue": 5e9, "net_income": 1e9, "eps": 2.0, "pe_ratio": np.nan, "market_cap": np.nan, "debt_to_equity": np.nan, "pb_ratio": np.nan, "dividend_yield": np.nan, "market": "IN", "currency": "INR", "source": "yfinance", "_run_id": "old", "_ingested_at": "2026-01-01T00:00:00+00:00", "symbol": "BAD"},
    ])
    write_delta_table(old, warehouse["bronze_fundamentals"], mode="overwrite", partition_by=["ticker"])

    monkeypatch.setattr(
        ingest_fundamentals.yf, "Ticker",
        lambda sym: FakeTicker(sym, infos=infos, fx_frames={"USDINR=X": _fx_df([90.0] * 250)}),
    )
    ingest_fundamentals._ingest_fundamentals(["INFY.NS", "LOSS.NS", "BAD.NS"], "new-run")

    bronze = read_delta_table(warehouse["bronze_fundamentals"]).set_index("ticker")
    assert bronze.loc["INFY.NS", "revenue"] == pytest.approx(20e9 * 90.0)
    assert bronze.loc["INFY.NS", "net_income"] == pytest.approx(3e9 * 90.0)
    assert pd.isna(bronze.loc["BAD.NS", "revenue"])
    assert pd.isna(bronze.loc["BAD.NS", "net_income"])

    silver = transform_silver.transform_silver_fundamentals().set_index("ticker")
    assert silver.loc["INFY.NS", "profit_margin"] == pytest.approx(15.0)
    assert silver.loc["LOSS.NS", "profit_margin"] == pytest.approx(-20.0)
    assert pd.isna(silver.loc["BAD.NS", "profit_margin"])

    # Now re-ingest BAD.NS alone (all-null batch) and ensure it replaces an existing non-null row.
    write_delta_table(old[old["ticker"] == "BAD.NS"], warehouse["bronze_fundamentals"], mode="overwrite", partition_by=["ticker"])
    ingest_fundamentals._ingest_fundamentals(["BAD.NS"], "null-only-run")
    bronze_after = read_delta_table(warehouse["bronze_fundamentals"]).set_index("ticker")
    assert pd.isna(bronze_after.loc["BAD.NS", "revenue"])
    assert pd.isna(bronze_after.loc["BAD.NS", "net_income"])
    assert bronze_after["revenue"].dtype == np.float64


def test_qa_flags_currency_mismatch_without_false_alarms():
    prices = pd.DataFrame([
        {"ticker": "INFY.NS", "date": "2026-12-28", "close": 1083.5},
        {"ticker": "JIOFIN.NS", "date": "2026-12-28", "close": 203.1},
        {"ticker": "SWIGGY.NS", "date": "2026-12-28", "close": 220.0},
        {"ticker": "TINY.NS", "date": "2026-12-28", "close": 10.0},
        {"ticker": "NULLS.NS", "date": "2026-12-28", "close": 100.0},
    ])
    fundamentals = pd.DataFrame([
        # Wrong USD-as-INR row (~92x off)
        {"ticker": "INFY.NS", "period": "TTM", "net_income": 3.303e9, "eps": 75.10, "market_cap": 4.403e12},
        # High P/S (~35x) but consistent EPS (~1.05x) -> must NOT flag
        {"ticker": "JIOFIN.NS", "period": "TTM", "net_income": 1.712e10, "eps": 2.63, "market_cap": 1.391e12},
        # Loss-making with consistent EPS (~1.05x) -> must NOT flag
        {"ticker": "SWIGGY.NS", "period": "TTM", "net_income": -3.578e10, "eps": -14.11, "market_cap": 5.480e11},
        # Tiny near-zero EPS -> skipped
        {"ticker": "TINY.NS", "period": "TTM", "net_income": 1000.0, "eps": 0.01, "market_cap": 1e9},
        # Null values -> skipped
        {"ticker": "NULLS.NS", "period": "TTM", "net_income": np.nan, "eps": 5.0, "market_cap": 1e11},
        # Historical non-TTM row -> skipped
        {"ticker": "INFY.NS", "period": "2020-03-31", "net_income": 1e9, "eps": 75.10, "market_cap": 4.403e12},
    ])
    issues = qa._issues_fundamentals(fundamentals, prices)
    assert len(issues) == 1
    assert "INFY.NS" in issues[0]
    assert "92." in issues[0]


def test_empty_yahoo_answer_is_not_stored_over_good_figures(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    monkeypatch.setattr(ingest_fundamentals.yf, "Ticker", lambda _: type("T", (), {"info": {"symbol": "TCS.NS"}})())
    assert ingest_fundamentals.fetch_yfinance_fundamentals("TCS.NS") == []
    assert "keeping the stored figures" in caplog.text
