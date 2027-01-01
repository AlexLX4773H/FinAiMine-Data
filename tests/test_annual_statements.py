"""Tests for etl.ingest_annual_statements."""

from datetime import date, datetime, timezone
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from config import spark_config, store
from config.markets import US
from config.store import KeyRange, SourceState
from etl import ingest_annual_statements as mod
from etl import us_profile


def _stmt(data: dict[str, dict[str, float]]) -> pd.DataFrame:
    """Build a yfinance-style statement DataFrame: rows = line items, cols = Timestamps."""
    cols = {pd.Timestamp(pe): vals for pe, vals in data.items()}
    return pd.DataFrame(cols)


class _FakeData:
    def __init__(self, payload=None, exc=None):
        self._payload = payload
        self._exc = exc

    def get_raw_json(self, url, params=None):
        if self._exc is not None:
            raise self._exc
        return self._payload or {"timeseries": {"result": []}}


class _FakeTicker:
    def __init__(self, income=None, balance=None, cashflow=None, info=None, ts_payload=None, ts_exc=None):
        self.income_stmt = income if income is not None else pd.DataFrame()
        self.balance_sheet = balance if balance is not None else pd.DataFrame()
        self.cashflow = cashflow if cashflow is not None else pd.DataFrame()
        self.info = info if info is not None else {}
        self._data = _FakeData(ts_payload, ts_exc)


def _ts_currency(metric: str, entries: list[tuple[str, str]]) -> dict:
    return {
        "meta": {"type": [metric]},
        metric: [{"asOfDate": d, "currencyCode": c, "reportedValue": {"raw": 1.0}} for d, c in entries],
    }


@pytest.fixture
def cfg(load_settings, tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    s = load_settings({
        "DELTA_WAREHOUSE_PATH": str(tmp_path / "wh"),
        "CONFIG_STORE_PATH": str(tmp_path / "cfg"),
    })
    store.ensure_seeded(env={})
    return s


def test_extract_lines_and_fallbacks():
    inc = _stmt({
        "2026-03-31": {
            "Net Income": 120.0,
            "Operating Revenue": 1000.0,  # no Total Revenue
            "Gross Profit": 450.0,
            "EBIT": 200.0,
            "Operating Income": 180.0,  # must NOT be used when EBIT exists
        },
        "2025-03-31": {
            "Net Income": 100.0,
            "Total Revenue": 950.0,
            "Operating Revenue": 900.0,  # Total Revenue wins when both exist
            "Operating Income": 150.0,  # no EBIT -> must stay null, never borrow Operating Income
        },
    })
    bal = _stmt({
        "2026-03-31": {
            "Total Assets": 2000.0,
            "Long Term Debt": 10.0,
            "Long Term Debt And Capital Lease Obligation": 95.0,  # leases included wins
            "Total Debt": 125.0,
            "Current Assets": 600.0,
            "Current Liabilities": 300.0,
            "Current Debt": 5.0,
            "Current Debt And Capital Lease Obligation": 30.0,  # leases included wins
            "Cash Cash Equivalents And Short Term Investments": 150.0,
            "Cash And Cash Equivalents": 90.0,
            "Net PPE": 500.0,
            "Minority Interest": 12.0,
            "Ordinary Shares Number": 1000.0,
            "Share Issued": 1050.0,
        },
        "2025-03-31": {
            "Total Assets": 1800.0,
            "Long Term Debt": 80.0,  # fallback when lease line absent
            "Current Debt": 20.0,  # fallback when lease line absent
            "Cash And Cash Equivalents": 70.0,  # fallback when combined line absent
            "Share Issued": 999.0,  # must NOT fall back to Share Issued
        },
    })
    cf = _stmt({
        "2026-03-31": {
            "Operating Cash Flow": 210.0,
            "Cash Flow From Continuing Operating Activities": 205.0,
        },
        "2025-03-31": {
            "Cash Flow From Continuing Operating Activities": 175.0,
        },
    })
    ticker = _FakeTicker(
        income=inc, balance=bal, cashflow=cf,
        ts_payload={"timeseries": {"result": [
            _ts_currency("annualNetIncome", [("2026-03-31", "INR"), ("2025-03-31", "INR")]),
        ]}},
    )
    rows = mod.extract_annual_statements("TCS.NS", ticker, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00")
    by_pe = {r["period_end"]: r for r in rows}
    assert set(by_pe) == {"2025-03-31", "2026-03-31"}

    r26 = by_pe["2026-03-31"]
    assert r26["currency"] == "INR"
    assert r26["net_income"] == 120.0
    assert r26["total_revenue"] == 1000.0
    assert r26["gross_profit"] == 450.0
    assert r26["ebit"] == 200.0
    assert r26["total_assets"] == 2000.0
    assert r26["long_term_debt"] == 95.0
    assert r26["total_debt"] == 125.0
    assert r26["current_assets"] == 600.0
    assert r26["current_liabilities"] == 300.0
    assert r26["current_debt"] == 30.0
    assert r26["cash_and_st_investments"] == 150.0
    assert r26["net_ppe"] == 500.0
    assert r26["minority_interest"] == 12.0
    assert r26["shares"] == 1000.0
    assert r26["operating_cash_flow"] == 210.0

    r25 = by_pe["2025-03-31"]
    assert r25["total_revenue"] == 950.0
    assert r25["ebit"] is None
    assert r25["long_term_debt"] == 80.0
    assert r25["current_debt"] == 20.0
    assert r25["cash_and_st_investments"] == 70.0
    assert r25["shares"] is None
    assert r25["operating_cash_flow"] == 175.0


def test_currency_prefers_timeseries_over_info_and_rejects_conflicts():
    # Mirrors HCLTECH.NS: info["financialCurrency"] says USD, statement rows are actually INR.
    hcl = _FakeTicker(
        income=_stmt({"2026-03-31": {"Net Income": 166e9, "Operating Revenue": 1301e9}}),
        balance=_stmt({"2026-03-31": {"Total Assets": 1162e9}}),
        info={"financialCurrency": "USD", "currency": "INR"},
        ts_payload={"timeseries": {"result": [
            _ts_currency("annualNetIncome", [("2026-03-31", "INR")]),
            _ts_currency("annualTotalAssets", [("2026-03-31", "INR")]),
        ]}},
    )
    [row] = mod.extract_annual_statements("HCLTECH.NS", hcl, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00")
    assert row["currency"] == "INR"

    # Disagreement between income and balance sheet currency -> None (never guess).
    mixed = _FakeTicker(
        income=_stmt({"2026-03-31": {"Net Income": 100.0}}),
        balance=_stmt({"2026-03-31": {"Total Assets": 500.0}}),
        info={"financialCurrency": "USD", "currency": "INR"},
        ts_payload={"timeseries": {"result": [
            _ts_currency("annualNetIncome", [("2026-03-31", "USD")]),
            _ts_currency("annualTotalAssets", [("2026-03-31", "INR")]),
        ]}},
    )
    [row] = mod.extract_annual_statements("MIX.NS", mixed, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00")
    assert row["currency"] is None

    # No timeseries -> fall back to info["financialCurrency"]; minor units rejected.
    fb = _FakeTicker(
        income=_stmt({"2026-03-31": {"Net Income": 100.0}}),
        info={"financialCurrency": "USD", "currency": "INR"},
        ts_exc=RuntimeError("unavailable"),
    )
    [row] = mod.extract_annual_statements("INFY.NS", fb, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00")
    assert row["currency"] == "USD"

    minor = _FakeTicker(
        income=_stmt({"2026-03-31": {"Net Income": 100.0}}),
        info={"financialCurrency": "GBX", "currency": "GBX"},
    )
    [row] = mod.extract_annual_statements("UK.NS", minor, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00")
    assert row["currency"] is None

    # Blank financialCurrency: assume INR only for India when quote currency is INR.
    dom = _FakeTicker(
        income=_stmt({"2026-03-31": {"Net Income": 100.0}}),
        info={"currency": "INR"},
    )
    [row] = mod.extract_annual_statements("DOM.NS", dom, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00", is_us=False)
    assert row["currency"] == "INR"
    [row_us] = mod.extract_annual_statements("CCEP", dom, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00", is_us=True)
    assert row_us["currency"] is None


def test_drops_years_without_net_income_or_total_assets():
    # Mirrors NESTLEIND.NS where 2026-03-31 has Gross Profit / EBIT but neither Net Income nor Total Assets.
    t = _FakeTicker(
        income=_stmt({
            "2026-03-31": {"Gross Profit": 124e9, "EBIT": 46e9, "Net Income": np.nan},
            "2025-03-31": {"Net Income": 32e9, "Operating Revenue": 200e9},
            "2022-12-31": {"Net Income": np.nan, "Operating Revenue": 167e9},
        }),
        balance=_stmt({
            "2026-03-31": {"Total Assets": np.nan, "Net PPE": 68e9},
            "2025-03-31": {"Total Assets": 121e9},
            "2022-12-31": {"Total Assets": 89e9},  # kept because Total Assets is present
        }),
        ts_payload={"timeseries": {"result": [
            _ts_currency("annualNetIncome", [("2025-03-31", "INR")]),
            _ts_currency("annualTotalAssets", [("2022-12-31", "INR"), ("2025-03-31", "INR")]),
        ]}},
    )
    rows = mod.extract_annual_statements("NESTLEIND.NS", t, run_id="r1", ingested_at="2027-01-01T00:00:00+00:00")
    assert [r["period_end"] for r in rows] == ["2022-12-31", "2025-03-31"]


def test_plan_tickers_respects_7_days_and_splits():
    today = date(2027, 1, 1)
    state_keys = {
        "FRESH.NS": KeyRange(covered_from=date(2026, 12, 1), last_date=date(2026, 12, 25)),  # exactly 7 days
        "STALE.NS": KeyRange(covered_from=date(2026, 12, 1), last_date=date(2026, 12, 24)),  # 8 days -> ask
        "SPLIT.NS": KeyRange(covered_from=date(2026, 12, 1), last_date=date(2026, 12, 28)),  # split after -> ask
        "OLDSPLIT.NS": KeyRange(covered_from=date(2026, 12, 1), last_date=date(2026, 12, 28)),  # split before -> skip
    }
    latest_splits = {
        "SPLIT.NS": date(2026, 12, 29),
        "OLDSPLIT.NS": date(2026, 12, 27),
    }
    due = mod.tickers_due(
        ["NEW.NS", "FRESH.NS", "STALE.NS", "SPLIT.NS", "OLDSPLIT.NS", "^NSEI"],
        state_keys,
        latest_splits,
        today,
    )
    assert due == ["NEW.NS", "STALE.NS", "SPLIT.NS"]

    # Split on the exact same day as last_asked also triggers a refetch (split might have arrived later that day).
    assert mod.tickers_due(["SPLIT.NS"], state_keys, {"SPLIT.NS": date(2026, 12, 28)}, today) == ["SPLIT.NS"]


def test_empty_or_failed_answer_preserves_existing_and_records_no_data(cfg, monkeypatch):
    now = datetime(2027, 1, 1, 10, 0, tzinfo=timezone.utc)
    # Seed bronze_annual_statements with an existing row for FAIL.NS.
    existing = mod.annual_frame([{
        "ticker": "FAIL.NS",
        "period_end": "2026-03-31",
        "currency": "INR",
        "net_income": 500.0,
        "total_assets": 2500.0,
        "source": "yfinance",
        "_run_id": "old",
        "_ingested_at": "2026-12-01T00:00:00+00:00",
    }])
    spark_config.write_delta_table(existing, cfg.TABLE_PATHS["bronze_annual_statements"], mode="overwrite")

    fake_map = {
        "OK.NS": _FakeTicker(
            income=_stmt({"2026-03-31": {"Net Income": 100.0}}),
            balance=_stmt({"2026-03-31": {"Total Assets": 1000.0}}),
            ts_payload={"timeseries": {"result": [_ts_currency("annualNetIncome", [("2026-03-31", "INR")])]}},
        ),
        "EMPTY.NS": _FakeTicker(),
        "FAIL.NS": "boom",
    }

    def fake_yf_ticker(symbol):
        val = fake_map[symbol]
        if val == "boom":
            raise RuntimeError("network error")
        return val

    monkeypatch.setattr(mod.yf, "Ticker", fake_yf_ticker)
    df = mod.run_ingest_annual_statements(tickers=["OK.NS", "EMPTY.NS", "FAIL.NS", "^NSEI"], run_id="r1", now=now)
    assert set(df["ticker"]) == {"OK.NS"}

    stored = spark_config.read_delta_table(cfg.TABLE_PATHS["bronze_annual_statements"])
    assert set(zip(stored["ticker"], stored["period_end"])) == {("OK.NS", "2026-03-31"), ("FAIL.NS", "2026-03-31")}
    fail_row = stored[stored["ticker"] == "FAIL.NS"].iloc[0]
    assert fail_row["net_income"] == 500.0 and fail_row["total_assets"] == 2500.0

    st = store.load_state("annual_statements")
    assert st.last_attempt.no_data == ["EMPTY.NS", "FAIL.NS"]
    assert "OK.NS" in st.keys and st.keys["OK.NS"].last_date == date(2027, 1, 1)
    assert "EMPTY.NS" not in st.keys and "FAIL.NS" not in st.keys


def test_uses_at_most_4_threads_via_run_yf_batch(cfg, monkeypatch):
    seen = {}
    real = us_profile.run_yf_batch

    def spy(tickers, fetch_one, **kwargs):
        seen["max_workers"] = kwargs.get("max_workers")
        return real(tickers, fetch_one, **kwargs)

    monkeypatch.setattr(mod, "run_yf_batch", spy)
    monkeypatch.setattr(mod.yf, "Ticker", lambda sym: _FakeTicker())
    mod.run_ingest_annual_statements(tickers=["A.NS", "B.NS", "C.NS", "D.NS", "E.NS"], run_id="r1",
                                     now=datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert seen["max_workers"] == 4


def test_follows_fundamentals_switch(cfg, monkeypatch):
    text, tag = store.read_text("ingestion")
    updated = text.replace('"fundamentals": {\n      "enabled": true', '"fundamentals": {\n      "enabled": false')
    assert updated != text
    store.save_text("ingestion", updated, if_match=tag, who="test")
    monkeypatch.setattr(mod.yf, "Ticker", lambda sym: pytest.fail("must not call Yahoo when switched off"))
    df = mod.run_ingest_annual_statements(tickers=["TCS.NS"], run_id="r1")
    assert df.empty


def test_upsert_replaces_existing_period_and_us_isolation(load_settings, tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    s = load_settings({
        "MARKET": "US",
        "DELTA_WAREHOUSE_PATH": str(tmp_path / "wh"),
        "CONFIG_STORE_PATH": str(tmp_path / "cfg"),
    })
    store.ensure_seeded(market=US)
    now = datetime(2027, 1, 1, 15, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(mod.yf, "Ticker", lambda sym: _FakeTicker(
        income=_stmt({"2026-09-30": {"Net Income": 100.0}}),
        balance=_stmt({"2026-09-30": {"Total Assets": 500.0}}),
        ts_payload={"timeseries": {"result": [_ts_currency("annualNetIncome", [("2026-09-30", "USD")])]}},
    ))
    mod.run_ingest_annual_statements(tickers=["AAPL"], run_id="r1", now=now)
    assert store.has_state("annual_statements", market=US)
    assert not store.has_state("annual_statements") if s.MARKET != "US" else True
    assert "us_bronze" in s.TABLE_PATHS["bronze_annual_statements"]

    # Force re-run after 8 days with updated restated net_income.
    monkeypatch.setattr(mod.yf, "Ticker", lambda sym: _FakeTicker(
        income=_stmt({"2026-09-30": {"Net Income": 110.0}}),
        balance=_stmt({"2026-09-30": {"Total Assets": 500.0}}),
        ts_payload={"timeseries": {"result": [_ts_currency("annualNetIncome", [("2026-09-30", "USD")])]}},
    ))
    mod.run_ingest_annual_statements(tickers=["AAPL"], run_id="r2", now=datetime(2027, 1, 10, 15, 0, tzinfo=timezone.utc))
    stored = spark_config.read_delta_table(s.TABLE_PATHS["bronze_annual_statements"])
    assert len(stored) == 1
    assert stored.iloc[0]["net_income"] == 110.0
    assert stored.iloc[0]["currency"] == "USD"


def test_main_enforces_market(monkeypatch):
    monkeypatch.setattr(mod.settings, "MARKET", "IN")
    with pytest.raises(SystemExit) as exc:
        mod.main(["--market", "US"])
    assert exc.value.code == 2
