"""A missing end-of-day close must not silently become a flat session."""

import datetime
from types import SimpleNamespace

import pandas as pd
import pytest

from etl import ingest_prices, transform_silver
from etl.qa import _issues_prices


def test_exchange_close_requires_exact_symbol_date_series_and_range(monkeypatch):
    prices = pd.DataFrame([
        ("A.NS", "2026-12-21", 100.0),
        ("A.NS", "2026-12-22", None),
        ("B.NS", "2026-12-22", 99.0),
        ("C.BO", "2026-12-22", None),
        ("D.NS", "2026-12-22", None),
        ("E.NS", "2026-12-22", None),
        ("F.NS", "2026-12-22", None),
    ], columns=["ticker", "date", "close"])
    prices = prices.assign(source="yfinance", low=90., high=101.999998, adj_close=prices.close)
    bhav = pd.DataFrame([
        ("A", "EQ", "2026-12-22", 102.),
        ("B", "EQ", "2026-12-22", 102.),
        ("C", "EQ", "2026-12-22", 102.),
        ("D", "EQ", "2026-12-21", 102.),
        ("E", "BE", "2026-12-22", 102.),
        ("F", "EQ", "2026-12-22", 104.),
    ], columns=["symbol", "series", "bhav_date", "close"])
    tables = iter([prices, bhav])
    monkeypatch.setattr(transform_silver, "read_delta_table", lambda *_, **__: next(tables))
    monkeypatch.setattr(transform_silver, "write_delta_table", lambda *args, **kw: None)
    result = transform_silver.transform_silver_prices()
    latest = result[result.date == "2026-12-22"].set_index("ticker")
    assert latest.loc["A.NS", "close"] == latest.loc["A.NS", "high"] == 102
    assert latest.loc["A.NS", "close_source"] == "nse_bhavcopy"
    assert latest.loc["A.NS", "daily_return"] == pytest.approx(.02)
    assert pd.isna(latest.loc["A.NS", "adj_close"])
    assert latest.loc["B.NS", "close"] == 99
    assert latest.close.isna().sum() == 4
    assert _issues_prices(result, "silver") == ["silver: 4 missing closes (4 on latest session 2026-12-22)"]


def test_official_index_file_requires_matching_date_and_index(monkeypatch):
    response = SimpleNamespace(raise_for_status=lambda: None, content=(
        b"Index Name,Index Date,Closing Index Value\n"
        b"Nifty Next 50,22-12-2026,12345\nNifty 50,22-12-2026,25465.2\n"
    ))
    monkeypatch.setattr(ingest_prices.requests, "get", lambda *a, **kw: response)
    assert ingest_prices._nifty_close(datetime.date(2026, 12, 22)) == 25465.2
    assert ingest_prices._nifty_close(datetime.date(2026, 12, 21)) is None
    monkeypatch.setattr(ingest_prices.yf, "download", lambda **kw: pd.DataFrame({
        "Date": pd.to_datetime(["2026-12-22"]), "High": [25610.], "Low": [25247.], "Close": [None],
    }))
    row = ingest_prices.fetch_yfinance_prices(["^NSEI"]).iloc[0]
    assert row.close == 25465.2 and row.close_source == "nse_indices"
    assert pd.isna(row.adj_close)


def test_qa_lists_absent_and_stale_tickers(monkeypatch):
    from etl import qa

    prices = pd.DataFrame({"ticker": ["OLD.NS", "OK.NS"], "date": ["2026-12-21", "2026-12-22"],
                           "close": [100., 200.]})
    monkeypatch.setattr(qa.store, "tracked_tickers", lambda: ["ABSENT.NS", "OLD.NS", "OK.NS"])
    monkeypatch.setattr(qa, "read_delta_table", lambda *_, **__: prices)
    assert qa._run_qa() == [
        "gold_stock_features: 2 tracked tickers without a row on 2026-12-22: ABSENT.NS, OLD.NS"
    ]
