"""After a dividend India's stored adj_close is corrected for all earlier days, and nothing else changes."""

from datetime import date, datetime, time, timezone
import logging

import numpy as np
import pandas as pd
import pytest

from config import spark_config, store
from config.markets import IN
from config.store import KeyRange, SourceState
from etl import ingest_prices, run_state, transform_silver

DAYS = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07", "2026-12-08", "2026-12-09"]
TODAY = date(2026, 12, 9)


@pytest.fixture
def bronze(load_settings, tmp_path, monkeypatch):
    # tmp_path is local to this process, so a Spark cluster (DELTA_ENGINE=spark in the image) can't use it.
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    paths = dict(load_settings({}).TABLE_PATHS)
    monkeypatch.setattr(ingest_prices, "TABLE_PATHS", paths)
    monkeypatch.setattr(transform_silver, "TABLE_PATHS", paths)
    monkeypatch.setattr(run_state, "market_today", lambda market=None: TODAY)
    monkeypatch.setattr(ingest_prices, "_now_utc",
                        lambda: datetime.combine(TODAY, time(16, 0), tzinfo=IN.tz).astimezone(timezone.utc))
    store.ensure_seeded(env={})
    return paths["bronze_prices"]


def _rows(ticker, closes, adj, dividends=None, splits=None, days=DAYS):
    n = len(days)
    return pd.DataFrame({
        "ticker": ticker, "date": days, "open": closes, "high": closes, "low": closes, "close": closes,
        "adj_close": adj, "volume": 10.0, "dividends": dividends or [0.0] * n, "stock_splits": splits or [0.0] * n,
        "close_source": "yfinance", "source": "yfinance", "_run_id": "old", "_ingested_at": "2026-12-08T11:00:00+00:00",
    })


def _store(path, *frames):
    spark_config.write_delta_table(pd.concat(frames, ignore_index=True), path, mode="overwrite", partition_by=["ticker"])


def _load(path, ticker):
    df = spark_config.read_delta_table(path)
    return df[df["ticker"] == ticker].sort_values("date").reset_index(drop=True)


def _yahoo(monkeypatch, *answers):
    """yf.download stand-in: ``answers`` in turn, each {ticker: (closes, adj, dividends)} over DAYS."""
    calls, left = [], list(answers)

    def download(tickers, start=None, end=None, period=None, **kw):
        calls.append((sorted(tickers), start, end))
        answer = left.pop(0)
        columns = {}
        for ticker, (closes, adj, dividends) in answer.items():
            columns |= {(ticker, f): closes for f in ("Open", "High", "Low", "Close")}
            columns |= {(ticker, "Adj Close"): adj, (ticker, "Volume"): [10.0] * len(DAYS),
                        (ticker, "Dividends"): dividends, (ticker, "Stock Splits"): [0.0] * len(DAYS)}
        frame = pd.DataFrame(columns, index=pd.DatetimeIndex(DAYS, name="Date"))
        return frame[(frame.index >= start) & (frame.index < end)] if len(frame) else frame

    monkeypatch.setattr(ingest_prices.yf, "download", download)
    return calls


PAID = [0.0] * 5 + [2.0, 0.0]               # 2 rupees on 8 Dec, after a close of 100
STALE = [100.0] * 3 + [98.0] * 2 + [100.0] * 2  # only the last days came on the new scale
RIGHT = [98.0] * 5 + [100.0] * 2
RETURNS = [0.0] * 4 + [100 / 98 - 1, 0.0]  # with the dividend, the stock did gain on 8 Dec


def test_a_dividend_corrects_only_adj_close(bronze, monkeypatch):
    _store(bronze, _rows("IOC.NS", [100.0] * 7, STALE, PAID), _rows("TCS.NS", [50.0] * 7, [50.0] * 7))
    before, other = _load(bronze, "IOC.NS"), _load(bronze, "TCS.NS")
    calls = _yahoo(monkeypatch, {"IOC.NS": ([100.0] * 7, RIGHT, PAID)})
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS", "TCS.NS"], TODAY) == ["IOC.NS"]
    assert calls == [(["IOC.NS"], "2026-12-01", "2026-12-10")]
    after = _load(bronze, "IOC.NS")
    assert after["adj_close"].tolist() == pytest.approx(RIGHT)
    pd.testing.assert_frame_equal(after.drop(columns="adj_close"), before.drop(columns="adj_close"))
    pd.testing.assert_frame_equal(_load(bronze, "TCS.NS"), other)
    silver = transform_silver.transform_silver_prices()
    assert silver.loc[silver["ticker"] == "IOC.NS", "daily_return"].dropna().tolist() == pytest.approx(RETURNS)


def test_a_daily_run_corrects_the_days_before_its_window(bronze, monkeypatch):
    _store(bronze, _rows("IOC.NS", [100.0] * 5, [100.0] * 5, days=DAYS[:5]))
    key = KeyRange(covered_from=date(2016, 12, 9), last_date=date(2026, 12, 7))
    store.save_state("prices", SourceState(source="prices", keys={"IOC.NS": key}))
    full = {"IOC.NS": ([100.0] * 7, RIGHT, PAID)}
    calls = _yahoo(monkeypatch, full, full)
    ingest_prices.run_ingest_prices(["IOC.NS"])
    assert [c[1:] for c in calls] == [("2026-12-02", "2026-12-10"), ("2026-12-01", "2026-12-10")]
    after = _load(bronze, "IOC.NS")
    assert after["date"].tolist() == DAYS and after["adj_close"].tolist() == pytest.approx(RIGHT)
    assert store.load_state("prices").keys["IOC.NS"].last_date == TODAY


@pytest.mark.parametrize("answer", [
    {},                                                                         # refused or empty
    {"IOC.NS": ([100.0] * 7, STALE, PAID)},                                     # Yahoo hasn't rescaled yet
    {"IOC.NS": ([np.nan] + [100.0] * 6, [np.nan] + RIGHT[1:], PAID)},           # a stored day is missing
    {"IOC.NS": ([100.0] * 7, [98.0, np.nan] + RIGHT[2:], PAID)},                # no adjusted close for one day
])
def test_an_unusable_answer_changes_nothing_and_is_retried(bronze, monkeypatch, caplog, answer):
    _store(bronze, _rows("IOC.NS", [100.0] * 7, STALE, PAID))
    before = _load(bronze, "IOC.NS")
    _yahoo(monkeypatch, answer, {"IOC.NS": ([100.0] * 7, RIGHT, PAID)})
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == []
    pd.testing.assert_frame_equal(_load(bronze, "IOC.NS"), before)
    assert any("IOC.NS" in r.message for r in caplog.records if r.levelno == logging.WARNING)
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == ["IOC.NS"]
    assert _load(bronze, "IOC.NS")["adj_close"].tolist() == pytest.approx(RIGHT)


def test_rows_from_before_a_split_keep_their_scale(bronze, monkeypatch):
    """Bronze keeps closes from before a 2:1 split on the old scale; Silver repairs close and adj_close there."""
    closes, splits = [200.0, 200.0, 100.0, 100.0, 100.0, 100.0, 100.0], [0.0, 0.0, 2.0] + [0.0] * 4
    _store(bronze, _rows("IOC.NS", closes, [200.0, 200.0, 100.0, 98.0, 98.0, 100.0, 100.0], PAID, splits))
    _yahoo(monkeypatch, {"IOC.NS": ([100.0] * 7, RIGHT, PAID)})
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == ["IOC.NS"]
    after = _load(bronze, "IOC.NS")
    assert after["close"].tolist() == closes and after["stock_splits"].tolist() == splits
    assert after["adj_close"].tolist() == pytest.approx([196.0, 196.0] + RIGHT[2:])
    silver = transform_silver.transform_silver_prices().sort_values("date")
    assert silver["close"].tolist() == pytest.approx([100.0] * 7)
    assert silver["adj_close"].tolist() == pytest.approx(RIGHT)
    assert silver["daily_return"].dropna().tolist() == pytest.approx(RETURNS)


def test_days_without_a_close_and_splits_ask_for_nothing(bronze, monkeypatch):
    gap = [100.0, 100.0, np.nan, 100.0, 100.0, 100.0, 100.0]
    _store(bronze, _rows("IOC.NS", gap, [98.0, 98.0, np.nan, 98.0, 98.0, 100.0, 100.0], PAID),
           _rows("TCS.NS", [200.0, 200.0] + [100.0] * 5, [200.0, 200.0] + [100.0] * 5, splits=[0.0, 0.0, 2.0] + [0.0] * 4))
    assert _yahoo(monkeypatch) == [] and ingest_prices.refresh_adjusted_closes(["IOC.NS", "TCS.NS"], TODAY) == []


def test_only_the_stocks_of_the_run_are_corrected(bronze, monkeypatch):
    _store(bronze, _rows("IOC.NS", [100.0] * 7, STALE, PAID))
    assert _yahoo(monkeypatch) == [] and ingest_prices.refresh_adjusted_closes(["TCS.NS"], TODAY) == []


def _bhavcopy(paths_bronze, day, close):
    path = paths_bronze.replace("prices", "bhavcopy")
    spark_config.write_delta_table(pd.DataFrame({
        "symbol": ["IOC"], "bhav_date": [day], "series": ["EQ"], "close": [close],
        "delivery_qty": [1.0], "delivery_pct": [50.0]}), path, mode="overwrite")


def test_a_close_from_the_nse_file_before_a_dividend_gives_no_false_return(bronze, monkeypatch):
    """Silver takes a missing close from the NSE file. It has no adj_close, so it needs the one of its neighbours."""
    gap = [100.0, np.nan] + [100.0] * 5
    rows = _rows("IOC.NS", gap, [100.0, np.nan] + STALE[2:], PAID)
    rows.loc[1, ["low", "high"]] = [99.0, 101.0]
    _store(bronze, rows)
    _bhavcopy(bronze, DAYS[1], 100.0)
    _yahoo(monkeypatch, {"IOC.NS": ([100.0] * 7, RIGHT, PAID)})
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == ["IOC.NS"]
    silver = transform_silver.transform_silver_prices().sort_values("date")
    assert silver["close"].tolist() == [100.0] * 7 and silver["close_source"].tolist()[1] == "nse_bhavcopy"
    assert silver["daily_return"].dropna().tolist() == pytest.approx(RETURNS)
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == []


@pytest.mark.parametrize("unpriced", [4, 5, 6])
def test_nse_closes_around_the_dividend_day(bronze, unpriced):
    closes, adj = [100.0] * 7, list(RIGHT)
    closes[unpriced] = adj[unpriced] = np.nan
    rows = _rows("IOC.NS", closes, adj, PAID)
    rows.loc[unpriced, ["low", "high"]] = [99.0, 101.0]
    _store(bronze, rows)
    _bhavcopy(bronze, DAYS[unpriced], 100.0)
    silver = transform_silver.transform_silver_prices().sort_values("date")
    assert silver["daily_return"].dropna().tolist() == pytest.approx(RETURNS)


def test_a_dividend_on_a_day_without_a_close_is_still_counted(bronze, monkeypatch):
    gap = [100.0] * 5 + [np.nan, 100.0]
    _store(bronze, _rows("IOC.NS", gap, [98.0] * 5 + [np.nan, 100.0], PAID))
    assert _yahoo(monkeypatch) == [] and ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == []


def test_a_dividend_where_the_old_split_scale_ends_blocks_nothing(bronze, monkeypatch):
    """1 Dec is on the scale from before a split of 4 Dec; the 2 rupees of 2 Dec are in new units."""
    paid = [0.0, 2.0, 0.0, 0.0, 0.0, 2.0, 0.0]
    closes, splits = [200.0] + [100.0] * 6, [0.0, 0.0, 0.0, 2.0, 0.0, 0.0, 0.0]
    right = [98.0 * 0.98] + [98.0] * 4 + [100.0] * 2
    _store(bronze, _rows("IOC.NS", closes, [196.0, 100.0, 100.0, 98.0, 98.0, 100.0, 100.0], paid, splits))
    _yahoo(monkeypatch, {"IOC.NS": ([100.0] * 7, right, paid)})
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == ["IOC.NS"]
    assert _load(bronze, "IOC.NS")["adj_close"].tolist() == pytest.approx([2 * right[0]] + right[1:])
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == []


def test_rows_of_another_source_are_left_alone(bronze, monkeypatch):
    other = _rows("IOC.NS", [101.0], [90.0], days=DAYS[:1]).assign(source="other")
    _store(bronze, _rows("IOC.NS", [100.0] * 7, STALE, PAID), other)
    _yahoo(monkeypatch, {"IOC.NS": ([100.0] * 7, RIGHT, PAID)})
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == ["IOC.NS"]
    after = _load(bronze, "IOC.NS")
    assert len(after) == 8 and after.loc[after["source"] == "other", "adj_close"].tolist() == [90.0]


def test_a_failed_refresh_does_not_fail_the_price_job(bronze, monkeypatch, caplog):
    def refuse(*args):
        raise RuntimeError("no answer")

    _yahoo(monkeypatch, {"IOC.NS": ([100.0] * 7, RIGHT, PAID)})
    monkeypatch.setattr(ingest_prices, "refresh_adjusted_closes", refuse)
    ingest_prices.run_ingest_prices(["IOC.NS"])
    assert len(_load(bronze, "IOC.NS")) == 7 and store.load_state("prices").keys["IOC.NS"].last_date == TODAY
    assert any("adjusted closes" in r.message and r.levelno == logging.ERROR for r in caplog.records)


def test_a_missing_adjusted_close_before_a_large_dividend_overwrites_nothing(bronze, monkeypatch):
    """20 rupees on 2 Dec look like a split to the check of the stored rows, so the fresh answer is checked by itself."""
    closes, paid = [100.0] + [80.0] * 6, [0.0, 20.0, 0.0, 0.0, 0.0, 2.0, 0.0]
    _store(bronze, _rows("IOC.NS", closes, [80.0, 80.0, 80.0, 78.0, 78.0, 80.0, 80.0], paid))
    before, right = _load(bronze, "IOC.NS"), [78.0] * 5 + [80.0] * 2
    _yahoo(monkeypatch, {"IOC.NS": (closes, [np.nan] + right[1:], paid)}, {"IOC.NS": (closes, right, paid)})
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == []
    pd.testing.assert_frame_equal(_load(bronze, "IOC.NS"), before)
    assert ingest_prices.refresh_adjusted_closes(["IOC.NS"], TODAY) == ["IOC.NS"]
    assert _load(bronze, "IOC.NS")["adj_close"].tolist() == pytest.approx(right)


def _with_nse_close(bronze, closes, adj, paid, splits=None, at=1):
    rows = _rows("IOC.NS", closes, adj, paid, splits)
    price = closes[at]
    rows.loc[at, ["low", "high"]] = [price - 1, price + 1]
    rows.loc[at, ["close", "adj_close"]] = np.nan
    _store(bronze, rows)
    _bhavcopy(bronze, DAYS[at], price)
    return transform_silver.transform_silver_prices().sort_values("date")["daily_return"].dropna().tolist()


def test_an_nse_close_with_a_dividend_from_before_a_split(bronze):
    """300 to 100 is a 3:1 split on 4 Dec; the 6 rupees of 3 Dec are in the units from before it."""
    returns = _with_nse_close(bronze, [300.0] * 3 + [100.0] * 4, [294.0, 294.0, 300.0] + [100.0] * 4,
                              [0.0, 0.0, 6.0] + [0.0] * 4, [0.0] * 3 + [3.0] + [0.0] * 3)
    assert returns == pytest.approx([0.0, 300 / 294 - 1, 0.0, 0.0, 0.0, 0.0])


@pytest.mark.parametrize("paid", [100.0, 110.0])
def test_a_dividend_as_large_as_the_close_never_makes_a_price_of_zero(bronze, paid, caplog):
    returns = _with_nse_close(bronze, [100.0] * 7, [100.0] * 7, [0.0, 0.0, paid] + [0.0] * 4)
    assert returns == pytest.approx([0.0] * 6)
    assert any("can't be right" in r.message for r in caplog.records)
