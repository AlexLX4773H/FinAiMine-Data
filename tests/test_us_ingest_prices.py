"""Tests for US daily price ingestion in batches with throttling survival (Task 6b).

No network calls: yf.download is mocked with recorded/synthetic frames.
"""

from datetime import date, datetime, time, timedelta, timezone
import logging

import numpy as np
import pandas as pd
import pytest

from config import settings, spark_config, store
from config.markets import IN, US
from config.spark_config import read_delta_table
from config.store import KeyRange, SourceState
from etl import ingest_intraday, ingest_prices, run_state

FIELDS = ["Open", "High", "Low", "Close", "Adj Close", "Volume", "Dividends", "Stock Splits"]
TODAY = date(2026, 12, 29)  # Tuesday, standard time in New York (EST, UTC-5)


def _utc(y, m, d, hh, mm, ss=0):
    return datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc)


def _make_yf_frame(tickers, days, *, missing=(), close_val=100.0):
    """Build a yfinance-shaped MultiIndex frame for the requested tickers and dates."""
    cols = pd.MultiIndex.from_product([tickers, FIELDS])
    frame = pd.DataFrame(np.nan, index=pd.DatetimeIndex(days, name="Date"), columns=cols)
    missing_set = set(missing)
    for t in tickers:
        if t in missing_set:
            continue
        frame[(t, "Open")] = close_val * 0.99
        frame[(t, "High")] = close_val * 1.01
        frame[(t, "Low")] = close_val * 0.98
        frame[(t, "Close")] = close_val
        frame[(t, "Adj Close")] = close_val
        frame[(t, "Volume")] = 1000.0
        frame[(t, "Dividends")] = 0.0
        frame[(t, "Stock Splits")] = 0.0
    return frame


def _configure_market(load_settings, tmp_path, monkeypatch, market_id: str, now_utc: datetime):
    profile = IN if market_id == "IN" else US
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    s = load_settings({"MARKET": market_id, "CONFIG_STORE_PATH": str(tmp_path / "cfg")})
    monkeypatch.setattr(settings, "MARKET", profile.id)
    monkeypatch.setattr(settings, "MARKET_PROFILE", profile)
    monkeypatch.setattr(settings, "CURRENCY", profile.currency)
    monkeypatch.setattr(ingest_prices, "TABLE_PATHS", dict(s.TABLE_PATHS))
    monkeypatch.setattr(run_state, "market_today", lambda market=None: now_utc.astimezone(profile.tz).date())
    monkeypatch.setattr(ingest_prices, "_now_utc", lambda: now_utc)
    store.ensure_seeded(env={})
    return s


@pytest.fixture
def in_env(load_settings, tmp_path, monkeypatch):
    # 16:00 IST (after 15:45 IST finality) on TODAY
    now = datetime.combine(TODAY, time(16, 0), tzinfo=IN.tz).astimezone(timezone.utc)
    return _configure_market(load_settings, tmp_path, monkeypatch, "IN", now)


@pytest.fixture
def us_env(load_settings, tmp_path, monkeypatch):
    # 16:30 EST (after 16:15 EST finality) on TODAY
    now = datetime.combine(TODAY, time(16, 30), tzinfo=US.tz).astimezone(timezone.utc)
    return _configure_market(load_settings, tmp_path, monkeypatch, "US", now)


@pytest.fixture
def upserts(monkeypatch):
    calls = []

    def fake_upsert(df, path, **kw):
        calls.append({"df": df.copy(), "path": path, "kw": dict(kw)})

    monkeypatch.setattr(ingest_prices, "upsert_delta_table", fake_upsert)
    return calls


# ------------------------------------------------------------------ India pin (must pass before edits)
def test_india_single_call_per_window_single_upsert_and_same_state(in_env, monkeypatch, upserts):
    """Pin India's exact behavior: no batching at 50, one yf.download per window, one upsert total."""
    tickers = [f"IND{i:02d}.NS" for i in range(59)] + ["^NSEI"]
    known_old = KeyRange(covered_from=date(2021, 12, 29), last_date=date(2026, 12, 20))
    store.save_state("prices", SourceState(source="prices", keys={"IND00.NS": known_old}))

    calls = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        calls.append({
            "tickers": list(tickers),
            "period": period,
            "start": start,
            "end": end,
            "actions": kw.get("actions"),
            "group_by": kw.get("group_by"),
            "auto_adjust": kw.get("auto_adjust"),
            "threads": kw.get("threads"),
            "progress": kw.get("progress"),
        })
        days = [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)]
        return _make_yf_frame(list(tickers), days)

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.run_ingest_prices(tickers=tickers, run_id="r-in")

    # 3 windows: IND00.NS gap, 59 new tickers (all in one call, NOT split at 50!), IND00.NS forward
    assert len(calls) == 3
    by_size = sorted((len(c["tickers"]), c["start"], c["end"]) for c in calls)
    assert by_size == [
        (1, "2016-12-29", "2021-12-29"),
        (1, "2026-12-15", "2026-12-30"),
        (59, "2016-12-29", "2026-12-30"),
    ]
    assert all(c["actions"] is True and c["group_by"] == "ticker" and c["auto_adjust"] is False for c in calls)
    # Exactly ONE upsert call for all windows combined.
    assert len(upserts) == 1
    assert upserts[0]["kw"]["key_cols"] == ["ticker", "date", "source"]
    assert upserts[0]["kw"]["partition_by"] == ["ticker"]
    assert len(df) == len(upserts[0]["df"]) == 122  # 59*2 + 1*2 + 1*2
    st = store.load_state("prices")
    assert st.keys["IND00.NS"] == KeyRange(covered_from=date(2016, 12, 29), last_date=TODAY)
    assert st.keys["^NSEI"] == KeyRange(covered_from=date(2016, 12, 29), last_date=TODAY)
    assert st.last_attempt.no_data == []


# ------------------------------------------------------------------ US tests
def test_us_batches_of_50_with_index_first_and_immediate_upserts(us_env, monkeypatch, upserts):
    tickers = [f"S{i:03d}" for i in range(103)] + ["BRK-B", "^GSPC"]
    calls = []
    sleeps = []
    save_calls = []
    orig_save = store.save_state

    def tracking_save(source, st):
        save_calls.append(source)
        return orig_save(source, st)

    monkeypatch.setattr(store, "save_state", tracking_save)

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        tlist = list(tickers)
        calls.append({"tickers": tlist, "start": start, "end": end})
        days = [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)]
        return _make_yf_frame(tlist, days)

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.run_ingest_prices(tickers=tickers, run_id="r-us", sleep_fn=sleeps.append)

    assert [len(c["tickers"]) for c in calls] == [50, 50, 5]
    assert calls[0]["tickers"][0] == "^GSPC"
    assert any("BRK-B" in c["tickers"] for c in calls)
    assert "BRK-B" in set(df["ticker"])
    assert sleeps == [1.0, 1.0]
    # Upserted per batch immediately, state saved ONCE at the end.
    assert [len(u["df"]) for u in upserts] == [100, 100, 10]
    assert save_calls == ["prices"]
    st = store.load_state("prices")
    assert len(st.keys) == 105
    assert st.keys["BRK-B"] == KeyRange(covered_from=date(2016, 12, 29), last_date=TODAY)
    assert st.keys["^GSPC"] == KeyRange(covered_from=date(2016, 12, 29), last_date=TODAY)
    assert st.last_attempt.no_data == []
    assert st.last_success.rows == 210


def test_us_empty_batch_retries_then_stops_keeping_loaded(us_env, monkeypatch, upserts, caplog):
    tickers = ["^GSPC"] + [f"S{i:03d}" for i in range(119)]
    old_range = KeyRange(covered_from=date(2020, 1, 2), last_date=date(2025, 6, 1))
    # Pre-populate state for a ticker in batch 2 and batch 3 to ensure they keep old dates.
    ordered = ["^GSPC"] + sorted(t for t in tickers if t != "^GSPC")
    b2_sample, b3_sample = ordered[50], ordered[105]
    store.save_state("prices", SourceState(source="prices", keys={b2_sample: old_range, b3_sample: old_range}))

    # Make all tickers share one window by setting backfill=True.
    calls = []
    sleeps = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        tlist = list(tickers)
        calls.append(tlist)
        if len(calls) == 1:
            return _make_yf_frame(tlist, [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)])
        return pd.DataFrame()  # stays empty on initial call and every retry

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    with caplog.at_level(logging.WARNING):
        df = ingest_prices.run_ingest_prices(tickers=tickers, run_id="r-empty", backfill=True, sleep_fn=sleeps.append)

    # 1 good batch + 1 empty batch + len(RATE_LIMIT_WAITS_S) retries; batch 3 never attempted. After each empty
    # answer the index is asked for, and it is empty too: Yahoo is refusing.
    waits = len(ingest_intraday.RATE_LIMIT_WAITS_S)
    assert [len(c) for c in calls] == [50] + [50, 1] * (1 + waits)
    assert calls[2] == ["^GSPC"]
    assert sleeps == [1.0, *ingest_intraday.RATE_LIMIT_WAITS_S]
    assert len(upserts) == 1
    assert set(df["ticker"]) == set(ordered[:50])
    st = store.load_state("prices")
    assert st.keys["^GSPC"] == KeyRange(covered_from=date(2016, 12, 29), last_date=TODAY)
    assert st.keys[b2_sample] == old_range
    assert st.keys[b3_sample] == old_range
    assert st.last_attempt.status == "succeeded"
    assert st.last_success.rows == 100
    assert "70" in caplog.text


def test_us_empty_batch_recovers_on_retry(us_env, monkeypatch, upserts):
    tickers = ["^GSPC"] + [f"S{i:03d}" for i in range(104)]
    calls = []
    sleeps = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        tlist = list(tickers)
        calls.append(tlist)
        if len(calls) in (2, 3):  # the batch, then the index
            return pd.DataFrame()
        return _make_yf_frame(tlist, [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.run_ingest_prices(tickers=tickers, run_id="r-recover", sleep_fn=sleeps.append)

    assert [len(c) for c in calls] == [50, 50, 1, 50, 5]
    assert sleeps == [1.0, ingest_intraday.RATE_LIMIT_WAITS_S[0], 1.0]
    assert [len(u["df"]) for u in upserts] == [100, 100, 10]
    assert len(df) == 210
    assert len(store.load_state("prices").keys) == 105


def test_us_rate_limit_exception_retries_then_stops(us_env, monkeypatch, upserts, caplog):
    class YFRateLimitError(Exception):
        pass

    tickers = ["^GSPC"] + [f"S{i:03d}" for i in range(109)]
    calls = []
    sleeps = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        tlist = list(tickers)
        calls.append(tlist)
        if len(calls) >= 2:
            raise YFRateLimitError("Too Many Requests")
        return _make_yf_frame(tlist, [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    with caplog.at_level(logging.WARNING):
        df = ingest_prices.run_ingest_prices(tickers=tickers, run_id="r-429", sleep_fn=sleeps.append)

    assert len(calls) == 1 + 1 + len(ingest_intraday.RATE_LIMIT_WAITS_S)
    assert sleeps == [1.0, *ingest_intraday.RATE_LIMIT_WAITS_S]
    assert len(upserts) == 1
    assert len(df) == 100
    st = store.load_state("prices")
    assert len(st.keys) == 50
    assert "60" in caplog.text


def test_us_non_rate_limit_exception_skips_batch_and_continues(us_env, monkeypatch, upserts):
    tickers = ["^GSPC"] + [f"S{i:03d}" for i in range(109)]
    ordered = ["^GSPC"] + sorted(t for t in tickers if t != "^GSPC")
    b2_old = KeyRange(covered_from=date(2022, 1, 3), last_date=date(2025, 1, 3))
    store.save_state("prices", SourceState(source="prices", keys={ordered[55]: b2_old}))

    calls = []
    sleeps = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        tlist = list(tickers)
        calls.append(tlist)
        if len(calls) == 2:
            raise RuntimeError("transient connection reset")
        return _make_yf_frame(tlist, [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.run_ingest_prices(tickers=tickers, run_id="r-err", backfill=True, sleep_fn=sleeps.append)

    assert [len(c) for c in calls] == [50, 50, 10]
    assert sleeps == [1.0, 1.0]
    assert [len(u["df"]) for u in upserts] == [100, 20]
    loaded_tickers = set(df["ticker"])
    assert set(ordered[:50]).issubset(loaded_tickers)
    assert set(ordered[100:]).issubset(loaded_tickers)
    assert loaded_tickers.isdisjoint(ordered[50:100])
    st = store.load_state("prices")
    assert st.keys[ordered[55]] == b2_old
    assert st.keys["^GSPC"].last_date == TODAY
    assert st.keys[ordered[100]].last_date == TODAY


def test_us_single_ticker_empty_not_treated_as_throttling(us_env, monkeypatch, upserts):
    old = KeyRange(covered_from=date(2022, 1, 3), last_date=date(2025, 1, 3))
    store.save_state("prices", SourceState(source="prices", keys={"GONE": old}))
    sleeps = []
    calls = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        calls.append(list(tickers))
        return pd.DataFrame()

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.run_ingest_prices(tickers=["GONE"], run_id="r-single-empty", backfill=True,
                                         sleep_fn=sleeps.append)
    assert df.empty and upserts == []
    assert len(calls) == 1 and sleeps == []
    st = store.load_state("prices")
    assert st.keys["GONE"] == old
    assert st.last_attempt.no_data == ["GONE"]
    assert st.last_success.rows == 0


def test_us_missing_tickers_retried_together_after_last_batch(us_env, monkeypatch, upserts):
    tickers = ["^GSPC"] + [f"S{i:03d}" for i in range(59)]
    ordered = ["^GSPC"] + sorted(t for t in tickers if t != "^GSPC")
    miss1, miss2, miss3 = ordered[5], ordered[12], ordered[55]
    calls = []
    sleeps = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        tlist = list(tickers)
        calls.append(tlist)
        days = [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)]
        if len(calls) == 1:
            return _make_yf_frame(tlist, days, missing=[miss1, miss2])
        if len(calls) == 2:
            return _make_yf_frame(tlist, days, missing=[miss3])
        # Retry call: miss1 and miss3 recover; miss2 stays missing.
        return _make_yf_frame(tlist, days, missing=[miss2])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.run_ingest_prices(tickers=tickers, run_id="r-retry-miss", sleep_fn=sleeps.append)

    assert len(calls) == 3
    assert [len(c) for c in calls] == [50, 10, 3]
    assert set(calls[2]) == {miss1, miss2, miss3}
    assert sleeps == [1.0, 1.0]
    assert [len(u["df"]) for u in upserts] == [96, 18, 4]
    assert len(df) == 118
    st = store.load_state("prices")
    assert miss1 in st.keys and miss3 in st.keys and miss2 not in st.keys
    assert st.last_attempt.no_data == [miss2]


def test_us_two_windows_only_counts_window_that_returned_rows(us_env, monkeypatch, upserts):
    """Point 5: if a ticker's older gap window fails and newer window succeeds, covered_from MUST NOT move."""
    old = KeyRange(covered_from=date(2021, 12, 29), last_date=date(2026, 12, 20))

    # Case A: older gap window raises non-rate-limit exception; newer window returns rows.
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": old}))
    calls = []

    def fail_old(tickers, period=None, start=None, end=None, **kw):
        calls.append((list(tickers), start, end))
        if start == "2016-12-29":
            raise RuntimeError("gap download failed")
        return _make_yf_frame(list(tickers), [pd.Timestamp("2026-12-21"), pd.Timestamp(TODAY)])

    monkeypatch.setattr(ingest_prices.yf, "download", fail_old)
    ingest_prices.run_ingest_prices(tickers=["AAPL"], run_id="r-two-a", sleep_fn=lambda _: None)
    st_a = store.load_state("prices")
    assert len(calls) == 2
    assert st_a.keys["AAPL"] == KeyRange(covered_from=date(2021, 12, 29), last_date=TODAY)
    assert st_a.last_attempt.no_data == []

    # Case B: older gap window returns empty; newer window returns rows.
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": old}))

    def empty_old(tickers, period=None, start=None, end=None, **kw):
        if start == "2016-12-29":
            return pd.DataFrame()
        return _make_yf_frame(list(tickers), [pd.Timestamp("2026-12-21"), pd.Timestamp(TODAY)])

    monkeypatch.setattr(ingest_prices.yf, "download", empty_old)
    ingest_prices.run_ingest_prices(tickers=["AAPL"], run_id="r-two-b", sleep_fn=lambda _: None)
    st_b = store.load_state("prices")
    assert st_b.keys["AAPL"] == KeyRange(covered_from=date(2021, 12, 29), last_date=TODAY)
    assert st_b.last_attempt.no_data == []

    # Case C: older gap window returns rows; newer window fails.
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": old}))

    def fail_new(tickers, period=None, start=None, end=None, **kw):
        if start == "2016-12-29":
            return _make_yf_frame(list(tickers), [pd.Timestamp("2016-12-29"), pd.Timestamp("2021-12-28")])
        raise RuntimeError("forward download failed")

    monkeypatch.setattr(ingest_prices.yf, "download", fail_new)
    ingest_prices.run_ingest_prices(tickers=["AAPL"], run_id="r-two-c", sleep_fn=lambda _: None)
    st_c = store.load_state("prices")
    assert st_c.keys["AAPL"] == KeyRange(covered_from=date(2016, 12, 29), last_date=date(2026, 12, 20))
    assert st_c.last_attempt.no_data == []

    # Case D: older gap window returns rows for MSFT only (not AAPL); newer window returns rows for both.
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": old, "MSFT": old}))

    def partial_old(tickers, period=None, start=None, end=None, **kw):
        if start == "2016-12-29":
            return _make_yf_frame(list(tickers), [pd.Timestamp("2016-12-29"), pd.Timestamp("2021-12-28")],
                                  missing=["AAPL"])
        return _make_yf_frame(list(tickers), [pd.Timestamp("2026-12-21"), pd.Timestamp(TODAY)])

    monkeypatch.setattr(ingest_prices.yf, "download", partial_old)
    ingest_prices.run_ingest_prices(tickers=["AAPL", "MSFT"], run_id="r-two-d", sleep_fn=lambda _: None)
    st_d = store.load_state("prices")
    assert st_d.keys["AAPL"] == KeyRange(covered_from=date(2021, 12, 29), last_date=TODAY)
    assert st_d.keys["MSFT"] == KeyRange(covered_from=date(2016, 12, 29), last_date=TODAY)
    assert st_d.last_attempt.no_data == []


def test_us_unfinished_today_row_dropped_per_batch(us_env, monkeypatch, upserts):
    yesterday = TODAY - timedelta(days=1)
    at_1610 = lambda: _utc(2026, 12, 29, 21, 10)  # 16:10 EST
    at_1616 = lambda: _utc(2026, 12, 29, 21, 16)  # 16:16 EST
    calls = []

    def fake_two_days(tickers, period=None, start=None, end=None, **kw):
        calls.append(list(tickers))
        return _make_yf_frame(list(tickers), [pd.Timestamp(yesterday), pd.Timestamp(TODAY)])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_two_days)
    df_open = ingest_prices.run_ingest_prices(tickers=["AAPL", "MSFT"], run_id="r-1610",
                                              now_fn=at_1610, sleep_fn=lambda _: None)
    assert set(df_open["date"]) == {yesterday.isoformat()}
    assert set(upserts[0]["df"]["date"]) == {yesterday.isoformat()}
    assert store.load_state("prices").keys["AAPL"].last_date == yesterday

    # Only today's unfinished row: not retried, not no_data, state does not move.
    calls.clear()
    upserts.clear()

    def fake_only_today(tickers, period=None, start=None, end=None, **kw):
        calls.append(list(tickers))
        return _make_yf_frame(list(tickers), [pd.Timestamp(TODAY)])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_only_today)
    df_only = ingest_prices.run_ingest_prices(tickers=["AAPL", "MSFT"], run_id="r-only",
                                              now_fn=at_1610, sleep_fn=lambda _: None)
    assert df_only.empty and upserts == []
    assert len(calls) == 1  # NOT retried and NOT treated as EmptyDownload
    st_only = store.load_state("prices")
    assert st_only.keys["AAPL"].last_date == yesterday
    assert st_only.last_attempt.no_data == []

    # At 16:16 EST today's row IS final and stored.
    upserts.clear()
    df_final = ingest_prices.run_ingest_prices(tickers=["AAPL", "MSFT"], run_id="r-1616",
                                               now_fn=at_1616, sleep_fn=lambda _: None)
    assert set(df_final["date"]) == {TODAY.isoformat()}
    assert store.load_state("prices").keys["AAPL"].last_date == TODAY


def test_us_second_run_asks_only_for_last_days(us_env, monkeypatch, upserts):
    calls = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        calls.append((list(tickers), start, end))
        return _make_yf_frame(list(tickers), [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    ingest_prices.run_ingest_prices(tickers=["AAPL", "BRK-B", "^GSPC"], run_id="r-1", sleep_fn=lambda _: None)
    assert calls == [(["^GSPC", "AAPL", "BRK-B"], "2016-12-29", "2026-12-30")]

    calls.clear()
    ingest_prices.run_ingest_prices(tickers=["AAPL", "BRK-B", "^GSPC"], run_id="r-2", sleep_fn=lambda _: None)
    assert calls == [(["^GSPC", "AAPL", "BRK-B"], "2026-12-24", "2026-12-30")]


class ScaledYahoo:
    """Answers like Yahoo: after an event every earlier price is on the new scale. Real close: 80 (old scale 100)."""

    def __init__(self, monkeypatch, sessions, event, *, first=None):
        self.sessions = [pd.Timestamp(d) for d in sessions]
        self.event, self.first = event, first or {}
        self.happened = False
        self.calls = []
        self.omit = {}  # ticker -> days left out of the answer, or "all"
        self.refuse_full = False
        monkeypatch.setattr(ingest_prices.yf, "download", self)

    def __call__(self, tickers, period=None, start=None, end=None, **kw):
        tickers = list(tickers)
        self.calls.append((tickers, period or start))
        if self.refuse_full and start is not None and start < "2026-01-01":
            raise RuntimeError("Too Many Requests")
        now = self.sessions if self.happened else [d for d in self.sessions if d < pd.Timestamp(self.event)]
        days = now[-int(period[:-1]):] if period else [d for d in now if pd.Timestamp(start) <= d < pd.Timestamp(end)]
        frame = _make_yf_frame(tickers, days)
        for t in tickers:
            if t != "GE":
                continue
            prices = ["Open", "High", "Low", "Close", "Adj Close"]
            if self.happened:
                frame.loc[:, [(t, f) for f in prices]] = 80.0
                if pd.Timestamp(self.event) in frame.index:
                    frame.loc[pd.Timestamp(self.event), (t, "Stock Splits")] = 1.25
            gone = self.omit.get(t, [])
            frame.loc[frame.index if gone == "all" else frame.index.isin(pd.DatetimeIndex(gone)),
                      [(t, f) for f in FIELDS]] = np.nan
        return frame


def _closes(ticker="GE"):
    df = read_delta_table(ingest_prices.TABLE_PATHS["bronze_prices"])
    return df[df["ticker"] == ticker].set_index("date")["close"].sort_index()


SESSIONS = [d.date().isoformat() for d in pd.bdate_range("2026-10-01", "2026-12-29") if d.date() != date(2026, 12, 25)]
EVENT = "2026-12-28"


def _loaded_before_the_event(monkeypatch, *, event=EVENT, stop="2026-12-24", first="2014-03-03"):
    yahoo = ScaledYahoo(monkeypatch, [first, *SESSIONS], event)
    everything = yahoo.sessions
    yahoo.sessions = [d for d in everything if d <= pd.Timestamp(stop)]
    ingest_prices.run_ingest_prices(tickers=["GE", "PFE", "^GSPC"], run_id="r-0", sleep_fn=lambda _: None,
                                    period="99d")
    assert set(_closes()) == {100.0}
    yahoo.sessions, yahoo.happened = everything, True
    yahoo.calls.clear()
    return yahoo


def _run(run_id, **kw):
    ingest_prices.run_ingest_prices(tickers=["GE", "PFE", "^GSPC"], run_id=run_id, sleep_fn=lambda _: None, **kw)


def test_us_an_event_loads_that_stocks_history_again(us_env, monkeypatch):
    """Yahoo rescales all earlier prices, so rows before the short window would stay on the old scale."""
    yahoo = _loaded_before_the_event(monkeypatch)
    _run("r-1")
    assert yahoo.calls == [(["^GSPC", "GE", "PFE"], "2026-12-19"), (["GE"], "2014-03-03")]  # older than ten years too
    assert set(_closes()) == {80.0} and len(_closes()) == len(yahoo.sessions)
    assert set(_closes("PFE")) == {100.0}
    assert store.load_state("prices").keys["GE"] == KeyRange(covered_from=date(2014, 3, 3), last_date=TODAY)


@pytest.mark.parametrize("event", [("Dividends", 0.26), ("Stock Splits", 1.281), ("Stock Splits", 2.0)])
def test_us_dividends_and_splits_are_events(event):
    frame = _make_yf_frame(["GE"], [pd.Timestamp("2026-12-24"), pd.Timestamp(EVENT)])
    frame.loc[pd.Timestamp(EVENT), ("GE", event[0])] = event[1]
    assert ingest_prices._last_actions(ingest_prices._parse_yf_prices(frame, ["GE"])) == {"GE": EVENT}


@pytest.mark.parametrize("trouble", ["refused", "missing", "half", "cut off"])
def test_us_a_failed_reload_changes_nothing_and_is_tried_again(us_env, monkeypatch, caplog, trouble):
    """However many runs fail, and long after the event left the usual five days, no two scales ever mix."""
    yahoo = _loaded_before_the_event(monkeypatch, event="2026-12-03", stop="2026-12-02")
    before = _closes()
    full = yahoo.__call__

    def broken(tickers, period=None, start=None, end=None, **kw):
        reload = start is not None and start < "2026-01-01"
        yahoo.refuse_full = trouble == "refused"
        yahoo.omit = {"GE": {"missing": "all", "half": SESSIONS[5:25], "cut off": SESSIONS[30:]}.get(trouble, [])} if reload else {}
        return full(tickers, period, start, end, **kw)

    monkeypatch.setattr(ingest_prices.yf, "download", broken)
    for n in range(2):
        with caplog.at_level(logging.WARNING):
            _run(f"r-{n}")
        pd.testing.assert_series_equal(_closes(), before)
        assert store.load_state("prices").keys["GE"].last_date == date(2026, 12, 2)
        assert _closes("PFE").index.max() == TODAY.isoformat()
        assert "keep their old prices until their full history arrives: GE" in caplog.text

    yahoo.refuse_full, yahoo.omit = False, {}
    monkeypatch.setattr(ingest_prices.yf, "download", full)
    _run("r-ok")
    assert set(_closes()) == {80.0} and len(_closes()) == len(yahoo.sessions)


def test_us_a_day_yahoo_no_longer_has_is_cleared_not_kept_on_the_old_scale(us_env, monkeypatch):
    yahoo = _loaded_before_the_event(monkeypatch)
    yahoo.omit = {"GE": [SESSIONS[20]]}
    _run("r-1")
    closes = _closes()
    assert pd.isna(closes[SESSIONS[20]]) and set(closes.dropna()) == {80.0}
    yahoo.calls.clear()
    _run("r-2")  # the cleared day doesn't hold the stock back again
    assert set(_closes().dropna()) == {80.0}


def test_us_a_short_period_reloads_too(us_env, monkeypatch):
    yahoo = _loaded_before_the_event(monkeypatch)
    _run("r-p", period="3d")
    assert set(_closes()) == {80.0} and yahoo.calls[-1] == (["GE"], "2014-03-03")


def test_us_older_years_wait_for_the_reload_too(us_env, monkeypatch):
    """The ten years reach further back than what is loaded, in the same run as the event, and the reload fails."""
    yahoo = _loaded_before_the_event(monkeypatch, first="2026-09-30")
    yahoo.sessions.insert(0, pd.Timestamp("2018-01-02"))
    plain = yahoo.__call__

    def broken(tickers, period=None, start=None, end=None, **kw):
        yahoo.omit = {"GE": "all"} if list(tickers) == ["GE"] else {}
        return plain(tickers, period, start, end, **kw)

    monkeypatch.setattr(ingest_prices.yf, "download", broken)
    _run("r-1")
    assert set(_closes()) == {100.0} and "2018-01-02" not in _closes() and "2018-01-02" in _closes("PFE")
    monkeypatch.setattr(ingest_prices.yf, "download", plain)
    yahoo.omit = {}
    _run("r-2")
    assert set(_closes()) == {80.0} and "2018-01-02" in _closes()


def test_us_a_reset_stock_reloads_from_its_oldest_row(us_env, monkeypatch):
    yahoo = _loaded_before_the_event(monkeypatch)
    state = store.load_state("prices")
    del state.keys["GE"]
    store.save_state("prices", state)
    _run("r-1")
    assert set(_closes()) == {80.0} and yahoo.calls[-1] == (["GE"], "2014-03-03")


def test_us_a_period_that_leaves_a_hole_does_not_move_the_last_day(us_env, monkeypatch):
    yahoo = _loaded_before_the_event(monkeypatch, stop="2026-12-08")
    yahoo.happened, yahoo.event = False, "2027-01-04"
    _run("r-p", period="3d")
    assert store.load_state("prices").keys["PFE"].last_date == date(2026, 12, 8)
    _run("r-1")
    assert len(_closes("PFE")) == len(yahoo.sessions)


def test_us_an_event_without_a_price_does_not_erase_the_stored_price(us_env, monkeypatch):
    yahoo = _loaded_before_the_event(monkeypatch)
    yahoo.happened, yahoo.event = False, "2027-01-04"
    plain = yahoo.__call__

    def with_bare_dividend(tickers, *args, **kw):
        frame = plain(tickers, *args, **kw)
        if ("GE", "Close") in frame.columns and pd.Timestamp("2026-12-24") in frame.index:
            frame.loc[pd.Timestamp("2026-12-24"), [("GE", f) for f in FIELDS]] = np.nan
            frame.loc[pd.Timestamp("2026-12-24"), ("GE", "Dividends")] = 0.3
        return frame

    monkeypatch.setattr(ingest_prices.yf, "download", with_bare_dividend)
    _run("r-1")
    assert _closes()["2026-12-24"] == 100.0


def test_us_rows_outside_the_window_are_ignored():
    rows = pd.DataFrame({"ticker": "GE", "date": ["2016-01-04", "2026-12-28", "2027-01-04"], "close": 1.0})
    window = run_state.Window(date(2026, 12, 23), TODAY, ("GE",))
    assert list(ingest_prices._within(rows, window, TODAY)["date"]) == ["2026-12-28"]
    assert list(ingest_prices._within(rows, None, TODAY)["date"]) == ["2016-01-04", "2026-12-28"]


def test_an_answer_that_names_no_ticker_is_not_given_to_all():
    flat = _make_yf_frame(["GE"], [pd.Timestamp("2026-12-28")])["GE"]
    assert ingest_prices._parse_yf_prices(flat, ["GE", "PFE"]).empty
    assert list(ingest_prices._parse_yf_prices(flat, ["GE"])["ticker"]) == ["GE"]


def test_us_full_history_is_not_loaded_twice(us_env, monkeypatch, upserts):
    """A new stock's first load already holds its dividends on today's scale."""
    calls = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        calls.append(list(tickers))
        frame = _make_yf_frame(list(tickers), [pd.Timestamp(start), pd.Timestamp("2026-12-28")])
        frame[("GE", "Dividends")] = 0.26
        return frame

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    ingest_prices.run_ingest_prices(tickers=["AAPL", "GE"], run_id="r-new", sleep_fn=lambda _: None)
    assert calls == [["AAPL", "GE"]]


def test_us_action_on_an_unfinished_day_still_reloads(load_settings, tmp_path, monkeypatch):
    """During the session Yahoo has already rescaled the earlier days, though today's row is dropped."""
    noon = datetime.combine(TODAY, time(12, 0), tzinfo=US.tz).astimezone(timezone.utc)
    _configure_market(load_settings, tmp_path, monkeypatch, "US", noon)
    yahoo = _loaded_before_the_event(monkeypatch, event=TODAY.isoformat(), stop="2026-12-28")
    _run("r-noon")
    assert yahoo.calls[-1] == (["GE"], "2014-03-03")
    assert set(_closes()) == {80.0} and _closes().index.max() == "2026-12-28"


def test_us_period_and_backfill_are_batched(us_env, monkeypatch, upserts):
    tickers = [f"S{i:03d}" for i in range(54)] + ["^GSPC"]
    calls = []
    sleeps = []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        tlist = list(tickers)
        calls.append({"tickers": tlist, "period": period, "start": start, "end": end})
        days = [pd.Timestamp(TODAY - timedelta(days=30)), pd.Timestamp(TODAY)] if period else [
            pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)
        ]
        return _make_yf_frame(tlist, days)

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    ingest_prices.run_ingest_prices(tickers=tickers, period="1mo", run_id="r-p", sleep_fn=sleeps.append)
    assert [len(c["tickers"]) for c in calls] == [50, 5]
    assert calls[0]["tickers"][0] == "^GSPC"
    assert all(c["period"] == "1mo" for c in calls)
    assert sleeps == [1.0]

    calls.clear()
    sleeps.clear()
    ingest_prices.run_ingest_prices(tickers=tickers, backfill=True, run_id="r-bf", sleep_fn=sleeps.append)
    assert [len(c["tickers"]) for c in calls] == [50, 5]
    assert calls[0]["tickers"][0] == "^GSPC"
    assert all(c["start"] == "2016-12-29" and c["end"] == "2026-12-30" for c in calls)
    assert sleeps == [1.0]


@pytest.mark.parametrize("dead", [["GONE1", "GONE2"], [f"GONE{i:03d}" for i in range(60)]])
def test_us_tickers_without_data_do_not_stop_the_others(us_env, monkeypatch, upserts, dead):
    """Dead tickers keep an old last date, so their window comes first. It must not block the daily prices."""
    live = ["^GSPC", "AAPL", "MSFT"]
    old = KeyRange(covered_from=date(2016, 12, 29), last_date=date(2026, 3, 2))
    recent = KeyRange(covered_from=date(2016, 12, 29), last_date=TODAY - timedelta(days=1))
    store.save_state("prices", SourceState(source="prices", keys={**{t: old for t in dead},
                                                                  **{t: recent for t in live}}))
    asked, sleeps = [], []

    def fake_download(tickers, period=None, start=None, end=None, **kw):
        asked.append(list(tickers))
        if set(tickers) <= set(dead):
            return pd.DataFrame()
        return _make_yf_frame(list(tickers), [pd.Timestamp(TODAY)])

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.run_ingest_prices(tickers=dead + live, run_id="r-dead", sleep_fn=sleeps.append)

    assert "^GSPC" in asked[0] and set(asked[1]) <= set(dead)  # the index first, then the oldest window
    assert set(df["ticker"]) == set(live)
    assert set(sleeps) == {1.0}  # no waiting: Yahoo answered for the index
    st = store.load_state("prices")
    assert all(st.keys[t].last_date == TODAY for t in live)
    assert all(st.keys[t] == old for t in dead)
    assert st.last_attempt.no_data == sorted(dead)
    assert sum(len(u["df"]) for u in upserts) == 3  # the rows of the index check aren't stored


def test_us_nothing_loaded_behaves_like_india(us_env, monkeypatch, upserts, caplog):
    monkeypatch.setattr(ingest_prices.yf, "download", lambda *a, **kw: pd.DataFrame())
    with caplog.at_level(logging.WARNING):
        df = ingest_prices.run_ingest_prices(tickers=["AAPL", "MSFT"], run_id="r-none", sleep_fn=lambda _: None)
    assert df.empty and upserts == []
    assert "No price data ingested." in caplog.text
    st = store.load_state("prices")
    assert st.keys == {} and st.last_success.rows == 0


def test_us_no_prices_for_many_stocks_is_a_failure(us_env, monkeypatch, upserts):
    monkeypatch.setattr(ingest_prices.yf, "download", lambda *a, **kw: pd.DataFrame())
    old = KeyRange(covered_from=date(2022, 1, 3), last_date=date(2025, 1, 3))
    store.save_state("prices", SourceState(source="prices", keys={"S0": old}))
    with pytest.raises(run_state.NothingLoaded, match="prices"):
        ingest_prices.run_ingest_prices(tickers=[f"S{i}" for i in range(run_state.MANY)], run_id="r", sleep_fn=lambda _: None)
    st = store.load_state("prices")
    assert st.last_attempt.status == "failed" and st.keys == {"S0": old} and upserts == []


# ------------------------------------------------------------------ parser equivalence (column-wise vs iterrows)
def _reference_iterrows_parse(raw: pd.DataFrame, tickers: list[str]) -> pd.DataFrame:
    if raw is None or raw.empty:
        return pd.DataFrame()
    records = []
    multi = isinstance(raw.columns, pd.MultiIndex)
    for ticker in tickers:
        try:
            df_t = raw[ticker].copy() if multi else raw.copy()
        except Exception:
            continue
        df_t = df_t.dropna(how="all")
        if df_t.empty:
            continue
        df_t = df_t.reset_index()
        date_col = "Date" if "Date" in df_t.columns else df_t.columns[0]
        for _, row in df_t.iterrows():
            close = row.get("Close")
            adj = row.get("Adj Close", close)
            records.append({
                "ticker": ticker.upper(),
                "date": ingest_prices._to_date_str(row[date_col]),
                "open": row.get("Open"),
                "high": row.get("High"),
                "low": row.get("Low"),
                "close": close,
                "adj_close": adj if pd.notna(adj) else close,
                "volume": row.get("Volume"),
                "dividends": row.get("Dividends"),
                "stock_splits": row.get("Stock Splits"),
            })
    df = pd.DataFrame(records)
    if df.empty:
        return df
    for col in ["open", "high", "low", "close", "adj_close", "volume", "dividends", "stock_splits"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df["close_source"] = "yfinance"
    df.loc[df["close"].isna(), "close_source"] = None
    return df


def test_parse_prices_matches_iterrows_reference(monkeypatch):
    days = pd.DatetimeIndex(["2026-12-24", "2026-12-28", "2026-12-29"], name="Date")

    # 1. Single ticker (flat columns) with null close, null adj_close, split & dividend
    single = pd.DataFrame({
        "Open": [10.0, 11.0, 12.0],
        "High": [11.0, 12.0, 13.0],
        "Low": [9.5, 10.5, 11.5],
        "Close": [10.5, np.nan, 12.5],
        "Adj Close": [10.0, 11.5, np.nan],
        "Volume": [1000.0, 2000.0, 3000.0],
        "Dividends": [0.0, 0.5, 0.0],
        "Stock Splits": [0.0, 0.0, 2.0],
    }, index=days)

    # 2. Single ticker with NO Adj Close column
    no_adj = single.drop(columns=["Adj Close"])

    # 3. Several tickers (MultiIndex), one missing completely, one with an all-NaN row
    multi = _make_yf_frame(["AAPL", "BRK-B", "JPM"], days, missing=["JPM"])
    multi.loc[days[1], ("AAPL", slice(None))] = np.nan
    multi.loc[days[2], ("AAPL", "Close")] = np.nan
    multi.loc[days[0], ("BRK-B", "Adj Close")] = np.nan
    multi.loc[days[2], ("BRK-B", "Dividends")] = 1.25
    multi.loc[days[2], ("BRK-B", "Stock Splits")] = 4.0

    # 4. MultiIndex with NO Adj Close column
    multi_no_adj = multi.drop(columns="Adj Close", level=1)

    # 5. Single ticker with missing Dividends/Stock Splits and all-NaN Close
    minimal = pd.DataFrame({
        "Open": [10.0, 11.0],
        "High": [11.0, 12.0],
        "Low": [9.5, 10.5],
        "Close": [np.nan, np.nan],
        "Volume": [1000.0, 2000.0],
    }, index=days[:2])

    cases = [
        (["AAPL"], pd.DataFrame()),
        (["AAPL"], single),
        (["AAPL"], no_adj),
        (["AAPL"], minimal),
        (["AAPL", "BRK-B", "JPM", "NOTPRESENT"], multi),
        (["AAPL", "BRK-B"], multi_no_adj),
    ]
    for tickers, raw in cases:
        expected = _reference_iterrows_parse(raw, tickers)
        monkeypatch.setattr(ingest_prices.yf, "download", lambda *a, _raw=raw, **kw: _raw)
        actual = ingest_prices.fetch_yfinance_prices(tickers, market=US)
        pd.testing.assert_frame_equal(actual, expected)
