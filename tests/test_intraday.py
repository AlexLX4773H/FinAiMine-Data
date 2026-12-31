"""Tests for bronze_prices_intraday store, finality rule, planner, ingestion job, and concurrency."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta, timezone
import json
import logging
from pathlib import Path
import subprocess
import sys

from deltalake import DeltaTable, write_deltalake
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import run_pipeline
from config import store
from config.markets import IN
from config.store import KeyRange, SourceState
from etl import ingest_intraday, intraday_store

IST = IN.tz


def _ist(d: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return datetime.combine(d, time(hh, mm, ss), tzinfo=IST).astimezone(timezone.utc)


def _yf_bars(ticker_days: dict[str, list[date]], *, bars_per_day: int = 2, base_price: float = 100.0,
             index_zero_vol: bool = True, bar_offsets: list[int] | None = None) -> pd.DataFrame:
    """Build a yfinance-shaped MultiIndex 5m DataFrame with UTC timestamps."""
    offsets = bar_offsets if bar_offsets is not None else [5 * i for i in range(bars_per_day)]
    all_tickers = list(ticker_days.keys())
    all_ts = sorted({
        _ist(d, 9, 15) + timedelta(minutes=off)
        for days in ticker_days.values()
        for d in days
        for off in offsets
    })
    fields = ["Open", "High", "Low", "Close", "Volume"]
    cols = pd.MultiIndex.from_product([all_tickers, fields])
    frame = pd.DataFrame(np.nan, index=pd.DatetimeIndex(all_ts, name="Datetime", tz="UTC"), columns=cols)
    for ticker, days in ticker_days.items():
        day_set = set(days)
        for ts in all_ts:
            if ts.astimezone(IST).date() not in day_set:
                continue
            frame.loc[ts, (ticker, "Open")] = base_price
            frame.loc[ts, (ticker, "High")] = base_price + 1.0
            frame.loc[ts, (ticker, "Low")] = base_price - 1.0
            frame.loc[ts, (ticker, "Close")] = base_price + 0.5
            vol = 0.0 if (ticker.startswith("^") and index_zero_vol) else 1000.0
            frame.loc[ts, (ticker, "Volume")] = vol
    return frame


def _write_daily_prices(path: Path, rows: list[dict[str, object]]) -> None:
    schema = pa.schema([
        ("ticker", pa.string()),
        ("date", pa.string()),
        ("close", pa.float64()),
        ("stock_splits", pa.float64()),
        ("_ingested_at", pa.string()),
    ])
    table = pa.Table.from_pylist(rows, schema=schema)
    path.parent.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(path), table, mode="overwrite", partition_by=["ticker"])


def _make_bar_df(ticker: str, session_date: date, minute_offset: int, *, close: float = 100.0,
                 volume: float | None = 100.0, ingested_at: datetime) -> pd.DataFrame:
    bar_dt = _ist(session_date, 9, 15) + timedelta(minutes=minute_offset)
    return pd.DataFrame([{
        "ticker": ticker,
        "bar_start": int(bar_dt.timestamp()),
        "session_date": session_date.isoformat(),
        "interval_min": 5,
        "open": close,
        "high": close + 1.0,
        "low": close - 1.0,
        "close": close,
        "volume": volume,
        "source": "yfinance",
        "_run_id": "t1",
        "_ingested_at": ingested_at.isoformat(),
    }])


@pytest.fixture
def env(load_settings, tmp_path):
    cfg_dir = tmp_path / "cfg"
    wh_dir = tmp_path / "wh"
    s = load_settings({"CONFIG_STORE_PATH": str(cfg_dir), "DELTA_WAREHOUSE_PATH": str(wh_dir)})
    store.ensure_seeded(env={})
    return s


# ------------------------------------------------------------------ finality & schema
def test_session_finality_at_1534_1535_1536_ist():
    day = date(2026, 12, 24)
    assert intraday_store.is_ingested_final(_ist(day, 15, 44).isoformat(), day) is False
    assert intraday_store.is_ingested_final(_ist(day, 15, 45).isoformat(), day) is False
    assert intraday_store.is_ingested_final(_ist(day, 15, 46).isoformat(), day) is True
    assert intraday_store.is_ingested_final(None, day) is False
    assert intraday_store.is_ingested_final("", day) is False
    assert intraday_store.is_ingested_final("not-a-timestamp", day) is False


def test_store_uses_plain_delta_types_no_deletion_vectors_and_null_index_volume(env):
    day = date(2026, 12, 24)
    ts = _ist(day, 16, 0)
    df = pd.concat([
        _make_bar_df("RELIANCE.NS", day, 0, close=2500.0, volume=500.0, ingested_at=ts),
        _make_bar_df("^NSEI", day, 0, close=24000.0, volume=0.0, ingested_at=ts),
    ], ignore_index=True)
    written = intraday_store.upsert_bars(df)
    assert written == 2

    dt = DeltaTable(str(intraday_store.table_path_default()))
    proto = dt.protocol()
    assert proto.min_reader_version == 1
    assert proto.min_writer_version == 2
    assert dt.metadata().partition_columns == ["session_date"]
    field_types = {f["name"]: str(f["type"]) for f in json.loads(dt.schema().to_json())["fields"]}
    assert field_types["bar_start"] == "long"
    assert field_types["interval_min"] == "long"
    assert "timestamp_ntz" not in str(field_types.values()).lower()
    assert dt.metadata().configuration.get("delta.enableDeletionVectors") in (None, "false")

    idx_df = intraday_store.read_bars(["^NSEI"], [day])
    assert len(idx_df) == 1
    assert pd.isna(idx_df.iloc[0]["volume"])

    # Upsert updates existing key without duplicating.
    upd = _make_bar_df("RELIANCE.NS", day, 0, close=2505.0, volume=700.0, ingested_at=ts + timedelta(minutes=5))
    intraday_store.upsert_bars(upd)
    rel_df = intraday_store.read_bars(["RELIANCE.NS"], [day])
    assert len(rel_df) == 1 and rel_df.iloc[0]["close"] == 2505.0 and rel_df.iloc[0]["volume"] == 700.0


def test_store_concurrent_writers_threads_and_subprocess(env, tmp_path):
    day = date(2026, 12, 24)
    ts = _ist(day, 16, 0)
    tpath = intraday_store.table_path_default()
    lpath = intraday_store.lock_path_for(tpath)

    def write_one(i: int) -> int:
        df = _make_bar_df(f"STK{i:02d}.NS", day, i * 5, close=100.0 + i, volume=10.0 + i, ingested_at=ts)
        return intraday_store.upsert_bars(df, table_path=tpath, lock_path=lpath)

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(write_one, range(12)))
    assert sum(results) == 12

    # Two separate OS processes writing concurrently to the same table.
    code = (
        "import sys; from datetime import date, datetime, timezone; "
        "from etl import intraday_store; import pandas as pd; "
        "tpath, lpath, sym, off = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]); "
        "day = date(2026, 12, 24); "
        "bar = int(datetime(2026, 12, 24, 4, 0, tzinfo=timezone.utc).timestamp()) + off * 300; "
        "df = pd.DataFrame([{'ticker': sym, 'bar_start': bar, 'session_date': day.isoformat(), 'interval_min': 5, "
        "'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 5.0, 'source': 'yfinance', "
        "'_run_id': 'proc', '_ingested_at': '2026-12-24T11:00:00+00:00'}]); "
        "intraday_store.upsert_bars(df, table_path=tpath, lock_path=lpath)"
    )
    repo_root = str(Path(__file__).resolve().parents[1])
    procs = [
        subprocess.Popen([sys.executable, "-c", code, str(tpath), str(lpath), f"PROC{k}.NS", str(k)], cwd=repo_root)
        for k in range(2)
    ]
    for p in procs:
        assert p.wait(timeout=30) == 0

    all_tickers = [f"STK{i:02d}.NS" for i in range(12)] + ["PROC0.NS", "PROC1.NS"]
    loaded = intraday_store.read_bars(all_tickers, [day], table_path=tpath)
    assert set(loaded["ticker"]) == set(all_tickers)
    assert len(loaded) == 14


def test_ingestion_config_defaults_and_validation(env):
    text, tag = store.read_text("ingestion")
    data = json.loads(text)
    data["sources"].pop("intraday")
    store.save_text("ingestion", json.dumps(data, indent=2), if_match=tag, who="test")
    loaded = store.load("ingestion")
    assert loaded.sources.intraday.enabled is True
    assert loaded.sources.intraday.live is True
    assert loaded.sources.intraday.retention_days == 365

    bad = json.loads(text)
    bad["sources"]["intraday"]["retention_days"] = 10
    with pytest.raises(store.ConfigError):
        store.validate_text("ingestion", json.dumps(bad))

    bad["sources"]["intraday"]["retention_days"] = 1200
    with pytest.raises(store.ConfigError):
        store.validate_text("ingestion", json.dumps(bad))


# ------------------------------------------------------------------ planner & ingest job
def test_ingest_first_load_then_nothing_missing_makes_zero_calls(env):
    d1, d2 = date(2026, 12, 23), date(2026, 12, 24)
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d1.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d1, 16, 0).isoformat()},
        {"ticker": "^NSEI", "date": d2.isoformat(), "close": 24100.0, "stock_splits": 0.0, "_ingested_at": _ist(d2, 16, 0).isoformat()},
    ])
    calls = []

    def fake_fetch(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        return _yf_bars({t: [d1, d2] for t in tickers}, bar_offsets=[0, 370])  # 09:15 and 15:25 IST

    now = _ist(d2, 16, 30)
    df = ingest_intraday.run_ingest_intraday(
        tickers=["TCS.NS", "^NSEI"], run_id="r1", fetcher=fake_fetch, now_fn=lambda: now, pause_s=0
    )
    assert len(calls) == 1
    assert calls[0] == (("TCS.NS", "^NSEI"), d1, d2)
    assert len(df) == 8  # 2 tickers x 2 days x 2 bars per day
    # Index volume stored as null.
    idx_rows = intraday_store.read_bars(["^NSEI"], [d1, d2])
    assert idx_rows["volume"].isna().all()

    # Second run: everything is FINAL and covered => zero calls!
    calls.clear()
    df2 = ingest_intraday.run_ingest_intraday(
        tickers=["TCS.NS", "^NSEI"], run_id="r2", fetcher=fake_fetch, now_fn=lambda: now, pause_s=0
    )
    assert calls == [] and df2.empty


def test_ingest_one_new_day_only_fetches_new_day(env):
    d1, d2, d3 = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24)
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d, 16, 0).isoformat()}
        for d in (d1, d2, d3)
    ])
    intraday_store.upsert_bars(pd.concat([
        _make_bar_df("TCS.NS", d1, 370, ingested_at=_ist(d1, 16, 0)),
        _make_bar_df("TCS.NS", d2, 370, ingested_at=_ist(d2, 16, 0)),
    ], ignore_index=True))
    calls = []

    def fake_fetch(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        return _yf_bars({t: [d3] for t in tickers})

    ingest_intraday.run_ingest_intraday(
        tickers=["TCS.NS"], run_id="r1", fetcher=fake_fetch, now_fn=lambda: _ist(d3, 16, 30), pause_s=0
    )
    assert calls == [(("TCS.NS",), d3, d3)]


def _two_nifty_days(env):
    d1, d2 = date(2026, 12, 23), date(2026, 12, 24)
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0,
         "_ingested_at": _ist(d, 16, 0).isoformat()} for d in (d1, d2)
    ])
    return d1, d2


def test_ingest_session_without_trades_is_not_asked_again_once_the_ticker_answered(env):
    d1, d2 = _two_nifty_days(env)
    assert ingest_intraday.plan_intraday(["ILLIQ.NS"], [d1, d2], {"ILLIQ.NS": {d2.isoformat()}},
                                         {"ILLIQ.NS": KeyRange(covered_from=d1, last_date=d2)}) == []


def test_ingest_empty_answer_never_counts_as_loaded(env):
    """yfinance hides errors, so "no rows" may be a failed download: ask again on the next run."""
    d1, d2 = _two_nifty_days(env)
    calls = []
    for run in ("r1", "r2"):
        ingest_intraday.run_ingest_intraday(
            tickers=["ILLIQ.NS"], run_id=run, fetcher=lambda *a: calls.append(a) or pd.DataFrame(),
            now_fn=lambda: _ist(d2, 16, 30), pause_s=0)
        state = store.load_state("intraday")
        assert "ILLIQ.NS" not in state.keys and state.last_attempt.no_data == ["ILLIQ.NS"]
    assert len(calls) == 2


def test_ingest_empty_batch_is_treated_like_a_rate_limit(env):
    _, d2 = _two_nifty_days(env)
    waits, calls = [], []
    ingest_intraday.run_ingest_intraday(
        tickers=["A.NS", "B.NS"], run_id="r1", fetcher=lambda *a: calls.append(a) or pd.DataFrame(),
        now_fn=lambda: _ist(d2, 16, 30), sleep_fn=waits.append, pause_s=0)
    assert waits == [30, 60, 120] and len(calls) == 8
    assert store.load_state("intraday").keys == {}


def test_wanted_sessions_are_the_last_sixty():
    days = [date(2026, 8, 1) + timedelta(days=i) for i in range(100)]
    wanted = ingest_intraday.wanted_sessions(days, days[-1], _ist(days[-1], 16, 0))
    assert wanted == days[-60:]


def test_ingest_batch_grouping_caps_at_25():
    d1, d2 = date(2026, 12, 23), date(2026, 12, 24)
    tickers = [f"S{i:02d}.NS" for i in range(30)]
    batches = ingest_intraday.plan_intraday(tickers, [d1, d2], {}, {})
    assert [len(b.tickers) for b in batches] == [25, 5]
    assert all((b.start, b.end) == (d1, d2) for b in batches)


def test_ingest_split_refetches_full_window_once(env):
    d1, d2, d3 = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24)
    # Existing intraday bars ingested on/before the split date d2 (with full-session last bar at 15:25).
    intraday_store.upsert_bars(pd.concat([
        _make_bar_df("SPLIT.NS", d1, 370, close=1000.0, ingested_at=_ist(d1, 16, 0)),
        _make_bar_df("SPLIT.NS", d2, 370, close=1000.0, ingested_at=_ist(d2, 16, 0)),
    ], ignore_index=True))
    store.save_state("intraday", SourceState(source="intraday", keys={
        "SPLIT.NS": KeyRange(covered_from=d1, last_date=d2)
    }))
    # Split on d2 whose bronze row was re-stamped on d3 by the daily overlap reload.
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d, 16, 0).isoformat()}
        for d in (d1, d2, d3)
    ] + [
        {"ticker": "SPLIT.NS", "date": d2.isoformat(), "close": 500.0, "stock_splits": 2.0, "_ingested_at": _ist(d3, 9, 0).isoformat()},
    ])
    calls = []

    def fake_fetch(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        return _yf_bars({t: [d1, d2, d3] for t in tickers}, base_price=500.0, bar_offsets=[0, 370])

    ingest_intraday.run_ingest_intraday(
        tickers=["SPLIT.NS"], run_id="r1", fetcher=fake_fetch, now_fn=lambda: _ist(d3, 16, 30), pause_s=0
    )
    assert calls == [(("SPLIT.NS",), d1, d3)]
    assert intraday_store.read_bars(["SPLIT.NS"], [d1]).iloc[0]["close"] == 500.5

    # Next run: pre-split rows are now stamped on d3 (> split date d2) => 0 calls!
    calls.clear()
    ingest_intraday.run_ingest_intraday(
        tickers=["SPLIT.NS"], run_id="r2", fetcher=fake_fetch, now_fn=lambda: _ist(d3, 17, 0), pause_s=0
    )
    assert calls == []


def test_find_split_refetch_tickers_new_rule_and_no_split_ingested_plumbing(env):
    d1, d2, d3 = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24)
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "A.NS", "date": d2.isoformat(), "close": 500.0, "stock_splits": 2.0, "_ingested_at": _ist(d3, 9, 0).isoformat()},
    ])
    splits = intraday_store.read_daily_splits(["A.NS"], since=d1)
    assert splits == {"A.NS": [d2]}

    # Pre-split session d1 stamped on d2 (<= split date d2) => refetch.
    assert ingest_intraday.find_split_refetch_tickers(
        ["A.NS"], splits, {"A.NS": {d1.isoformat(): _ist(d2, 23, 59)}}, d3
    ) == {"A.NS"}
    # Several runs on the split date itself refetch only once.
    assert ingest_intraday.find_split_refetch_tickers(
        ["A.NS"], splits, {"A.NS": {d1.isoformat(): _ist(d2, 19, 0)}}, d2
    ) == set()
    # Pre-split session d1 stamped on d3 (UTC 20:00 on d2 == IST 01:30 on d3 > d2) => no refetch.
    assert ingest_intraday.find_split_refetch_tickers(
        ["A.NS"], splits, {"A.NS": {d1.isoformat(): _ist(d3, 1, 30)}}, d3
    ) == set()
    # Only session on split date d2 itself (no pre-split stored sessions) => no refetch.
    assert ingest_intraday.find_split_refetch_tickers(
        ["A.NS"], splits, {"A.NS": {d2.isoformat(): _ist(d2, 16, 0)}}, d3
    ) == set()


def test_ingest_split_after_last_stored_session_refetches_full_window(env):
    d1, d2, d3 = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24)
    intraday_store.upsert_bars(_make_bar_df("SPLIT2.NS", d1, 0, close=1000.0, ingested_at=_ist(d1, 16, 0)))
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d, 16, 0).isoformat()}
        for d in (d1, d2, d3)
    ] + [
        {"ticker": "SPLIT2.NS", "date": d2.isoformat(), "close": 500.0, "stock_splits": 2.0, "_ingested_at": _ist(d2, 16, 0).isoformat()},
    ])
    calls = []

    def fake_fetch(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        return _yf_bars({t: [d1, d2, d3] for t in tickers}, base_price=500.0)

    ingest_intraday.run_ingest_intraday(
        tickers=["SPLIT2.NS"], run_id="r1", fetcher=fake_fetch, now_fn=lambda: _ist(d3, 16, 30), pause_s=0
    )
    assert calls == [(("SPLIT2.NS",), d1, d3)]


def test_ingest_retention_deletes_old_partitions(env):
    today = date(2026, 12, 24)
    old_day = today - timedelta(days=400)
    keep_day = today - timedelta(days=10)
    intraday_store.upsert_bars(pd.concat([
        _make_bar_df("TCS.NS", old_day, 0, ingested_at=_ist(old_day, 16, 0)),
        _make_bar_df("TCS.NS", keep_day, 0, ingested_at=_ist(keep_day, 16, 0)),
    ], ignore_index=True))
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": keep_day.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(keep_day, 16, 0).isoformat()},
    ])
    store.save_state("intraday", SourceState(source="intraday", keys={
        "TCS.NS": KeyRange(covered_from=keep_day, last_date=keep_day)
    }))
    ingest_intraday.run_ingest_intraday(
        tickers=["TCS.NS"], run_id="r1", fetcher=lambda *a: None, now_fn=lambda: _ist(today, 16, 30), pause_s=0
    )
    assert intraday_store.list_partitions() == [keep_day.isoformat()]


def test_ingest_rate_limit_waits_saves_partial_and_resumes(env, caplog):
    d1, d2 = date(2026, 12, 23), date(2026, 12, 24)
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d1.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d1, 16, 0).isoformat()},
        {"ticker": "^NSEI", "date": d2.isoformat(), "close": 24100.0, "stock_splits": 0.0, "_ingested_at": _ist(d2, 16, 0).isoformat()},
    ])
    # Give A.NS only d2 missing (d1 complete with 15:25 IST bar) and B.NS both d1, d2 missing -> two window groups.
    intraday_store.upsert_bars(_make_bar_df("A.NS", d1, 370, ingested_at=_ist(d1, 16, 0)))

    class YFRateLimitError(Exception):
        pass

    waits = []
    calls = []

    def fake_fetch(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        if "A.NS" in tickers:
            raise YFRateLimitError("Too many requests (429)")
        return _yf_bars({t: [d1, d2] for t in tickers}, bar_offsets=[0, 370])

    with caplog.at_level(logging.WARNING):
        ingest_intraday.run_ingest_intraday(
            tickers=["A.NS", "B.NS"],
            run_id="r1",
            fetcher=fake_fetch,
            now_fn=lambda: _ist(d2, 16, 30),
            sleep_fn=waits.append,
            pause_s=0,
        )
    assert waits == [30, 60, 120]
    assert "rate limit" in caplog.text.lower()
    # B.NS (batch 1, window d1..d2) was saved; A.NS (batch 2, window d2..d2) was not.
    assert len(intraday_store.read_bars(["B.NS"], [d1, d2])) == 4
    assert intraday_store.read_bars(["A.NS"], [d2]).empty

    # Next run resumes with A.NS only.
    calls.clear()
    ingest_intraday.run_ingest_intraday(
        tickers=["A.NS", "B.NS"],
        run_id="r2",
        fetcher=lambda t, s, e: (calls.append((tuple(t), s, e)), _yf_bars({x: [d2] for x in t}))[1],
        now_fn=lambda: _ist(d2, 17, 0),
        pause_s=0,
    )
    assert calls == [(("A.NS",), d2, d2)]


def test_ingest_switched_off_makes_zero_calls(env, caplog):
    text, tag = store.read_text("ingestion")
    data = json.loads(text)
    data["sources"]["intraday"]["enabled"] = False
    store.save_text("ingestion", json.dumps(data, indent=2), if_match=tag, who="test")
    calls = []
    with caplog.at_level(logging.INFO):
        ingest_intraday.run_ingest_intraday(
            tickers=["TCS.NS"], run_id="r1", fetcher=lambda *a: calls.append(a), pause_s=0
        )
    assert calls == [] and "switched off" in caplog.text


def test_pipeline_continues_when_intraday_fails(env, monkeypatch, caplog):
    ran = []
    for name in (
        "run_ingest_prices", "run_ingest_bhavcopy", "run_ingest_news", "run_ingest_fundamentals",
        "run_ingest_nse_filings", "run_ingest_mutual_funds", "run_ingest_instruments", "run_ingest_logos",
        "run_ingest_fx_rates", "run_silver_pipeline", "run_gold_pipeline", "run_score_predictions", "run_qa",
    ):
        monkeypatch.setattr(run_pipeline, name, lambda name=name, **kw: ran.append(name))

    def boom(**kw):
        raise RuntimeError("yahoo down")

    monkeypatch.setattr(run_pipeline, "run_ingest_intraday", boom)
    with caplog.at_level(logging.WARNING):
        run_pipeline.main(["--tickers", "TCS.NS"])
    assert "run_ingest_prices" in ran and "run_qa" in ran
    assert "Intraday ingest failed" in caplog.text


def test_upsert_bars_newer_ingested_at_wins_with_and_without_microseconds(env):
    day = date(2026, 12, 24)
    bar_dt = _ist(day, 9, 15)
    tpath = intraday_store.table_path_default()
    lpath = intraday_store.lock_path_for(tpath)

    def raw_row(close: float, ts_str: str) -> pd.DataFrame:
        return pd.DataFrame([{
            "ticker": "TCS.NS",
            "bar_start": int(bar_dt.timestamp()),
            "session_date": day.isoformat(),
            "interval_min": 5,
            "open": close,
            "high": close,
            "low": close,
            "close": close,
            "volume": 100.0,
            "source": "yfinance",
            "_run_id": "t",
            "_ingested_at": ts_str,
        }])

    # Seed a legacy row WITHOUT microseconds directly into Delta.
    schema = intraday_store.SCHEMA
    t0 = pa.Table.from_pylist([{
        "ticker": "TCS.NS",
        "bar_start": int(bar_dt.timestamp()),
        "session_date": day.isoformat(),
        "interval_min": 5,
        "open": 100.0,
        "high": 100.0,
        "low": 100.0,
        "close": 100.0,
        "volume": 100.0,
        "source": "yfinance",
        "_run_id": "seed",
        "_ingested_at": "2026-12-24T10:00:00+00:00",
    }], schema=schema)
    write_deltalake(str(tpath), t0, mode="overwrite", partition_by=["session_date"])

    # Newer timestamp with microseconds updates and normalizes _ingested_at.
    intraday_store.upsert_bars(raw_row(105.0, "2026-12-24T10:00:00.500000+00:00"), table_path=tpath, lock_path=lpath)
    r = intraday_store.read_bars(["TCS.NS"], [day], table_path=tpath).iloc[0]
    assert r["close"] == 105.0
    assert r["_ingested_at"] == "2026-12-24T10:00:00.500000+00:00"

    # Older timestamp without microseconds does NOT overwrite newer stored row.
    intraday_store.upsert_bars(raw_row(99.0, "2026-12-24T10:00:00+00:00"), table_path=tpath, lock_path=lpath)
    r = intraday_store.read_bars(["TCS.NS"], [day], table_path=tpath).iloc[0]
    assert r["close"] == 105.0

    # Equal timestamp updates.
    intraday_store.upsert_bars(raw_row(106.0, "2026-12-24T10:00:00.500000Z"), table_path=tpath, lock_path=lpath)
    r = intraday_store.read_bars(["TCS.NS"], [day], table_path=tpath).iloc[0]
    assert r["close"] == 106.0

    # 1 microsecond older does NOT overwrite.
    intraday_store.upsert_bars(raw_row(90.0, "2026-12-24T10:00:00.499999+00:00"), table_path=tpath, lock_path=lpath)
    r = intraday_store.read_bars(["TCS.NS"], [day], table_path=tpath).iloc[0]
    assert r["close"] == 106.0


def test_job_fetch_spanning_done_session_drops_done_bars(env):
    d1, d2, d3 = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24)
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d, 16, 0).isoformat()}
        for d in (d1, d2, d3)
    ])
    # d2 is already FINAL and complete (last bar 15:25 IST).
    intraday_store.upsert_bars(_make_bar_df("TCS.NS", d2, 370, close=500.0, ingested_at=_ist(d2, 16, 0)))
    calls = []

    def fake_fetch(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        # Yahoo returns all three days with a different price for already-done d2.
        return _yf_bars({t: [d1, d2, d3] for t in tickers}, base_price=999.0, bar_offsets=[370])

    ingest_intraday.run_ingest_intraday(
        tickers=["TCS.NS"], run_id="r-span", fetcher=fake_fetch, now_fn=lambda: _ist(d3, 16, 30), pause_s=0
    )
    assert calls == [(("TCS.NS",), d1, d3)]
    assert intraday_store.read_bars(["TCS.NS"], [d2]).iloc[0]["close"] == 500.0
    assert intraday_store.read_bars(["TCS.NS"], [d1]).iloc[0]["close"] == 999.5
    assert intraday_store.read_bars(["TCS.NS"], [d3]).iloc[0]["close"] == 999.5


def test_job_refetches_truncated_same_evening_session_once_then_accepts(env):
    d1, d2, d3 = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24)
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d, 16, 0).isoformat()}
        for d in (d1, d2, d3)
    ])
    # Day 1 evening (16:00 IST): truncated answer ending at 14:55 IST (offset 340 min from 09:15).
    intraday_store.upsert_bars(_make_bar_df("CUT.NS", d1, 340, close=100.0, ingested_at=_ist(d1, 16, 0)))
    # Boundary: bar starting at 15:00 IST (offset 345 min) on same evening IS complete.
    intraday_store.upsert_bars(_make_bar_df("FULL.NS", d1, 345, close=200.0, ingested_at=_ist(d1, 16, 0)))

    # Live service keeps original finality rule (both are in final_sessions).
    live_final = intraday_store.final_sessions(["CUT.NS", "FULL.NS"], [d1])
    assert live_final == {"CUT.NS": {d1.isoformat()}, "FULL.NS": {d1.isoformat()}}
    # Daily job rule excludes CUT.NS and includes FULL.NS.
    job_done = intraday_store.job_final_sessions(["CUT.NS", "FULL.NS"], [d1])
    assert job_done == {"FULL.NS": {d1.isoformat()}}

    store.save_state("intraday", SourceState(source="intraday", keys={
        "CUT.NS": KeyRange(covered_from=d1, last_date=d1),
        "FULL.NS": KeyRange(covered_from=d1, last_date=d1),
    }))
    calls = []

    def fake_truncated_again(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        # Still truncated at 14:55 on Day 2!
        return _yf_bars({t: [d1] for t in tickers}, base_price=101.0, bar_offsets=[340])

    # Day 2 morning (10:00 IST, before d2 closes so wanted == [d1]): CUT.NS is asked once more
    # even though state.keys covers d1; FULL.NS is NOT.
    ingest_intraday.run_ingest_intraday(
        tickers=["CUT.NS", "FULL.NS"], run_id="r-d2", fetcher=fake_truncated_again, now_fn=lambda: _ist(d2, 10, 0), pause_s=0
    )
    assert calls == [(("CUT.NS",), d1, d1)]
    # Now d1 was ingested on a later IST date (d2 > d1), so Day 3 accepts it with zero calls!
    assert intraday_store.job_final_sessions(["CUT.NS"], [d1]) == {"CUT.NS": {d1.isoformat()}}
    calls.clear()
    ingest_intraday.run_ingest_intraday(
        tickers=["CUT.NS", "FULL.NS"], run_id="r-d3", fetcher=fake_truncated_again, now_fn=lambda: _ist(d2, 11, 0), pause_s=0
    )
    assert calls == []


def test_cut_short_answer_is_not_asked_for_again_the_same_evening(env):
    d1, d2 = _two_nifty_days(env)
    intraday_store.upsert_bars(_make_bar_df("CUT.NS", d2, 340, ingested_at=_ist(d2, 19, 0)))
    assert intraday_store.job_final_sessions(["CUT.NS"], [d2], today=d2) == {"CUT.NS": {d2.isoformat()}}
    assert intraday_store.job_final_sessions(["CUT.NS"], [d2], today=date(2026, 12, 25)) == {}


def test_recent_session_missing_from_a_partial_answer_is_asked_for_again(env):
    days = [date(2026, 12, d) for d in (17, 18, 21, 22, 23, 24)]
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0,
         "_ingested_at": _ist(d, 16, 0).isoformat()} for d in days
    ])
    calls = []

    def fetch(tickers, start, end):
        calls.append((tuple(tickers), start, end))
        # 17 Dec and 23 Dec are silently missing from the first answer.
        served = [d for d in days if start <= d <= end and (len(calls) > 1 or d.day not in (17, 23))]
        return _yf_bars({t: served for t in tickers}, bar_offsets=[370])

    def run(day):
        ingest_intraday.run_ingest_intraday(tickers=["TCS.NS"], run_id="r", fetcher=fetch,
                                            now_fn=lambda: _ist(day, 19, 0), pause_s=0)

    run(days[-1])
    assert calls == [(("TCS.NS",), days[0], days[-1])]
    run(days[-1])  # only the recent gap is asked for; 17 Dec is an old covered gap
    assert calls[1:] == [(("TCS.NS",), date(2026, 12, 23), date(2026, 12, 23))]
    run(days[-1])
    assert len(calls) == 2


def _split_on_23_dec(env, days):
    _write_daily_prices(Path(env.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0,
         "_ingested_at": _ist(d, 16, 0).isoformat()} for d in days
    ] + [{"ticker": t, "date": "2026-12-23", "close": 500.0, "stock_splits": 2.0,
          "_ingested_at": _ist(date(2026, 12, 23), 16, 0).isoformat()} for t in ("S.NS",)])


def _run_job(ticker, fetch, at):
    ingest_intraday.run_ingest_intraday(tickers=[ticker], run_id="r", fetcher=fetch, now_fn=lambda: at, pause_s=0)


def test_partial_split_refetch_never_mixes_old_and_new_prices(env):
    d0, d1, d2, d3 = (date(2026, 12, d) for d in (21, 22, 23, 24))
    intraday_store.upsert_bars(pd.concat([
        *(_make_bar_df("S.NS", d, off, close=1000.0, ingested_at=_ist(d, 16, 0)) for d in (d0, d1) for off in (0, 370)),
        _make_bar_df("KEEP.NS", d1, 0, close=70.0, ingested_at=_ist(d1, 16, 0)),
    ], ignore_index=True))
    _split_on_23_dec(env, (d0, d1, d2, d3))

    def one_bar(tickers, start, end):
        return _yf_bars({t: [d1, d2] for t in tickers}, base_price=500.0, bar_offsets=[0])

    _run_job("S.NS", one_bar, _ist(d2, 19, 0))
    bars = intraday_store.read_bars(["S.NS"], [d0, d1, d2])
    assert bars["session_date"].tolist() == [d1.isoformat(), d2.isoformat()]
    assert bars["close"].max() < 600.0
    assert intraday_store.read_bars(["KEEP.NS"], [d1])["close"].tolist() == [70.0]

    # The next day the whole window is asked for once more, and the lost bars come back.
    _run_job("S.NS", lambda t, s, e: _yf_bars({"S.NS": [d0, d1, d2, d3]}, base_price=500.0, bar_offsets=[0, 370]),
             _ist(d3, 19, 0))
    bars = intraday_store.read_bars(["S.NS"], [d0, d1, d2, d3])
    assert len(bars) == 8 and bars["close"].max() < 600.0


def test_split_answer_without_old_sessions_asks_for_only_those_next(env):
    d0, d1, d2 = (date(2026, 12, d) for d in (21, 22, 23))
    intraday_store.upsert_bars(pd.concat([
        _make_bar_df("S.NS", d, 370, close=1000.0, ingested_at=_ist(d, 16, 0)) for d in (d0, d1)
    ], ignore_index=True))
    store.save_state("intraday", SourceState(source="intraday", keys={
        "S.NS": KeyRange(covered_from=d0, last_date=d1)}))
    _split_on_23_dec(env, (d0, d1, d2))
    calls = []

    def fetch(tickers, start, end):
        calls.append((start, end))
        days = [d2] if len(calls) == 1 else [d0, d1]
        return _yf_bars({t: days for t in tickers}, base_price=500.0, bar_offsets=[370])

    _run_job("S.NS", fetch, _ist(d2, 19, 0))
    assert intraday_store.read_bars(["S.NS"], [d0, d1]).empty
    _run_job("S.NS", fetch, _ist(d2, 20, 0))
    _run_job("S.NS", fetch, _ist(d2, 21, 0))
    assert calls == [(d0, d2), (d0, d1)]
    assert len(intraday_store.read_bars(["S.NS"], [d0, d1, d2])) == 3


def test_session_lost_in_a_split_refetch_stays_on_the_list_until_it_comes_back(env):
    days = [date(2026, 12, d) for d in (17, 18, 21, 22, 23, 24)]
    intraday_store.upsert_bars(pd.concat([
        _make_bar_df("S.NS", d, 370, close=1000.0, ingested_at=_ist(d, 16, 0)) for d in days[:4]
    ], ignore_index=True))
    store.save_state("intraday", SourceState(source="intraday", keys={
        "S.NS": KeyRange(covered_from=days[0], last_date=days[3])}))
    _split_on_23_dec(env, days)
    calls = []

    def fetch(tickers, start, end):
        calls.append((start, end))
        served = [d for d in days if start <= d <= end and (d.day != 17 or len(calls) == 3)]
        return _yf_bars({t: served for t in tickers}, base_price=500.0, bar_offsets=[370])

    _run_job("S.NS", fetch, _ist(days[4], 19, 0))
    _run_job("S.NS", fetch, _ist(days[5], 19, 0))
    assert calls == [(days[0], days[4]), (days[0], days[5])]
    _run_job("S.NS", fetch, _ist(days[5], 20, 0))
    assert calls[2:] == [(days[0], days[0])]
    _run_job("S.NS", fetch, _ist(days[5], 21, 0))
    assert len(calls) == 3
    assert len(intraday_store.read_bars(["S.NS"], days)) == 6
