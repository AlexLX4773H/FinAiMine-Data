"""Tests for IntradayLiveService, /api/stocks/{symbol}/intraday, and Spark-free web import."""

from concurrent.futures import ThreadPoolExecutor, wait
from datetime import date, datetime, time, timedelta, timezone
import json
from pathlib import Path
import re
import subprocess
import sys
import threading

from deltalake import write_deltalake
import pandas as pd
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from config import store
from config.markets import IN
from etl import ingest_intraday, intraday_store
from jobrunner.config import Settings
from jobrunner.intraday_live import IntradayLiveService
from jobrunner.main import create_app
from tests.jobrunner.platform_factories import make_config_store, make_warehouse

IST = IN.tz
TEST_PASSWORD = "test-password-123"


def _ist(d: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return datetime.combine(d, time(hh, mm, ss), tzinfo=IST).astimezone(timezone.utc)


def _bars_frame(ticker: str, bar_times: list[datetime], *, base: float = 100.0, volume: float = 50.0) -> pd.DataFrame:
    cols = ["Open", "High", "Low", "Close", "Volume"]
    rows = [
        {"Open": base + i, "High": base + i + 1, "Low": base + i - 1, "Close": base + i + 0.5, "Volume": volume}
        for i in range(len(bar_times))
    ]
    idx = pd.DatetimeIndex(bar_times, name="Datetime", tz="UTC")
    return pd.DataFrame(rows, index=idx, columns=cols)


def _write_daily(path: Path, rows: list[dict[str, object]]) -> None:
    schema = pa.schema([
        ("ticker", pa.string()),
        ("date", pa.string()),
        ("close", pa.float64()),
        ("stock_splits", pa.float64()),
        ("_ingested_at", pa.string()),
    ])
    path.parent.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(path), pa.Table.from_pylist(rows, schema=schema), mode="overwrite", partition_by=["ticker"])


def _seed_intraday(table_path: Path, lock_path: Path, ticker: str, day: date, ingested_at: datetime,
                   *, count: int = 2, close: float = 100.0, volume: float = 50.0) -> None:
    bars = [
        {
            "ticker": ticker,
            "bar_start": int((_ist(day, 9, 15) + timedelta(minutes=5 * i)).timestamp()),
            "session_date": day.isoformat(),
            "interval_min": 5,
            "open": close + i,
            "high": close + i + 1.0,
            "low": close + i - 1.0,
            "close": close + i + 0.5,
            "volume": volume,
            "source": "yfinance",
            "_run_id": "seed",
            "_ingested_at": ingested_at.isoformat(),
        }
        for i in range(count)
    ]
    intraday_store.upsert_bars(pd.DataFrame(bars), table_path=table_path, lock_path=lock_path)


class Clock:
    def __init__(self, start_utc: datetime):
        self.utc = start_utc
        self.mono = 1000.0

    def advance(self, seconds: float) -> None:
        self.utc += timedelta(seconds=seconds)
        self.mono += seconds

    def now(self) -> datetime:
        return self.utc

    def monotonic(self) -> float:
        return self.mono


def _svc(tmp_path: Path, clock: Clock, fetcher, **kw) -> IntradayLiveService:
    tpath = tmp_path / "bronze" / "prices_intraday"
    ppath = tmp_path / "bronze" / "prices"
    lpath = tmp_path / "bronze" / ".prices_intraday.lock"
    return IntradayLiveService(
        fetcher=fetcher,
        now_fn=clock.now,
        mono_fn=clock.monotonic,
        live_enabled_fn=kw.pop("live_enabled_fn", lambda: True),
        table_path=tpath,
        prices_path=ppath,
        lock_path=lpath,
        **kw,
    )


def test_single_flight_ten_viewers_make_one_call(tmp_path):
    day = date(2026, 12, 24)  # Thursday
    clock = Clock(_ist(day, 10, 0))
    started = threading.Event()
    release = threading.Event()
    calls = []
    calls_lock = threading.Lock()

    def slow_fetch(ticker, start, end):
        with calls_lock:
            calls.append((ticker, start, end))
        started.set()
        release.wait(timeout=5)
        return _bars_frame(ticker, [_ist(day, 9, 15), _ist(day, 9, 55)])

    svc = _svc(tmp_path, clock, slow_fetch)
    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(svc.get, "TCS.NS", 1) for _ in range(10)]
        assert started.wait(timeout=5)
        # Give the others time to arrive while the first fetch is still running.
        wait(futs, timeout=0.5)
        release.set()
        results = [f.result(timeout=5) for f in futs]

    assert len(calls) == 1
    assert all(r.status == "live" and len(r.bars) == 2 for r in results)
    svc.shutdown()


def test_60s_rule_and_forming_bar_never_stored(tmp_path):
    day = date(2026, 12, 24)  # Thursday
    clock = Clock(_ist(day, 10, 1))
    calls = []

    def fetch(ticker, start, end):
        calls.append((ticker, start, end))
        # Bar 09:50 (ends 09:55 -> finished at 10:01) and bar 10:00 (ends 10:05 -> still forming!)
        return _bars_frame(ticker, [_ist(day, 9, 50), _ist(day, 10, 0)])

    svc = _svc(tmp_path, clock, fetch)
    r1 = svc.get("TCS.NS", 1)
    assert len(calls) == 1
    assert len(r1.bars) == 2  # viewer sees both finished and forming bar
    assert r1.market == "open" and r1.status == "live"
    assert r1.next_refresh_at is not None

    # 30 s later -> no call!
    clock.advance(30)
    r2 = svc.get("TCS.NS", 1)
    assert len(calls) == 1 and len(r2.bars) == 2

    # 31 s later (61 s since last fetch) -> fetches again.
    clock.advance(31)
    svc.get("TCS.NS", 1)
    assert len(calls) == 2

    # Flush on shutdown saves ONLY finished bar (09:50), NEVER forming bar (10:00)!
    svc.shutdown()
    stored = intraday_store.read_bars(["TCS.NS"], [day], table_path=tmp_path / "bronze" / "prices_intraday")
    assert len(stored) == 1
    assert int(stored.iloc[0]["bar_start"]) == int(_ist(day, 9, 50).timestamp())


def test_closed_market_and_weekend_next_refresh_at(tmp_path):
    # Friday after close (16:00 IST) with final bars already stored.
    fri = date(2026, 12, 25)
    tpath = tmp_path / "bronze" / "prices_intraday"
    lpath = tmp_path / "bronze" / ".prices_intraday.lock"
    _seed_intraday(tpath, lpath, "TCS.NS", fri, _ist(fri, 15, 50))

    calls = []
    clock = Clock(_ist(fri, 16, 0))
    svc = _svc(tmp_path, clock, lambda *a: calls.append(a))
    r = svc.get("TCS.NS", 1)
    assert calls == []
    assert r.market == "closed" and r.status == "final"
    # Next weekday after Friday is Monday 2026-12-28 09:16 IST.
    assert datetime.fromisoformat(r.next_refresh_at).astimezone(IST) == datetime(2026, 12, 28, 9, 16, tzinfo=IST)

    # Saturday -> also Monday 09:16 IST, zero calls.
    clock.utc = _ist(date(2026, 12, 26), 11, 0)
    clock.mono += 1000
    r_sat = svc.get("TCS.NS", 1)
    assert calls == []
    assert datetime.fromisoformat(r_sat.next_refresh_at).astimezone(IST) == datetime(2026, 12, 28, 9, 16, tzinfo=IST)
    svc.shutdown()


def test_holiday_cooldown_shows_latest_stored_sessions(tmp_path):
    prev = date(2026, 12, 23)
    holiday = date(2026, 12, 24)
    tpath = tmp_path / "bronze" / "prices_intraday"
    lpath = tmp_path / "bronze" / ".prices_intraday.lock"
    _seed_intraday(tpath, lpath, "TCS.NS", prev, _ist(prev, 16, 0))

    calls = []
    clock = Clock(_ist(holiday, 9, 35))

    def empty_fetch(ticker, start, end):
        calls.append((ticker, start, end))
        return pd.DataFrame()

    svc = _svc(tmp_path, clock, empty_fetch)
    r1 = svc.get("TCS.NS", 1)
    assert len(calls) == 1
    assert r1.sessions == [prev.isoformat()]
    assert r1.status == "final"
    # 15-minute cooldown
    next_dt = datetime.fromisoformat(r1.next_refresh_at)
    assert abs((next_dt - clock.utc).total_seconds() - 900) < 2

    # 10 min later -> still in cooldown, no call!
    clock.advance(600)
    r2 = svc.get("TCS.NS", 1)
    assert len(calls) == 1 and r2.sessions == [prev.isoformat()]

    # 6 min later (16 min total) -> retries.
    clock.advance(360)
    svc.get("TCS.NS", 1)
    assert len(calls) == 2
    svc.shutdown()


def test_backoff_schedule_1_2_5_15_min_and_delayed_status(tmp_path):
    day = date(2026, 12, 24)
    clock = Clock(_ist(day, 10, 0))
    calls = []

    def boom(ticker, start, end):
        calls.append(clock.mono)
        raise RuntimeError("rate limit 429")

    svc = _svc(tmp_path, clock, boom)
    expected_steps = [60, 120, 300, 900, 900]
    for step in expected_steps:
        r = svc.get("TCS.NS", 1)
        assert r.status == "delayed"
        assert abs((datetime.fromisoformat(r.next_refresh_at) - clock.utc).total_seconds() - step) < 2
        before = len(calls)
        # Just before backoff expires: no call.
        clock.advance(step - 1)
        r_mid = svc.get("TCS.NS", 1)
        assert len(calls) == before and r_mid.status == "delayed"
        clock.advance(1)
    svc.shutdown()


def test_global_cap_30_calls_per_minute(tmp_path):
    day = date(2026, 12, 24)
    clock = Clock(_ist(day, 10, 0))
    calls = []

    def ok_fetch(ticker, start, end):
        calls.append(ticker)
        return _bars_frame(ticker, [_ist(day, 9, 15)])

    svc = _svc(tmp_path, clock, ok_fetch, global_cap_per_min=30)
    for i in range(30):
        r = svc.get(f"S{i:02d}.NS", 1)
        assert r.status == "live"
    assert len(calls) == 30

    r_capped = svc.get("S30.NS", 1)
    assert len(calls) == 30
    assert r_capped.status == "delayed"
    assert r_capped.next_refresh_at is not None
    svc.shutdown()


def test_flush_cadence_and_retry_on_failure(tmp_path, monkeypatch):
    day = date(2026, 12, 24)
    clock = Clock(_ist(day, 10, 0))
    calls = []

    def fetch(ticker, start, end):
        return _bars_frame(ticker, [_ist(day, 9, 15)])  # ends 09:20, finished at 10:00

    svc = _svc(tmp_path, clock, fetch, flush_interval_s=300.0)
    svc.get("A.NS", 1)
    svc.get("B.NS", 1)
    assert svc.pending_count == 2  # not flushed yet (0s < 300s)

    real_upsert = intraday_store.upsert_bars
    fail_once = {"flag": True}

    def flaky_upsert(df, **kw):
        calls.append(len(df))
        if fail_once["flag"]:
            fail_once["flag"] = False
            raise RuntimeError("transient lock error")
        return real_upsert(df, **kw)

    monkeypatch.setattr(intraday_store, "upsert_bars", flaky_upsert)
    clock.advance(301)
    # Response still succeeds even when flush fails; pending bars kept for retry.
    r = svc.get("A.NS", 1)
    assert r.status == "live"
    assert svc.pending_count == 2

    # Shutdown retries and persists all pending bars in one merge.
    written = svc.shutdown()
    assert written == 2 and svc.pending_count == 0
    assert calls == [2, 2]


def test_job_after_live_viewed_final_session_makes_no_call(load_settings, tmp_path):
    day = date(2026, 12, 24)
    s = load_settings({"CONFIG_STORE_PATH": str(tmp_path / "cfg"), "DELTA_WAREHOUSE_PATH": str(tmp_path / "wh")})
    store.ensure_seeded(env={})
    _write_daily(Path(s.TABLE_PATHS["bronze_prices"]), [
        {"ticker": "^NSEI", "date": day.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(day, 16, 0).isoformat()},
    ])
    tpath = Path(s.TABLE_PATHS["bronze_prices_intraday"])
    lpath = intraday_store.lock_path_for(tpath)
    clock = Clock(_ist(day, 15, 50))

    live_calls = []
    svc = IntradayLiveService(
        fetcher=lambda t, a, b: (live_calls.append((t, a, b)), _bars_frame(t, [_ist(day, 9, 15), _ist(day, 15, 25)]))[1],
        now_fn=clock.now,
        mono_fn=clock.monotonic,
        live_enabled_fn=lambda: True,
        table_path=tpath,
        prices_path=Path(s.TABLE_PATHS["bronze_prices"]),
        lock_path=lpath,
    )
    res = svc.get("TCS.NS", 1)
    assert len(live_calls) == 1
    assert res.status == "final"
    # Session became FINAL => flushed immediately without waiting 5 minutes!
    assert svc.pending_count == 0
    svc.shutdown()

    job_calls = []
    ingest_intraday.run_ingest_intraday(
        tickers=["TCS.NS"],
        run_id="after-live",
        fetcher=lambda *a: job_calls.append(a),
        now_fn=lambda: _ist(day, 18, 0),
        pause_s=0,
    )
    assert job_calls == []


def test_live_switched_off_makes_zero_calls_and_null_next_refresh(tmp_path):
    day = date(2026, 12, 24)
    clock = Clock(_ist(day, 10, 0))
    calls = []
    svc = _svc(tmp_path, clock, lambda *a: calls.append(a), live_enabled_fn=lambda: False)
    r = svc.get("TCS.NS", 1)
    assert calls == []
    assert r.next_refresh_at is None
    assert r.status == "none"
    svc.shutdown()


def test_intraday_endpoint_shapes_roles_and_errors(tmp_path, monkeypatch):
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    make_warehouse(wh_root)
    make_config_store(cfg_root)

    d1, d2 = date(2026, 12, 23), date(2026, 12, 24)
    prices_path = wh_root / "bronze" / "prices"
    _write_daily(prices_path, [
        {"ticker": "^NSEI", "date": d1.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d1, 16, 0).isoformat()},
        {"ticker": "^NSEI", "date": d2.isoformat(), "close": 24100.0, "stock_splits": 0.0, "_ingested_at": _ist(d2, 16, 0).isoformat()},
        {"ticker": "RELIANCE.NS", "date": d1.isoformat(), "close": 2490.0, "stock_splits": 0.0, "_ingested_at": _ist(d1, 16, 0).isoformat()},
        {"ticker": "RELIANCE.NS", "date": d2.isoformat(), "close": 2510.0, "stock_splits": 0.0, "_ingested_at": _ist(d2, 16, 0).isoformat()},
    ])
    tpath = wh_root / "bronze" / "prices_intraday"
    lpath = intraday_store.lock_path_for(tpath)
    _seed_intraday(tpath, lpath, "RELIANCE.NS", d1, _ist(d1, 16, 0), close=2480.0, volume=100.0)
    _seed_intraday(tpath, lpath, "RELIANCE.NS", d2, _ist(d2, 16, 0), close=2500.0, volume=200.0)

    clock = Clock(_ist(d2, 16, 30))
    live = IntradayLiveService(
        fetcher=lambda *a: pd.DataFrame(),
        now_fn=clock.now,
        mono_fn=clock.monotonic,
        live_enabled_fn=lambda: True,
        table_path=tpath,
        prices_path=prices_path,
        lock_path=lpath,
    )
    settings = Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="127.0.0.1",
        username="admin",
        return_origins=("http://localhost:5173",),
    )
    app = create_app(
        settings=settings,
        config_store_path=cfg_root,
        intraday_live=live,
        start_background=False,
    )
    app.state.users.create("viewer1", "viewer", "viewer-pass-123")

    anon = TestClient(app)
    assert anon.get("/api/stocks/RELIANCE/intraday").status_code == 401

    # Sign in as viewer via UI session.
    page = anon.get("/ui/login")
    csrf = re.search(r'name="csrf-token" content="([^"]+)"', page.text).group(1)
    assert anon.post(
        "/ui/login",
        data={"username": "viewer1", "password": "viewer-pass-123", "csrf_token": csrf},
        follow_redirects=False,
    ).status_code == 303

    ui_headers = {"X-FinAiMine-Session-Scope": "ui"}
    r1 = anon.get("/api/stocks/RELIANCE/intraday?sessions=1", headers=ui_headers)
    assert r1.status_code == 200
    body = r1.json()
    assert body["symbol"] == "RELIANCE"
    assert body["source"] == "bronze_prices_intraday"
    assert body["interval_min"] == 5
    assert body["sessions"] == [d2.isoformat()]
    assert body["prev_close"] == 2490.0
    assert body["market"] == "closed"
    assert body["status"] == "final"
    assert len(body["bars"]) == 2
    assert set(body["bars"][0]) == {"t", "open", "high", "low", "close", "volume"}
    assert body["updated_at"] is not None
    assert body["next_refresh_at"] is not None

    r2 = anon.get("/api/stocks/RELIANCE/intraday?sessions=2", headers=ui_headers)
    assert r2.status_code == 200 and r2.json()["sessions"] == [d1.isoformat(), d2.isoformat()]
    assert r2.json()["prev_close"] is None

    assert anon.get("/api/stocks/NOPE/intraday?sessions=1", headers=ui_headers).status_code == 404
    for bad in ("0", "3", "7", "10", "abc"):
        assert anon.get(f"/api/stocks/RELIANCE/intraday?sessions={bad}", headers=ui_headers).status_code == 422

    live.shutdown()


def test_web_process_imports_without_pyspark():
    repo_root = str(Path(__file__).resolve().parents[2])
    code = (
        "import sys; import jobrunner.main; import jobrunner.intraday_live; import etl.intraday_store; "
        "assert 'pyspark' not in sys.modules, 'pyspark was imported!'"
    )
    proc = subprocess.run([sys.executable, "-c", code], cwd=repo_root, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr + proc.stdout


def test_empty_answer_for_a_closed_session_waits_then_asks_again(tmp_path):
    """yfinance hides errors, so an empty answer must not count as "loaded"."""
    day = date(2026, 12, 24)
    _write_daily(tmp_path / "bronze" / "prices", [
        {"ticker": "^NSEI", "date": day.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(day, 16, 0).isoformat()},
    ])
    calls = []
    clock = Clock(_ist(day, 16, 0))

    def fetch(ticker, start, end):
        calls.append(ticker)
        return pd.DataFrame() if len(calls) == 1 else _bars_frame(ticker, [_ist(day, 9, 15), _ist(day, 15, 25)])

    svc = _svc(tmp_path, clock, fetch)
    assert svc.get("TCS.NS", 1).status == "delayed"
    svc.get("TCS.NS", 1)
    assert len(calls) == 1
    clock.utc += timedelta(seconds=61)
    clock.mono += 61
    again = svc.get("TCS.NS", 1)
    assert len(calls) == 2 and again.status == "final" and len(again.bars) == 2
    svc.shutdown()


def test_live_join_newer_ingested_at_wins_per_bar(tmp_path):
    day = date(2026, 12, 24)
    tpath = tmp_path / "bronze" / "prices_intraday"
    lpath = tmp_path / "bronze" / ".prices_intraday.lock"
    b1 = int(_ist(day, 9, 15).timestamp())
    b2 = int(_ist(day, 9, 20).timestamp())
    # Table has b1 newer (t=16:10) and b2 older (t=16:00).
    intraday_store.upsert_bars(pd.DataFrame([
        {
            "ticker": "TCS.NS", "bar_start": b1, "session_date": day.isoformat(), "interval_min": 5,
            "open": 100.0, "high": 101.0, "low": 99.0, "close": 110.0, "volume": 50.0,
            "source": "yfinance", "_run_id": "tbl", "_ingested_at": _ist(day, 16, 10).isoformat(),
        },
        {
            "ticker": "TCS.NS", "bar_start": b2, "session_date": day.isoformat(), "interval_min": 5,
            "open": 100.0, "high": 101.0, "low": 99.0, "close": 200.0, "volume": 50.0,
            "source": "yfinance", "_run_id": "tbl", "_ingested_at": _ist(day, 16, 0).isoformat(),
        },
    ]), table_path=tpath, lock_path=lpath)

    clock = Clock(_ist(day, 16, 20))
    svc = _svc(tmp_path, clock, lambda *a: pd.DataFrame())
    st = svc._state("TCS.NS")
    # Memory has b1 older (t=16:05) and b2 newer (t=16:15).
    st.live_bars[b1] = {
        "ticker": "TCS.NS", "bar_start": b1, "session_date": day.isoformat(), "interval_min": 5,
        "open": 100.0, "high": 101.0, "low": 99.0, "close": 105.0, "volume": 50.0,
        "source": "yfinance", "_run_id": "mem", "_ingested_at": _ist(day, 16, 5).isoformat(),
    }
    st.live_bars[b2] = {
        "ticker": "TCS.NS", "bar_start": b2, "session_date": day.isoformat(), "interval_min": 5,
        "open": 100.0, "high": 101.0, "low": 99.0, "close": 205.0, "volume": 50.0,
        "source": "yfinance", "_run_id": "mem", "_ingested_at": _ist(day, 16, 15).isoformat(),
    }
    res = svc.get("TCS.NS", 1)
    closes = {b.t: b.close for b in res.bars}
    assert closes[b1] == 110.0  # table wins
    assert closes[b2] == 205.0  # memory wins
    svc.shutdown()


def test_live_fetch_spanning_final_session_drops_final_bars(tmp_path):
    d1, d2, d3 = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24)
    tpath = tmp_path / "bronze" / "prices_intraday"
    lpath = tmp_path / "bronze" / ".prices_intraday.lock"
    _write_daily(tmp_path / "bronze" / "prices", [
        {"ticker": "^NSEI", "date": d.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(d, 16, 0).isoformat()}
        for d in (d1, d2, d3)
    ])
    # d2 is already FINAL with close 500.5; d1 and d3 are missing.
    _seed_intraday(tpath, lpath, "TCS.NS", d2, _ist(d2, 16, 0), count=1, close=500.0)
    calls = []

    def span_fetch(ticker, start, end):
        calls.append((start, end))
        # Returns d1, d2 (with overwritten price 999.5), and d3.
        return _bars_frame(ticker, [_ist(d1, 9, 15), _ist(d2, 9, 15), _ist(d3, 9, 15)], base=999.0)

    clock = Clock(_ist(d3, 16, 30))
    svc = _svc(tmp_path, clock, span_fetch)
    res = svc.get("TCS.NS", 5)
    assert calls == [(d1, d3)]
    closes = {b.t: b.close for b in res.bars}
    assert closes[int(_ist(d2, 9, 15).timestamp())] == 500.5
    assert closes[int(_ist(d1, 9, 15).timestamp())] == 999.5
    assert closes[int(_ist(d3, 9, 15).timestamp())] == 1001.5
    svc.shutdown()
    stored_d2 = intraday_store.read_bars(["TCS.NS"], [d2], table_path=tpath)
    assert len(stored_d2) == 1 and stored_d2.iloc[0]["close"] == 500.5


def test_empty_answers_backoff_1_2_5_15_min_until_non_empty(tmp_path):
    day = date(2026, 12, 24)
    _write_daily(tmp_path / "bronze" / "prices", [
        {"ticker": "^NSEI", "date": day.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(day, 16, 0).isoformat()},
    ])
    clock = Clock(_ist(day, 16, 0))
    calls = []
    return_data = {"flag": False}

    def fetch(ticker, start, end):
        calls.append(clock.mono)
        if return_data["flag"]:
            return _bars_frame(ticker, [_ist(day, 9, 15), _ist(day, 15, 25)])
        return pd.DataFrame()

    svc = _svc(tmp_path, clock, fetch)
    for step in (60, 120, 300, 900, 900):
        r = svc.get("TCS.NS", 1)
        assert r.status == "delayed"
        assert abs((datetime.fromisoformat(r.next_refresh_at) - clock.utc).total_seconds() - step) < 2
        clock.advance(step)

    # A non-empty answer resets the error counter.
    return_data["flag"] = True
    r_ok = svc.get("TCS.NS", 1)
    assert r_ok.status == "final" and len(r_ok.bars) == 2
    assert svc._state("TCS.NS").error_count == 0
    svc.shutdown()


def test_single_flight_after_timeout_blocks_second_fetch_and_keeps_late_bars(tmp_path):
    day = date(2026, 12, 24)
    _write_daily(tmp_path / "bronze" / "prices", [
        {"ticker": "^NSEI", "date": day.isoformat(), "close": 24000.0, "stock_splits": 0.0, "_ingested_at": _ist(day, 16, 0).isoformat()},
    ])
    clock = Clock(_ist(day, 10, 0))
    release = threading.Event()
    calls = []

    def slow_fetch(ticker, start, end):
        calls.append(ticker)
        release.wait(timeout=5)
        return _bars_frame(ticker, [_ist(day, 9, 15), _ist(day, 9, 55)], base=300.0)

    svc = _svc(tmp_path, clock, slow_fetch, timeout_s=0.1)
    r1 = svc.get("TCS.NS", 1)
    assert r1.status == "delayed" and len(calls) == 1

    # Advance well past backoff while worker is STILL running: no second fetch starts.
    clock.advance(120)
    r2 = svc.get("TCS.NS", 1)
    assert r2.status == "delayed" and len(calls) == 1

    # Release the timed-out worker; done callback clears inflight mark and keeps its good bars.
    release.set()
    deadline = threading.Event()
    for _ in range(50):
        if not svc._has_inflight(svc._state("TCS.NS")):
            break
        deadline.wait(0.02)
    assert not svc._has_inflight(svc._state("TCS.NS"))

    r3 = svc.get("TCS.NS", 1)
    assert len(r3.bars) == 2 and r3.bars[0].close == 300.5
    svc.shutdown()


def test_background_flush_writes_without_viewers_and_retries_after_error(tmp_path, monkeypatch, caplog):
    day = date(2026, 12, 24)
    tpath = tmp_path / "bronze" / "prices_intraday"
    clock = Clock(_ist(day, 10, 0))
    fetch_calls = []

    def fetch(ticker, start, end):
        fetch_calls.append(ticker)
        return _bars_frame(ticker, [_ist(day, 9, 15)])  # ends 09:20, finished at 10:00

    svc = _svc(tmp_path, clock, fetch, flush_interval_s=0.12)
    real_upsert = intraday_store.upsert_bars
    state = {"calls": 0}
    flushed = threading.Event()

    def flaky_upsert(df, **kw):
        state["calls"] += 1
        if state["calls"] == 1:
            raise RuntimeError("transient flush failure")
        written = real_upsert(df, **kw)
        flushed.set()
        return written

    monkeypatch.setattr(intraday_store, "upsert_bars", flaky_upsert)
    svc.start()
    try:
        svc.get("A.NS", 1)
        assert svc.pending_count == 1 and len(fetch_calls) == 1
        # Do NOT call svc.get again; background thread must retry after error and flush to Delta.
        with caplog.at_level("ERROR", logger="jobrunner.intraday_live"):
            assert flushed.wait(timeout=3.0)
        assert state["calls"] >= 2
        assert len(fetch_calls) == 1  # background flush never calls Yahoo
        assert "Failed to flush" in caplog.text
        stored = intraday_store.read_bars(["A.NS"], [day], table_path=tpath)
        assert len(stored) == 1
    finally:
        svc.shutdown()


def test_app_lifespan_starts_and_stops_flush_thread(tmp_path):
    cfg_root = tmp_path / "cfg"
    make_config_store(cfg_root)

    class SpyLive(IntradayLiveService):
        def __init__(self):
            super().__init__(table_path=tmp_path / "t", prices_path=tmp_path / "p", lock_path=tmp_path / ".l")
            self.events = []

        def start(self) -> None:
            self.events.append("start")

        def shutdown(self) -> int:
            self.events.append("shutdown")
            return 0

    def make_settings(sub: str) -> Settings:
        return Settings(
            password=TEST_PASSWORD,
            secret_key="s" * 40,
            state_dir=tmp_path / sub,
            repo_dir=Path(__file__).resolve().parents[2],
            log_retention_days=90,
            lock_wait_s=600,
            spark_master_ui_url="http://spark-master:9080",
            server_host="127.0.0.1",
            username="admin",
            return_origins=("http://localhost:5173",),
        )

    class _NoopQueue:
        current_run_id = None
        queue_length = 0
        async def start(self): pass
        async def stop(self): pass

    class _NoopSched:
        def start(self): pass
        def shutdown(self): pass

    class _NoopSql:
        state = "stopped"
        async def start(self): pass
        async def stop(self): pass

    spy_off = SpyLive()
    app_off = create_app(
        settings=make_settings("s_off"),
        config_store_path=cfg_root,
        intraday_live=spy_off,
        start_background=False,
    )
    with TestClient(app_off):
        assert spy_off.events == []
    assert spy_off.events == ["shutdown"]

    spy_on = SpyLive()
    app_on = create_app(
        settings=make_settings("s_on"),
        queue=_NoopQueue(),
        scheduler=_NoopSched(),
        sql_engine=_NoopSql(),
        config_store_path=cfg_root,
        intraday_live=spy_on,
        start_background=True,
    )
    with TestClient(app_on):
        assert spy_on.events == ["start"]
    assert spy_on.events == ["start", "shutdown"]


def _open_market_daily(tmp_path, day):
    _write_daily(tmp_path / "bronze" / "prices", [
        {"ticker": "^NSEI", "date": day.isoformat(), "close": 24000.0, "stock_splits": 0.0,
         "_ingested_at": _ist(day, 16, 0).isoformat()},
    ])


def test_no_second_fetch_between_a_late_answer_and_its_bars_being_stored(tmp_path):
    day = date(2026, 12, 24)
    _open_market_daily(tmp_path, day)
    clock = Clock(_ist(day, 10, 0))
    release, absorbing, go_on = threading.Event(), threading.Event(), threading.Event()
    calls = []

    def slow_fetch(ticker, start, end):
        calls.append(ticker)
        release.wait(timeout=5)
        return _bars_frame(ticker, [_ist(day, 9, 55)], base=300.0)

    svc = _svc(tmp_path, clock, slow_fetch, timeout_s=0.1)
    real_absorb = svc._absorb_frame

    def held_absorb(*args, **kw):
        absorbing.set()
        go_on.wait(timeout=5)
        return real_absorb(*args, **kw)

    svc._absorb_frame = held_absorb
    svc.get("TCS.NS", 1)
    clock.advance(120)
    release.set()
    assert absorbing.wait(timeout=5)
    assert svc.get("TCS.NS", 1).status == "delayed"
    assert len(calls) == 1
    go_on.set()
    svc.shutdown()


def test_an_older_answer_never_replaces_newer_bars(tmp_path):
    day = date(2026, 12, 24)
    svc = _svc(tmp_path, Clock(_ist(day, 10, 0)), lambda *a: None)
    st = svc._state("TCS.NS")
    bar = [_ist(day, 9, 30)]
    svc._absorb_frame(st, "TCS.NS", _bars_frame("TCS.NS", bar, base=200.0), _ist(day, 10, 5), set(), (day, day))
    svc._absorb_frame(st, "TCS.NS", _bars_frame("TCS.NS", bar, base=100.0), _ist(day, 10, 0), set(), (day, day))
    assert [r["close"] for r in st.live_bars.values()] == [200.5]
    assert [r["close"] for r in svc._pending.values()] == [200.5]
    svc.shutdown()


def test_answer_arriving_after_shutdown_is_still_saved_with_the_time_it_was_asked_for(tmp_path):
    day = date(2026, 12, 24)
    _open_market_daily(tmp_path, day)
    clock = Clock(_ist(day, 10, 0))
    release = threading.Event()

    def slow_fetch(ticker, start, end):
        release.wait(timeout=5)
        return _bars_frame(ticker, [_ist(day, 9, 15)], base=300.0)

    svc = _svc(tmp_path, clock, slow_fetch, timeout_s=0.1)
    svc.get("TCS.NS", 1)
    clock.advance(6 * 3600)
    svc.shutdown()
    release.set()
    svc._executor.shutdown(wait=True)
    stored = intraday_store.read_bars(["TCS.NS"], [day], table_path=tmp_path / "bronze" / "prices_intraday")
    assert stored["close"].tolist() == [300.5]
    assert intraday_store.parse_iso_utc(stored.iloc[0]["_ingested_at"]) == _ist(day, 10, 0)


@pytest.mark.parametrize("already_stored", [False, True])
def test_empty_answer_after_todays_bars_keeps_them_and_backs_off(tmp_path, already_stored):
    prev, day = date(2026, 12, 23), date(2026, 12, 24)
    tpath = tmp_path / "bronze" / "prices_intraday"
    lpath = tmp_path / "bronze" / ".prices_intraday.lock"
    _seed_intraday(tpath, lpath, "TCS.NS", prev, _ist(prev, 16, 0))
    if already_stored:
        _seed_intraday(tpath, lpath, "TCS.NS", day, _ist(day, 10, 0))
    clock = Clock(_ist(day, 10, 0))
    answers = [] if already_stored else [_bars_frame("TCS.NS", [_ist(day, 9, 15), _ist(day, 9, 20)])]
    svc = _svc(tmp_path, clock, lambda *a: answers.pop() if answers else pd.DataFrame())
    if not already_stored:
        assert svc.get("TCS.NS", 1).status == "live"
        clock.advance(61)
    res = svc.get("TCS.NS", 1)
    assert res.sessions == [day.isoformat()] and len(res.bars) == 2
    assert res.status == "delayed"
    assert abs((datetime.fromisoformat(res.next_refresh_at) - clock.utc).total_seconds() - 60) < 2
    svc.shutdown()


def test_answer_within_the_timeout_but_after_shutdown_is_saved(tmp_path):
    day = date(2026, 12, 24)
    _open_market_daily(tmp_path, day)
    asked, release = threading.Event(), threading.Event()

    def fetch(ticker, start, end):
        asked.set()
        release.wait(timeout=5)
        return _bars_frame(ticker, [_ist(day, 9, 15)], base=300.0)

    svc = _svc(tmp_path, Clock(_ist(day, 10, 0)), fetch)
    with ThreadPoolExecutor(1) as pool:
        viewer = pool.submit(svc.get, "TCS.NS", 1)
        assert asked.wait(timeout=5)
        svc.shutdown()
        release.set()
        assert len(viewer.result(timeout=10).bars) == 1
    assert svc.pending_count == 0
    stored = intraday_store.read_bars(["TCS.NS"], [day], table_path=tmp_path / "bronze" / "prices_intraday")
    assert stored["close"].tolist() == [300.5]


def test_empty_answer_before_half_past_nine_also_backs_off_when_bars_exist(tmp_path):
    day = date(2026, 12, 24)
    _open_market_daily(tmp_path, day)
    clock = Clock(_ist(day, 9, 23))
    answers = [_bars_frame("TCS.NS", [_ist(day, 9, 15)])]
    svc = _svc(tmp_path, clock, lambda *a: answers.pop() if answers else pd.DataFrame())
    assert svc.get("TCS.NS", 1).status == "live"
    clock.advance(61)
    res = svc.get("TCS.NS", 1)
    assert res.status == "delayed" and len(res.bars) == 1
    svc.shutdown()


@pytest.mark.parametrize("answer_day, closes", [(22, [500.5]), (23, [501.5])], ids=["part of the day", "day missing"])
@pytest.mark.parametrize("flushed_before", [True, False])
def test_split_refetch_is_not_undone_by_bars_held_in_memory(tmp_path, flushed_before, answer_day, closes):
    d1, d2 = date(2026, 12, 22), date(2026, 12, 23)
    tpath = tmp_path / "bronze" / "prices_intraday"
    lpath = tmp_path / "bronze" / ".prices_intraday.lock"
    _open_market_daily(tmp_path, d1)
    clock = Clock(_ist(d1, 10, 0))
    svc = _svc(tmp_path, clock, lambda *a: _bars_frame("TCS.NS", [_ist(d1, 9, 15), _ist(d1, 9, 20), _ist(d1, 10, 0)], base=1000.0))
    assert len(svc.get("TCS.NS", 1).bars) == 3  # the last bar is still forming
    if flushed_before:
        assert svc.flush(force=True) == 2

    # The next evening the job replaces the session, and its answer holds only one bar.
    clock.utc = _ist(d2, 19, 0)
    svc._live_enabled_fn = lambda: False
    replaced = _bars_frame("TCS.NS", [_ist(date(2026, 12, answer_day), 9, 15)], base=closes[0] - 0.5)
    intraday_store.upsert_bars(
        intraday_store.parse_yf_intraday_frame(replaced, ["TCS.NS"], run_id="job", ingested_at=clock.utc.isoformat()),
        split_replace={"TCS.NS": d2}, table_path=tpath, lock_path=lpath,
    )
    assert [b.close for b in svc.get("TCS.NS", 5).bars] == closes
    svc.shutdown()
    assert intraday_store.read_bars(["TCS.NS"], [d1, d2], table_path=tpath)["close"].tolist() == closes


def test_flushed_bars_leave_memory_but_stay_on_the_chart(tmp_path):
    day = date(2026, 12, 24)
    _open_market_daily(tmp_path, day)
    clock = Clock(_ist(day, 10, 0))
    svc = _svc(tmp_path, clock, lambda *a: _bars_frame("TCS.NS", [_ist(day, 9, 15), _ist(day, 10, 0)]))
    assert len(svc.get("TCS.NS", 1).bars) == 2
    svc.flush(force=True)
    assert len(svc._state("TCS.NS").live_bars) == 1  # only the bar still forming
    assert len(svc.get("TCS.NS", 1).bars) == 2
    svc.shutdown()


def test_answer_landing_at_the_moment_of_the_timeout_leaves_no_error(tmp_path):
    day = date(2026, 12, 24)
    _open_market_daily(tmp_path, day)
    release = threading.Event()

    def fetch(ticker, start, end):
        release.wait(timeout=5)
        return _bars_frame(ticker, [_ist(day, 9, 15)])

    svc = _svc(tmp_path, Clock(_ist(day, 10, 0)), fetch, timeout_s=0.1)
    real_submit = svc._executor.submit

    def submit(*args):
        future = real_submit(*args)
        real_cancel = future.cancel

        def cancel():
            release.set()
            wait([future], timeout=5)
            return real_cancel()

        future.cancel = cancel
        return future

    svc._executor.submit = submit
    res = svc.get("TCS.NS", 1)
    assert res.status == "live" and len(res.bars) == 1
    assert svc._state("TCS.NS").error_count == 0 and not svc._has_inflight(svc._state("TCS.NS"))
    svc.shutdown()


def test_bars_fetched_just_before_midnight_are_saved_just_after(tmp_path, monkeypatch):
    day = date(2026, 12, 23)
    _open_market_daily(tmp_path, day)
    clock = Clock(_ist(day, 23, 59, 59))
    svc = _svc(tmp_path, clock, lambda *a: _bars_frame("TCS.NS", [_ist(day, 9, 15), _ist(day, 15, 25)]))
    real_upsert = intraday_store.upsert_bars
    monkeypatch.setattr(intraday_store, "upsert_bars", lambda *a, **kw: 1 / 0)
    assert len(svc.get("TCS.NS", 1).bars) == 2  # the save fails, so the bars stay in memory
    clock.advance(2)
    assert len(svc.get("TCS.NS", 1).bars) == 2
    monkeypatch.setattr(intraday_store, "upsert_bars", real_upsert)
    assert svc.flush(force=True) == 2
    assert len(svc.get("TCS.NS", 1).bars) == 2
    svc.shutdown()
