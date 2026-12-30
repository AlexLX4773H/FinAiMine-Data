"""Tests for daily USD/INR exchange rate ingestion."""

from datetime import datetime, timezone
import logging
from pathlib import Path

import pandas as pd
import pytest

from config import store
from config.spark_config import read_delta_table, upsert_delta_table


LONDON_TZ = "Europe/London"


def _make_hist(rows: list[tuple[str, float | None]], tz: str = LONDON_TZ) -> pd.DataFrame:
    """Build a yfinance-style daily FX frame with a Europe/London midnight index."""
    idx = pd.DatetimeIndex([pd.Timestamp(d, tz=tz) for d, _ in rows], name="Date")
    closes = [r for _, r in rows]
    return pd.DataFrame(
        {
            "Open": closes,
            "High": closes,
            "Low": closes,
            "Close": closes,
            "Adj Close": closes,
            "Volume": [0] * len(rows),
            "Dividends": [0.0] * len(rows),
            "Stock Splits": [0.0] * len(rows),
        },
        index=idx,
    )


def _fx_module():
    from etl import ingest_fx_rates

    return ingest_fx_rates


@pytest.mark.parametrize(
    "now,expected_dates",
    [
        # Winter (GMT, UTC+0): just before and exactly at London midnight
        (datetime(2026, 12, 30, 23, 59, 59, tzinfo=timezone.utc), ["2026-12-28", "2026-12-29"]),
        (datetime(2026, 12, 31, 0, 0, 0, tzinfo=timezone.utc), ["2026-12-28", "2026-12-29", "2026-12-30"]),
    ],
)
def test_winter_london_midnight_excludes_unfinished_day(load_settings, now, expected_dates):
    cfg = load_settings({"MARKET": "IN"})
    fx = _fx_module()
    hist = _make_hist([
        ("2026-12-28", 85.10),
        ("2026-12-29", 85.20),
        ("2026-12-30", 85.30),
        ("2026-12-31", 85.40),
    ])

    result = fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: hist)

    assert sorted(result["rate_date"].tolist()) == expected_dates
    bronze = read_delta_table(cfg.TABLE_PATHS["bronze_fx_rates"]).sort_values("rate_date")
    silver = read_delta_table(cfg.TABLE_PATHS["silver_fx_rates"]).sort_values("rate_date")
    assert bronze["rate_date"].tolist() == expected_dates
    assert silver["rate_date"].tolist() == expected_dates
    assert set(bronze["base"]) == {"USD"}
    assert set(bronze["quote"]) == {"INR"}
    assert list(bronze.columns) == [
        "rate_date", "base", "quote", "rate", "source", "_run_id", "_ingested_at",
    ]
    assert list(silver.columns) == list(bronze.columns)


@pytest.mark.parametrize(
    "now,expected_dates",
    [
        # Summer (BST, UTC+1): 22:59:59 UTC is 23:59:59 BST; 23:00:00 UTC is 00:00:00 BST next day
        (datetime(2026, 7, 15, 22, 59, 59, tzinfo=timezone.utc), ["2026-07-13", "2026-07-14"]),
        (datetime(2026, 7, 15, 23, 0, 0, tzinfo=timezone.utc), ["2026-07-13", "2026-07-14", "2026-07-15"]),
    ],
)
def test_summer_london_midnight_excludes_unfinished_day(load_settings, now, expected_dates):
    cfg = load_settings({"MARKET": "US"})
    fx = _fx_module()
    hist = _make_hist([
        ("2026-07-13", 84.10),
        ("2026-07-14", 84.20),
        ("2026-07-15", 84.30),
        ("2026-07-16", 84.40),
    ])

    result = fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: hist)

    assert sorted(result["rate_date"].tolist()) == expected_dates
    bronze = read_delta_table(cfg.TABLE_PATHS["bronze_fx_rates"]).sort_values("rate_date")
    silver = read_delta_table(cfg.TABLE_PATHS["silver_fx_rates"]).sort_values("rate_date")
    assert bronze["rate_date"].tolist() == expected_dates
    assert silver["rate_date"].tolist() == expected_dates


def test_summer_utc_timestamp_converts_to_london_date(load_settings):
    load_settings({"MARKET": "IN"})
    fx = _fx_module()
    # 2026-07-14 23:00:00+00:00 is midnight 2026-07-15 in Europe/London (BST)
    idx = pd.DatetimeIndex([
        pd.Timestamp("2026-07-13 23:00:00+00:00"),
        pd.Timestamp("2026-07-14 23:00:00+00:00"),
    ])
    hist = pd.DataFrame({"Close": [84.1, 84.2]}, index=idx)
    now = datetime(2026, 7, 15, 12, 0, 0, tzinfo=timezone.utc)

    result = fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: hist)

    assert result["rate_date"].tolist() == ["2026-07-14"]


def test_invalid_rates_are_dropped_and_logged_with_date(load_settings, caplog):
    cfg = load_settings({"MARKET": "IN"})
    fx = _fx_module()
    hist = _make_hist([
        ("2026-12-20", 20.0),          # boundary accepted
        ("2026-12-21", 19.99),         # below min rejected
        ("2026-12-22", 0.0),           # zero rejected
        ("2026-12-23", -85.0),         # negative rejected
        ("2026-12-24", float("nan")),  # null rejected
        ("2026-12-25", float("inf")),  # non-finite rejected
        ("2026-12-26", float("-inf")), # non-finite rejected
        ("2026-12-27", 300.01),        # above max rejected
        ("2026-12-28", 300.0),         # boundary accepted
        ("2026-12-29", 90.5),          # valid
    ])
    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)

    with caplog.at_level(logging.WARNING, logger="etl.ingest_fx_rates"):
        result = fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: hist)

    assert result["rate_date"].tolist() == ["2026-12-20", "2026-12-28", "2026-12-29"]
    assert result["rate"].tolist() == [20.0, 300.0, 90.5]
    bronze = read_delta_table(cfg.TABLE_PATHS["bronze_fx_rates"]).sort_values("rate_date")
    assert bronze["rate_date"].tolist() == ["2026-12-20", "2026-12-28", "2026-12-29"]
    assert (bronze["rate"] != 0.0).all()

    logged = "\n".join(rec.getMessage() for rec in caplog.records)
    for bad_date in (
        "2026-12-21", "2026-12-22", "2026-12-23",
        "2026-12-24", "2026-12-25", "2026-12-26", "2026-12-27",
    ):
        assert bad_date in logged


def test_rerun_adds_no_rows(load_settings):
    cfg = load_settings({"MARKET": "IN"})
    fx = _fx_module()
    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)
    hist = _make_hist([
        ("2026-12-28", 85.10),
        ("2026-12-29", 85.20),
        ("2026-12-30", 85.30),
    ])

    fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: hist)
    fx.run_ingest_fx_rates(run_id="r2", now=now, fetcher=lambda start, end: hist)

    bronze = read_delta_table(cfg.TABLE_PATHS["bronze_fx_rates"]).sort_values("rate_date")
    silver = read_delta_table(cfg.TABLE_PATHS["silver_fx_rates"]).sort_values("rate_date")
    assert len(bronze) == 2
    assert len(silver) == 2
    assert bronze["rate_date"].tolist() == ["2026-12-28", "2026-12-29"]
    assert silver["rate_date"].tolist() == ["2026-12-28", "2026-12-29"]


def test_fetch_window_empty_incremental_and_backfill(load_settings, monkeypatch):
    load_settings({"MARKET": "IN"})
    fx = _fx_module()
    calls: list[dict] = []

    class _FakeTicker:
        def __init__(self, symbol):
            assert symbol == "USDINR=X"

        def history(self, **kwargs):
            calls.append(kwargs)
            return _make_hist([("2026-12-29", 85.20), ("2026-12-30", 85.30)])

    monkeypatch.setattr(fx.yf, "Ticker", _FakeTicker)
    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)

    # Empty table -> 10y
    fx.run_ingest_fx_rates(run_id="r1", now=now)
    assert calls[-1] == {"period": "10y", "interval": "1d", "auto_adjust": False}

    # Populated table -> 7 days before newest stored rate_date (2026-12-29 - 7d = 2026-12-22)
    fx.run_ingest_fx_rates(run_id="r2", now=now)
    assert calls[-1] == {
        "start": "2026-12-22",
        "end": "2026-12-31",
        "interval": "1d",
        "auto_adjust": False,
    }

    # Explicit backfill=True -> 10y again
    fx.run_ingest_fx_rates(run_id="r3", backfill=True, now=now)
    assert calls[-1] == {"period": "10y", "interval": "1d", "auto_adjust": False}


def test_silver_catches_up_missing_rows_from_bronze(load_settings):
    cfg = load_settings({"MARKET": "IN"})
    fx = _fx_module()
    # Simulate an earlier run that wrote Bronze and stopped before writing Silver
    seed = fx.fx_frame([
        {
            "rate_date": "2026-12-01",
            "base": "USD",
            "quote": "INR",
            "rate": 84.50,
            "source": "yfinance",
            "_run_id": "old",
            "_ingested_at": "2026-12-02T00:00:00+00:00",
        },
        {
            "rate_date": "2026-12-28",
            "base": "USD",
            "quote": "INR",
            "rate": 85.10,
            "source": "yfinance",
            "_run_id": "old",
            "_ingested_at": "2026-12-29T00:00:00+00:00",
        },
    ])
    upsert_delta_table(seed, cfg.TABLE_PATHS["bronze_fx_rates"], fx.FX_KEYS)
    # Silver only has 2026-12-28; lacks 2026-12-01 which is older than the 7-day fetch window
    upsert_delta_table(seed.iloc[[1]], cfg.TABLE_PATHS["silver_fx_rates"], fx.FX_KEYS)

    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)
    hist = _make_hist([("2026-12-28", 85.10), ("2026-12-29", 85.20)])
    fx.run_ingest_fx_rates(run_id="r2", now=now, fetcher=lambda start, end: hist)

    silver = read_delta_table(cfg.TABLE_PATHS["silver_fx_rates"]).sort_values("rate_date")
    assert silver["rate_date"].tolist() == ["2026-12-01", "2026-12-28", "2026-12-29"]
    assert silver["rate"].tolist() == [84.50, 85.10, 85.20]


def test_silver_takes_a_rate_corrected_in_bronze_only(load_settings):
    cfg = load_settings({"MARKET": "IN"})
    fx = _fx_module()
    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)
    old = _make_hist([("2016-12-30", 67.93), ("2026-12-28", 85.10)])
    fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: old)
    bronze = read_delta_table(cfg.TABLE_PATHS["bronze_fx_rates"])
    fixed = bronze[bronze["rate_date"] == "2016-12-30"].assign(rate=82.01)
    upsert_delta_table(fx.fx_frame(fixed.to_dict(orient="records")), cfg.TABLE_PATHS["bronze_fx_rates"], fx.FX_KEYS)

    fx.run_ingest_fx_rates(run_id="r2", now=now, fetcher=lambda start, end: _make_hist([("2026-12-29", 85.20)]))
    silver = read_delta_table(cfg.TABLE_PATHS["silver_fx_rates"]).set_index("rate_date")["rate"]
    assert silver.to_dict() == {"2016-12-30": 82.01, "2026-12-28": 85.10, "2026-12-29": 85.20}


def test_rows_without_dates_are_refused(load_settings):
    load_settings({"MARKET": "US"})
    fx = _fx_module()
    with pytest.raises(RuntimeError, match="without dates"):
        fx.run_ingest_fx_rates(run_id="r1", fetcher=lambda start, end: pd.DataFrame({"Close": [94.5, 95.5]}))


@pytest.mark.parametrize("market,prefix,other_prefix", [("IN", "", "us_"), ("US", "us_", "")])
def test_country_isolation(load_settings, tmp_path, market, prefix, other_prefix):
    cfg = load_settings({"MARKET": market})
    fx = _fx_module()
    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)
    hist = _make_hist([("2026-12-29", 85.20)])

    fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: hist)

    wh = tmp_path / "wh"
    assert (wh / f"{prefix}bronze" / "fx_rates" / "_delta_log").is_dir()
    assert (wh / f"{prefix}silver" / "fx_rates" / "_delta_log").is_dir()
    assert not (wh / f"{other_prefix}bronze" / "fx_rates").exists()
    assert not (wh / f"{other_prefix}silver" / "fx_rates").exists()
    state = store.load_state("fx_rates")
    assert state.last_attempt is not None and state.last_attempt.status == "succeeded"
    assert state.last_success is not None and state.last_success.rows == 1
    assert cfg.TABLE_PATHS["bronze_fx_rates"].endswith(str(Path(f"{prefix}bronze") / "fx_rates"))


def test_failed_download_keeps_old_rows_records_failure_and_raises(load_settings):
    cfg = load_settings({"MARKET": "IN"})
    fx = _fx_module()
    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)
    good = _make_hist([("2026-12-28", 85.10)])
    fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: good)

    def boom(start, end):
        raise ConnectionError("network down")

    with pytest.raises(ConnectionError, match="network down"):
        fx.run_ingest_fx_rates(run_id="r2", now=now, fetcher=boom)

    bronze = read_delta_table(cfg.TABLE_PATHS["bronze_fx_rates"])
    silver = read_delta_table(cfg.TABLE_PATHS["silver_fx_rates"])
    assert bronze["rate_date"].tolist() == ["2026-12-28"]
    assert silver["rate_date"].tolist() == ["2026-12-28"]
    state = store.load_state("fx_rates")
    assert state.last_attempt is not None and state.last_attempt.status == "failed"
    assert "network down" in (state.last_attempt.error or "")
    assert state.last_success is not None and state.last_success.run_id == "r1"


@pytest.mark.parametrize("bad_result", [None, pd.DataFrame(), pd.DataFrame({"Open": [85.0]})])
def test_empty_answer_counts_as_failure(load_settings, bad_result):
    cfg = load_settings({"MARKET": "US"})
    fx = _fx_module()
    now = datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc)
    good = _make_hist([("2026-12-28", 85.10)])
    fx.run_ingest_fx_rates(run_id="r1", now=now, fetcher=lambda start, end: good)

    with pytest.raises(RuntimeError):
        fx.run_ingest_fx_rates(run_id="r2", now=now, fetcher=lambda start, end: bad_result)

    assert read_delta_table(cfg.TABLE_PATHS["bronze_fx_rates"])["rate_date"].tolist() == ["2026-12-28"]
    assert read_delta_table(cfg.TABLE_PATHS["silver_fx_rates"])["rate_date"].tolist() == ["2026-12-28"]
    state = store.load_state("fx_rates")
    assert state.last_attempt is not None and state.last_attempt.status == "failed"


def test_main_backfill_and_failure_returns_normally(load_settings, monkeypatch, caplog):
    load_settings({"MARKET": "IN"})
    fx = _fx_module()
    seen: list[bool] = []

    def fake_run(run_id=None, backfill=False):
        seen.append(backfill)
        raise RuntimeError("yahoo down")

    monkeypatch.setattr(fx, "run_ingest_fx_rates", fake_run)
    with caplog.at_level(logging.WARNING, logger="etl.ingest_fx_rates"):
        fx.main(["--backfill"])

    assert seen == [True]
    assert "yahoo down" in "\n".join(rec.getMessage() for rec in caplog.records)
