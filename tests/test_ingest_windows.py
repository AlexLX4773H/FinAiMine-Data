"""Ingests fetch only what each stock, fund or market still needs (NEW_PLAN_06 Task 3)."""

import logging
from datetime import date, datetime, time, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

import run_pipeline
from config import spark_config, store
from config.markets import IN
from config.store import KeyRange, SourceState
from etl import ingest_bhavcopy, ingest_mutual_funds, ingest_news, ingest_prices, intraday_store, run_state
from jobrunner.jobs import JOBS, pipeline_steps
from scripts import check_sources

TODAY = date(2026, 12, 9)          # a Wednesday
FIELDS = ["Open", "High", "Low", "Close", "Adj Close", "Volume", "Dividends", "Stock Splits"]


@pytest.fixture
def cfg(load_settings, tmp_path, monkeypatch):
    # tmp_path is local to this process, so a Spark cluster (DELTA_ENGINE=spark in the image) can't use it.
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    s = load_settings({"CONFIG_STORE_PATH": str(tmp_path / "cfg")})
    monkeypatch.setattr(run_state, "market_today", lambda market=None: TODAY)
    monkeypatch.setattr(
        ingest_prices,
        "_now_utc",
        lambda: datetime.combine(TODAY, time(16, 0), tzinfo=IN.tz).astimezone(timezone.utc),
    )
    store.ensure_seeded(env={})
    return s


def _set(name, old, new):
    text, tag = store.read_text(name)
    assert old in text
    store.save_text(name, text.replace(old, new), if_match=tag, who="test")


class FakeYahoo:
    """yf.download stand-in: one row on the first and one on the last day asked for, per ticker with data."""

    def __init__(self, missing=()):
        self.calls = []
        self.missing = set(missing)

    def __call__(self, tickers, period=None, start=None, end=None, **kw):
        self.calls.append({"tickers": sorted(tickers), "period": period, "start": start, "end": end})
        if period:
            days = [pd.Timestamp(TODAY - timedelta(days=30)), pd.Timestamp(TODAY)]
        else:
            days = [pd.Timestamp(start), pd.Timestamp(end) - pd.Timedelta(days=1)]
        cols = pd.MultiIndex.from_product([tickers, FIELDS])
        frame = pd.DataFrame(np.nan, index=pd.DatetimeIndex(days, name="Date"), columns=cols)
        for t in tickers:
            if t not in self.missing:
                frame[(t, "Close")] = 100.0
                frame[(t, "Adj Close")] = 100.0
                frame[(t, "Volume")] = 1000.0
        return frame


@pytest.fixture
def yahoo(monkeypatch):
    fake = FakeYahoo()
    monkeypatch.setattr(ingest_prices.yf, "download", fake)
    return fake


@pytest.fixture
def upserts(monkeypatch):
    written = []
    monkeypatch.setattr(ingest_prices, "upsert_delta_table", lambda df, path, **kw: written.append(df.copy()))
    monkeypatch.setattr(ingest_mutual_funds, "upsert_delta_table", lambda df, path, **kw: written.append(df.copy()))
    monkeypatch.setattr(ingest_bhavcopy, "upsert_delta_table", lambda df, path, **kw: written.append(df.copy()))
    return written


KNOWN_TCS = {"TCS.NS": KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))}


# ------------------------------------------------------------------ prices
def test_new_and_known_tickers_get_their_own_windows(cfg, yahoo, upserts):
    store.save_state("prices", SourceState(source="prices", keys=dict(KNOWN_TCS)))
    ingest_prices.run_ingest_prices(tickers=["TCS.NS", "INFY.NS"], run_id="r1")
    calls = sorted((c["tickers"][0], c["start"], c["end"]) for c in yahoo.calls)
    assert calls == [("INFY.NS", "2016-12-09", "2026-12-10"),
                     ("TCS.NS", "2016-12-09", "2021-12-09"),
                     ("TCS.NS", "2026-12-03", "2026-12-10")]
    keys = store.load_state("prices").keys
    assert keys["TCS.NS"] == KeyRange(covered_from=date(2016, 12, 9), last_date=TODAY)
    assert keys["INFY.NS"] == KeyRange(covered_from=date(2016, 12, 9), last_date=TODAY)


@pytest.fixture
def indian_history(cfg, monkeypatch):
    old = KeyRange(covered_from=date(2015, 1, 1), last_date=TODAY - timedelta(days=1))
    store.save_state("prices", SourceState(source="prices", keys={"TCS.NS": old, "INFY.NS": old}))
    days = ["2014-01-01", "2015-01-01", "2026-12-08"]
    bronze = pd.DataFrame({"ticker": "TCS.NS", "date": days, "close": 100.0})
    monkeypatch.setattr(ingest_prices, "read_delta_table", lambda *a, **kw: bronze.copy())
    return days


@pytest.mark.parametrize("field,value,period", [
    ("Dividends", 2.0, None), ("Stock Splits", 2.0, None), ("Stock Splits", 1.281, "1mo"),
])
def test_indian_event_reloads_only_affected_stock(indian_history, upserts, monkeypatch, field, value, period):
    calls = []

    def download(tickers, start=None, end=None, period=None, **kw):
        calls.append((tickers, start, end, period))
        days = indian_history + [TODAY.isoformat()] if len(calls) > 1 else [TODAY.isoformat()]
        frame = pd.DataFrame(80.0, index=pd.to_datetime(days),
                             columns=pd.MultiIndex.from_product([tickers, ["Close", "Adj Close"]]))
        frame.loc[frame.index[-1], ("TCS.NS", field)] = value
        return frame

    monkeypatch.setattr(ingest_prices.yf, "download", download)
    ingest_prices.run_ingest_prices(["TCS.NS", "INFY.NS"], period=period)
    assert len(calls) == 2 and calls[0][-1] == period
    assert calls[1] == (["TCS.NS"], "2014-01-01", "2026-12-10", None)
    assert len(upserts) == 1
    rows = upserts[0].query("ticker == 'TCS.NS'")
    assert rows.date.tolist() == indian_history + [TODAY.isoformat()]
    assert rows.adj_close.tolist() == [80.0] * 4
    assert store.load_state("prices").keys["TCS.NS"] == KeyRange(covered_from=date(2014, 1, 1), last_date=TODAY)


@pytest.mark.parametrize("failure", ["partial", "empty", "error", "cutoff"])
def test_indian_failed_reload_waits_for_next_run(indian_history, upserts, monkeypatch, caplog, failure):
    before = store.load_state("prices").keys["TCS.NS"]
    attempts = []

    def download(tickers, start=None, **kw):
        days = [TODAY.isoformat()]
        if start == indian_history[0]:
            attempts.append(start)
            if len(attempts) == 1:
                if failure == "error":
                    raise RuntimeError("download failed")
                if failure == "empty":
                    return pd.DataFrame()
                if failure == "cutoff":
                    return pd.DataFrame({"Close": 50.0}, index=pd.to_datetime(indian_history))
            else:
                days = indian_history[1:] + days  # one old day is no longer available
        frame = pd.DataFrame(50.0, index=pd.to_datetime(days),
                             columns=pd.MultiIndex.from_product([tickers, ["Close"]]))
        frame.loc[frame.index[-1], ("TCS.NS", "Stock Splits")] = 2.0
        return frame

    monkeypatch.setattr(ingest_prices.yf, "download", download)
    ingest_prices.run_ingest_prices(["TCS.NS", "INFY.NS"])
    assert upserts[0].ticker.tolist() == ["INFY.NS"]
    assert store.load_state("prices").keys["TCS.NS"] == before
    assert any("TCS.NS" in r.message and r.levelno >= logging.WARNING for r in caplog.records)
    ingest_prices.run_ingest_prices(["TCS.NS"])
    assert len(attempts) == 2
    prices = upserts[1].set_index("date").close
    assert pd.isna(prices[indian_history[0]])
    assert prices.dropna().tolist() == [50.0] * 3
    assert store.load_state("prices").keys["TCS.NS"].last_date == TODAY


@pytest.mark.parametrize("event_day_stored", [False, True])
def test_indian_reload_accepts_days_without_a_close(indian_history, upserts, monkeypatch, event_day_stored):
    """Yahoo often lacks the last close in the morning. The range is kept, so that the NSE close can fill it in."""
    unpriced = "2020-01-01"
    stored = indian_history + ([TODAY.isoformat()] if event_day_stored else [])
    bronze = pd.DataFrame({"ticker": "TCS.NS", "date": stored, "close": 100.0})
    monkeypatch.setattr(ingest_prices, "read_delta_table", lambda *a, **kw: bronze.copy())

    def download(tickers, start=None, **kw):
        days = [TODAY.isoformat()] if start != indian_history[0] else [*indian_history, unpriced, TODAY.isoformat()]
        frame = pd.DataFrame(80.0, index=pd.to_datetime(days),
                             columns=pd.MultiIndex.from_product([tickers, ["Low", "High", "Close", "Adj Close"]]))
        frame.loc[frame.index.isin(pd.to_datetime([unpriced, TODAY])), (tickers[0], ["Close", "Adj Close"])] = np.nan
        frame.loc[frame.index[-1], (tickers[0], "Dividends")] = 2.0
        return frame

    monkeypatch.setattr(ingest_prices.yf, "download", download)
    ingest_prices.run_ingest_prices(["TCS.NS"])
    rows = upserts[0].set_index("date")
    assert rows.loc[indian_history, "adj_close"].tolist() == [80.0] * 3
    assert pd.isna(rows.close[unpriced]) and rows.low[unpriced] == 80.0
    if event_day_stored:
        assert TODAY.isoformat() not in rows.index  # the stored close stays
    else:
        assert pd.isna(rows.close[TODAY.isoformat()]) and rows.high[TODAY.isoformat()] == 80.0


def test_indian_no_event_preserves_missing_close_and_window(cfg, yahoo, upserts, monkeypatch):
    old = KeyRange(covered_from=date(2015, 1, 1), last_date=date(2026, 12, 8))
    store.save_state("prices", SourceState(source="prices", keys={"TCS.NS": old}))

    def download(**kw):
        frame = yahoo(**kw)
        frame.loc[frame.index[0], ("TCS.NS", "Close")] = np.nan
        return frame

    monkeypatch.setattr(ingest_prices.yf, "download", download)
    monkeypatch.setattr(ingest_prices, "read_delta_table", lambda *a, **kw: pytest.fail("unexpected read"))
    ingest_prices.run_ingest_prices(["TCS.NS"])
    assert yahoo.calls == [{"tickers": ["TCS.NS"], "period": None, "start": "2026-12-03", "end": "2026-12-10"}]
    assert upserts[0].date.tolist() == ["2026-12-03", "2026-12-09"]
    assert upserts[0].close.isna().tolist() == [True, False]
    assert pd.isna(upserts[0].close_source.iloc[0]) and upserts[0].close_source.iloc[1] == "yfinance"
    assert store.load_state("prices").keys == {"TCS.NS": KeyRange(covered_from=old.covered_from, last_date=TODAY)}


def test_tracked_tickers_come_from_the_universe(cfg, yahoo, upserts):
    _set("universe", '"ticker": "TCS.NS",\n      "enabled": true', '"ticker": "TCS.NS",\n      "enabled": false')
    ingest_prices.run_ingest_prices(run_id="r1")
    asked = {t for c in yahoo.calls for t in c["tickers"]}
    assert "TCS.NS" not in asked and "RELIANCE.NS" in asked and "^NSEI" in asked


def test_a_ticker_without_rows_keeps_its_state(cfg, yahoo, upserts):
    old = KeyRange(covered_from=date(2021, 12, 9), last_date=date(2025, 1, 10))
    store.save_state("prices", SourceState(source="prices", keys={**KNOWN_TCS, "OLDCO.NS": old}))
    yahoo.missing = {"OLDCO.NS"}
    ingest_prices.run_ingest_prices(tickers=["TCS.NS", "OLDCO.NS"], run_id="r1")
    st = store.load_state("prices")
    assert st.keys["OLDCO.NS"] == old and st.last_attempt.no_data == ["OLDCO.NS"]
    assert set(upserts[0]["ticker"]) == {"TCS.NS"}


def test_a_failed_upsert_changes_no_dates(cfg, yahoo, monkeypatch):
    store.save_state("prices", SourceState(source="prices", keys=dict(KNOWN_TCS)))

    def boom(*a, **k):
        raise RuntimeError("disk full")

    monkeypatch.setattr(ingest_prices, "upsert_delta_table", boom)
    with pytest.raises(RuntimeError):
        ingest_prices.run_ingest_prices(tickers=["TCS.NS"], run_id="r1")
    st = store.load_state("prices")
    assert st.keys == KNOWN_TCS and st.last_attempt.status == "failed"


def test_backfill_fetches_every_ticker_from_the_configured_start(cfg, yahoo, upserts):
    store.save_state("prices", SourceState(source="prices", keys=dict(KNOWN_TCS)))
    ingest_prices.run_ingest_prices(tickers=["TCS.NS"], run_id="r1", backfill=True)
    assert [(c["start"], c["end"]) for c in yahoo.calls] == [("2016-12-09", "2026-12-10")]


def test_period_override_asks_for_the_period_and_updates_the_dates(cfg, yahoo, upserts):
    ingest_prices.run_ingest_prices(tickers=["TCS.NS"], period="1mo", run_id="r1")
    assert yahoo.calls == [{"tickers": ["TCS.NS"], "period": "1mo", "start": None, "end": None}]
    assert store.load_state("prices").keys["TCS.NS"] == KeyRange(covered_from=TODAY - timedelta(days=30),
                                                                    last_date=TODAY)


def test_switched_off_prices_fetch_nothing(cfg, yahoo, upserts, caplog):
    _set("ingestion", '"prices": {\n      "enabled": true', '"prices": {\n      "enabled": false')
    with caplog.at_level(logging.INFO):
        ingest_prices.run_ingest_prices(tickers=["TCS.NS"], run_id="r1")
    assert yahoo.calls == [] and upserts == []
    assert "switched off" in caplog.text


def test_upgrade_bootstraps_from_bronze_instead_of_refetching(cfg, yahoo, upserts):
    from config import spark_config
    # The old 10-year backfill ran months ago, so its first row is older than today's 10-year start.
    spark_config.write_delta_table(pd.DataFrame({"ticker": ["TCS.NS", "TCS.NS"],
                                                 "date": ["2016-06-01", "2026-12-08"]}),
                                   cfg.TABLE_PATHS["bronze_prices"])
    ingest_prices.run_ingest_prices(tickers=["TCS.NS"], run_id="r1")
    assert [(c["start"], c["end"]) for c in yahoo.calls] == [("2026-12-03", "2026-12-10")]
    assert store.load_state("prices").keys["TCS.NS"].covered_from == date(2016, 6, 1)


# ------------------------------------------------------------------ mutual funds
class FakeMftool:
    def __init__(self, history_fails=()):
        self.history_calls = []
        self.quote_calls = []
        self.history_fails = set(history_fails)

    def get_scheme_historical_nav_for_dates(self, code, start_date, end_date, **kw):
        self.history_calls.append((code, start_date, end_date))
        if code in self.history_fails:
            raise ConnectionError("AMFI down")
        return {"scheme_name": f"Fund {code}", "data": [{"date": "08-12-2026", "nav": "12.5"},
                                                         {"date": "10-12-2021", "nav": "10.0"}]}

    def get_scheme_quote(self, code, **kw):
        self.quote_calls.append(code)
        return {"scheme_name": f"Fund {code}", "nav": "12.6", "last_updated": "09-Dec-2026"}


def test_fund_history_is_fetched_for_its_window(cfg, upserts, monkeypatch):
    fake = FakeMftool()
    monkeypatch.setattr(ingest_mutual_funds, "_mftool", lambda: fake)
    ingest_mutual_funds.run_ingest_mutual_funds(scheme_codes=["120716"], run_id="r1")
    assert fake.history_calls == [("120716", "09-12-2016", "09-12-2026")]   # mftool parses dd-mm-yyyy
    assert store.load_state("mutual_funds").keys["120716"] == KeyRange(covered_from=date(2016, 12, 9),
                                                                         last_date=date(2026, 12, 8))
    assert sorted(upserts[0]["date"]) == ["2021-12-10", "2026-12-08"]


def test_fund_history_failure_falls_back_to_the_quote_without_faking_a_backfill(cfg, upserts, monkeypatch):
    old = KeyRange(covered_from=date(2024, 1, 1), last_date=date(2026, 12, 1))
    store.save_state("mutual_funds", SourceState(source="mutual_funds", keys={"120716": old}))
    fake = FakeMftool(history_fails={"120716"})
    monkeypatch.setattr(ingest_mutual_funds, "_mftool", lambda: fake)
    ingest_mutual_funds.run_ingest_mutual_funds(scheme_codes=["120716"], run_id="r1")
    assert fake.quote_calls == ["120716"]
    assert store.load_state("mutual_funds").keys["120716"] == KeyRange(covered_from=date(2024, 1, 1),
                                                                         last_date=TODAY)


def test_funds_without_history_switch_use_the_quote_only(cfg, upserts, monkeypatch):
    _set("ingestion", '"backfill_history": true', '"backfill_history": false')
    fake = FakeMftool()
    monkeypatch.setattr(ingest_mutual_funds, "_mftool", lambda: fake)
    ingest_mutual_funds.run_ingest_mutual_funds(scheme_codes=["120716"], run_id="r1")
    assert fake.history_calls == [] and fake.quote_calls == ["120716"]
    assert store.load_state("mutual_funds").keys["120716"] == KeyRange(covered_from=TODAY, last_date=TODAY)


# ------------------------------------------------------------------ bhavcopy
def test_bhavcopy_fetches_exactly_the_planned_sessions(cfg, upserts, monkeypatch):
    store.save_state("bhavcopy", SourceState(source="bhavcopy", keys={
        "NSE": KeyRange(covered_from=date(2026, 11, 2), last_date=date(2026, 12, 8))}))
    asked = []

    def fake_day(day):
        asked.append(day)
        return pd.DataFrame({"ticker": ["TCS.NS"], "symbol": ["TCS"], "series": ["EQ"],
                             "bhav_date": [day.strftime("%Y-%m-%d")], "close": [1.0]})

    monkeypatch.setattr(ingest_bhavcopy, "fetch_bhavcopy_day", fake_day)
    ingest_bhavcopy.run_ingest_bhavcopy(run_id="r1")
    assert asked == run_state.plan_sessions(date(2026, 12, 8), TODAY, 15, 5, 30)
    assert store.load_state("bhavcopy").keys["NSE"].last_date == TODAY


# ------------------------------------------------------------------ news, checks, pipeline
def test_google_news_url_uses_the_configured_lookback():
    assert "when%3A3d" in ingest_news.google_news_url("TCS.NS", lookback_days=3)


def test_news_ingest_passes_the_lookback_and_respects_the_switch(cfg, monkeypatch):
    seen = []
    monkeypatch.setattr(ingest_news, "fetch_rss_news", lambda names: [])
    monkeypatch.setattr(ingest_news, "fetch_google_news", lambda names, **kw: seen.append(kw) or [])
    monkeypatch.setattr(ingest_news, "fetch_yfinance_news", lambda ticker: [])
    monkeypatch.setattr(ingest_news, "NEWSAPI_KEY", "")
    _set("ingestion", '"lookback_days": 7', '"lookback_days": 3')
    ingest_news.run_ingest_news(tickers=["TCS.NS"], run_id="r1")
    assert seen == [{"lookback_days": 3}]
    _set("ingestion", '"google_news_rss": true', '"google_news_rss": false')
    ingest_news.run_ingest_news(tickers=["TCS.NS"], run_id="r2")
    assert len(seen) == 1
    assert store.load_state("news").last_success.run_id == "r2"


def test_check_sources_skips_google_news_when_switched_off(cfg):
    _set("ingestion", '"google_news_rss": true', '"google_news_rss": false')
    with pytest.raises(check_sources.SkipCheck, match="ingestion.json"):
        check_sources.check_google_news()


def test_the_pipeline_pages_list_what_run_pipeline_really_does(cfg, monkeypatch):
    functions = {"run_ingest_prices": "ingest_prices", "run_ingest_intraday": "ingest_intraday",
                 "run_ingest_bhavcopy": "ingest_bhavcopy",
                 "run_ingest_news": "ingest_news", "run_ingest_fundamentals": "ingest_fundamentals",
                 "run_ingest_nse_filings": "ingest_nse_filings",
                 "run_ingest_mutual_funds": "ingest_mutual_funds", "run_ingest_instruments": "ingest_instruments",
                 "run_ingest_logos": "ingest_logos", "run_ingest_fx_rates": "ingest_fx_rates",
                 "run_silver_pipeline": "transform_silver",
                 "run_gold_pipeline": "transform_gold", "run_score_predictions": "score_predictions",
                 "train_and_predict_all": "train_models", "run_qa": "qa_checks"}
    ran = []
    score_first_flags = []
    for name, job_id in functions.items():
        if name == "train_and_predict_all":
            monkeypatch.setattr(
                run_pipeline,
                name,
                lambda job_id=job_id, **kw: (ran.append(job_id), score_first_flags.append(kw.get("score_first"))),
            )
        else:
            monkeypatch.setattr(run_pipeline, name, lambda job_id=job_id, **kw: ran.append(job_id))
    for pipeline in ("pipeline_daily", "pipeline_train", "backfill_5y"):
        ran.clear()
        score_first_flags.clear()
        run_pipeline.main(["--tickers", "TCS.NS", *JOBS[pipeline].argv[2:]])
        assert ran == [spec.id for spec in pipeline_steps(pipeline)]
        if pipeline == "pipeline_train":
            assert score_first_flags == [False]

    # Model-only pipeline: no downloads, scores once, calls train_and_predict_with_report(score_first=False)
    ran.clear()
    model_flags = []
    ok_report = run_pipeline.TrainingReport(run_id="r-ok", gold_usable=True, succeeded=["pooled-gb", "stock-gb"])
    monkeypatch.setattr(
        run_pipeline,
        "train_and_predict_with_report",
        lambda **kw: (ran.append("train_models"), model_flags.append(kw.get("score_first")), (pd.DataFrame(), ok_report))[2],
    )
    run_pipeline.main(["--models-only"])
    assert ran == [spec.id for spec in pipeline_steps("pipeline_models")]
    assert model_flags == [False]

    # NSE filings failure must not stop the full pipeline.
    ran.clear()
    monkeypatch.setattr(run_pipeline, "run_ingest_nse_filings", lambda **kw: (_ for _ in ()).throw(RuntimeError("nse down")))
    run_pipeline.main(["--tickers", "TCS.NS"])
    assert "ingest_mutual_funds" in ran and "qa_checks" in ran


def test_models_only_exits_nonzero_on_failed_model_or_missing_gold(cfg, monkeypatch):
    monkeypatch.setattr(run_pipeline, "run_score_predictions", lambda **kw: None)
    monkeypatch.setattr(run_pipeline, "run_qa", lambda **kw: [])
    bad_report = run_pipeline.TrainingReport(run_id="r-bad", gold_usable=True, succeeded=["pooled-gb"], failed=["stock-gb"])
    monkeypatch.setattr(run_pipeline, "train_and_predict_with_report", lambda **kw: (pd.DataFrame(), bad_report))
    with pytest.raises(RuntimeError, match="stock-gb"):
        run_pipeline.run_model_pipeline()

    empty_report = run_pipeline.TrainingReport(run_id="r-empty", gold_usable=False)
    monkeypatch.setattr(run_pipeline, "train_and_predict_with_report", lambda **kw: (pd.DataFrame(), empty_report))
    with pytest.raises(RuntimeError, match="gold_stock_features"):
        run_pipeline.run_model_pipeline()

    with pytest.raises(SystemExit):
        run_pipeline.main(["--models-only", "--tickers", "TCS.NS"])


def test_score_predictions_failure_still_runs_train_and_qa_then_fails(cfg, monkeypatch):
    def fail_score(**kw):
        raise OSError("outcomes table write failed")

    sequence = []
    monkeypatch.setattr(run_pipeline, "run_score_predictions", fail_score)
    ok_report = run_pipeline.TrainingReport(run_id="r-ok", gold_usable=True, succeeded=["pooled-gb"])
    monkeypatch.setattr(
        run_pipeline,
        "train_and_predict_with_report",
        lambda **kw: (sequence.append("train"), (pd.DataFrame(), ok_report))[1],
    )
    monkeypatch.setattr(run_pipeline, "run_qa", lambda **kw: sequence.append("qa"))

    with pytest.raises(RuntimeError, match="score_predictions"):
        run_pipeline.run_model_pipeline(run_id="r-score-fail")
    assert sequence == ["train", "qa"]

    # Same contract in run_full_pipeline: train and QA still run, then failure is raised.
    sequence.clear()
    for name in (
        "run_ingest_prices", "run_ingest_intraday", "run_ingest_bhavcopy", "run_ingest_news",
        "run_ingest_fundamentals", "run_ingest_nse_filings", "run_ingest_mutual_funds",
        "run_ingest_instruments", "run_ingest_logos", "run_ingest_fx_rates", "run_silver_pipeline",
        "run_gold_pipeline",
    ):
        monkeypatch.setattr(run_pipeline, name, lambda **kw: None)
    monkeypatch.setattr(run_pipeline, "train_and_predict_all", lambda **kw: sequence.append("train"))
    with pytest.raises(RuntimeError, match="score_predictions"):
        run_pipeline.run_full_pipeline(tickers=["TCS.NS"], train=True)
    assert sequence == ["train", "qa"]


def test_pipeline_backfill_flag_reaches_prices_and_funds(cfg, monkeypatch):
    seen = {}
    monkeypatch.setattr(run_pipeline, "run_ingest_prices", lambda **kw: seen.setdefault("prices", kw))
    monkeypatch.setattr(run_pipeline, "run_ingest_mutual_funds", lambda **kw: seen.setdefault("funds", kw))
    for name in ("run_ingest_intraday", "run_ingest_bhavcopy", "run_ingest_instruments", "run_ingest_logos", "run_ingest_fx_rates", "run_ingest_news", "run_ingest_fundamentals", "run_ingest_nse_filings", "run_silver_pipeline",
                 "run_gold_pipeline", "run_score_predictions", "run_qa"):
        monkeypatch.setattr(run_pipeline, name, lambda **kw: None)
    run_pipeline.main(["--tickers", "TCS.NS", "--backfill", "--skip-news"])
    assert seen["prices"]["backfill"] is True and seen["prices"]["tickers"] == ["TCS.NS"]
    assert seen["funds"]["backfill"] is True


def test_unfinished_today_rows_are_dropped_before_state_and_upsert(cfg, upserts, monkeypatch):
    yesterday = TODAY - timedelta(days=1)
    store.save_state("prices", SourceState(source="prices", keys={
        "TCS.NS": KeyRange(covered_from=date(2016, 12, 9), last_date=yesterday),
    }))

    def fake_two_days(tickers, period=None, start=None, end=None, **kw):
        days = [pd.Timestamp(yesterday), pd.Timestamp(TODAY)]
        cols = pd.MultiIndex.from_product([tickers, FIELDS])
        frame = pd.DataFrame(np.nan, index=pd.DatetimeIndex(days, name="Date"), columns=cols)
        for t in tickers:
            frame[(t, "Close")] = 100.0
            frame[(t, "Adj Close")] = 100.0
            frame[(t, "Volume")] = 1000.0
        return frame

    def fake_only_today(tickers, period=None, start=None, end=None, **kw):
        days = [pd.Timestamp(TODAY)]
        cols = pd.MultiIndex.from_product([tickers, FIELDS])
        frame = pd.DataFrame(np.nan, index=pd.DatetimeIndex(days, name="Date"), columns=cols)
        for t in tickers:
            frame[(t, "Close")] = 105.0
            frame[(t, "Adj Close")] = 105.0
            frame[(t, "Volume")] = 1200.0
        return frame

    def at_ist(hh, mm, ss=0):
        return lambda: datetime.combine(TODAY, time(hh, mm, ss), tzinfo=IN.tz).astimezone(timezone.utc)

    # Before 15:45 IST and exactly at 15:45:00 IST: today's row is dropped, yesterday is kept.
    monkeypatch.setattr(ingest_prices.yf, "download", fake_two_days)
    for hh, mm, ss in ((14, 0, 0), (15, 45, 0)):
        upserts.clear()
        df = ingest_prices.run_ingest_prices(tickers=["TCS.NS"], run_id="r-open", now_fn=at_ist(hh, mm, ss))
        assert set(df["date"]) == {yesterday.isoformat()}
        assert set(upserts[0]["date"]) == {yesterday.isoformat()}
        st = store.load_state("prices")
        assert st.keys["TCS.NS"].last_date == yesterday
        assert st.last_attempt.status == "succeeded"
        assert st.last_attempt.no_data == []

    # Window containing ONLY today's unfinished row: not failed, not no_data, not covered, nothing written.
    monkeypatch.setattr(ingest_prices.yf, "download", fake_only_today)
    upserts.clear()
    df_only = ingest_prices.run_ingest_prices(tickers=["TCS.NS"], run_id="r-only", now_fn=at_ist(15, 45, 0))
    assert df_only.empty and upserts == []
    st = store.load_state("prices")
    assert st.keys["TCS.NS"].last_date == yesterday
    assert st.last_attempt.status == "succeeded"
    assert st.last_attempt.no_data == []

    # Tonight (15:45:01 IST): today IS fetched and stored!
    upserts.clear()
    df_final = ingest_prices.run_ingest_prices(tickers=["TCS.NS"], run_id="r-final", now_fn=at_ist(15, 45, 1))
    assert set(df_final["date"]) == {TODAY.isoformat()}
    assert set(upserts[0]["date"]) == {TODAY.isoformat()}
    assert store.load_state("prices").keys["TCS.NS"].last_date == TODAY
