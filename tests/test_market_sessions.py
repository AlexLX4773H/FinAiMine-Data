"""Session times, time zones and the index come from the country profile, in jobs and in the web process."""

import inspect
import re
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pytest
from deltalake import write_deltalake

from config import settings, spark_config, store
from config.markets import IN, US
from config.spark_config import read_delta_table, write_delta_table
from etl import ingest_intraday, ingest_prices, intraday_store, run_state, score_predictions, transform_gold
from jobrunner import intraday_live
from jobrunner.config import Settings
from jobrunner.intraday_live import IntradayLiveService
from jobrunner.platform import news
from jobrunner.platform.market import build_market_overview
from jobrunner.platform.stock_rows import build_nifty_history, build_stocks_response, load_snapshot
from jobrunner.platform.universe import Universe, UniverseStock
from jobrunner.platform.warehouse import TABLES, Warehouse
from models.context import build_shareholding_features
from models.features import build_feature_panel, market_calendar

ROOT = Path(__file__).resolve().parents[1]
SUMMER, WINTER = date(2026, 7, 15), date(2026, 12, 29)  # New York is UTC-4, then UTC-5
SETTINGS = Settings("", "", ROOT, ROOT, 1, 1, "", "")


def utc(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=timezone.utc)


def local(market, day: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return datetime.combine(day, time(hh, mm, ss), tzinfo=market.tz).astimezone(timezone.utc)


def yahoo(times: list[datetime], price: float = 100.0) -> pd.DataFrame:
    values = {c: [price] * len(times) for c in ("Open", "High", "Low", "Close", "Volume")}
    return pd.DataFrame(values, index=pd.DatetimeIndex(times, tz="UTC", name="Datetime"))


def bar(ticker: str, day: date, start: datetime, ingested: datetime, price: float = 100.0) -> dict:
    return {"ticker": ticker, "bar_start": int(start.timestamp()), "session_date": day.isoformat(),
            "interval_min": 5, "open": price, "high": price, "low": price, "close": price, "volume": 1.0,
            "source": "yfinance", "_run_id": "r", "_ingested_at": ingested.isoformat()}


def write_prices(path: str, rows: list[tuple]) -> None:
    frame = pd.DataFrame(rows, columns=["ticker", "date", "close", "stock_splits"])
    write_deltalake(path, pa.Table.from_pandas(frame, preserve_index=False), partition_by=["ticker"])


@pytest.fixture
def job(tmp_path, monkeypatch):
    """A job process that serves one country, with its own tables."""
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")

    def serve(market):
        monkeypatch.setattr(settings, "MARKET", market.id)
        monkeypatch.setattr(settings, "MARKET_PROFILE", market)
        for module in (settings, ingest_prices, score_predictions, transform_gold):  # a reload may split the dict
            for key in list(module.TABLE_PATHS):
                monkeypatch.setitem(module.TABLE_PATHS, key, str(tmp_path / market.id / key))
        store.ensure_seeded(env={}, market=market)
        return settings.TABLE_PATHS

    return serve


@pytest.fixture
def web(monkeypatch):
    """The web process serves both countries, so nothing it calls may use the process's own market."""
    monkeypatch.setattr(settings, "MARKET_PROFILE", None)


# ------------------------------------------------------------------ finality
@pytest.mark.parametrize("day, before, after", [
    (SUMMER, utc(2026, 7, 15, 20, 10), utc(2026, 7, 15, 20, 16)),
    (WINTER, utc(2026, 12, 29, 21, 10), utc(2026, 12, 29, 21, 16)),
])
def test_us_session_is_final_after_1615_new_york_in_summer_and_winter(day, before, after):
    assert not intraday_store.is_ingested_final(before, day, US)
    assert intraday_store.is_ingested_final(after, day, US)


def test_finality_is_strict_and_india_keeps_its_own_time():
    assert intraday_store.session_final_after(WINTER, US) == utc(2026, 12, 29, 21, 15)
    assert not intraday_store.is_ingested_final(utc(2026, 12, 29, 21, 15), WINTER, US)
    assert intraday_store.session_final_after(WINTER, IN) == utc(2026, 12, 29, 10, 15)
    assert intraday_store.session_final_after(WINTER) == utc(2026, 12, 29, 10, 15)  # a job without MARKET is India


def test_a_bar_belongs_to_the_day_of_its_own_market():
    start = utc(2026, 12, 29, 19, 0)  # 14:00 on the 29th in New York, 00:30 on the 30th in India
    for market, day in ((US, "2026-12-29"), (IN, "2026-12-30")):
        rows = intraday_store.parse_yf_intraday_frame(
            yahoo([start]), ["X"], run_id="r", ingested_at=start.isoformat(), market=market)
        assert rows.session_date.tolist() == [day]
        rows["session_date"] = None  # normalising fills it in
        assert intraday_store.normalize_bars(rows, market).session_date.tolist() == [day]


def test_half_day_is_final_after_1615_and_the_job_asks_once_more(tmp_path):
    half = date(2026, 11, 27)
    table = tmp_path / "bars"
    last = local(US, half, 12, 55)
    for ingested, final in ((local(US, half, 16, 10), {}), (local(US, half, 16, 16), {"AAPL": {"2026-11-27"}})):
        intraday_store.upsert_bars(pd.DataFrame([bar("AAPL", half, last, ingested)]), table_path=table, market=US)
        assert intraday_store.final_sessions(["AAPL"], [half], table_path=table, market=US) == final
    done = {"AAPL": {"2026-11-27"}}
    assert intraday_store.job_final_sessions(["AAPL"], [half], today=half, table_path=table, market=US) == done
    assert intraday_store.job_final_sessions(["AAPL"], [half], today=half + timedelta(3), table_path=table,
                                             market=US) == {}
    intraday_store.upsert_bars(pd.DataFrame([bar("AAPL", half, last, local(US, half + timedelta(3), 16, 30))]),
                               table_path=table, market=US)
    assert intraday_store.job_final_sessions(["AAPL"], [half], table_path=table, market=US) == done


@pytest.mark.parametrize("market, hh, mm, complete", [
    (US, 15, 25, False), (US, 15, 30, True), (IN, 14, 55, False), (IN, 15, 0, True),
])
def test_same_evening_answer_is_complete_from_the_markets_last_half_hour(tmp_path, market, hh, mm, complete):
    ingested = local(market, WINTER, market.final.hour + 1, 0)
    intraday_store.upsert_bars(pd.DataFrame([bar("X", WINTER, local(market, WINTER, hh, mm), ingested)]),
                               table_path=tmp_path / "bars", market=market)
    done = intraday_store.job_final_sessions(["X"], [WINTER], table_path=tmp_path / "bars", market=market)
    assert done == ({"X": {"2026-12-29"}} if complete else {})


@pytest.mark.parametrize("market", [US, IN])
def test_bars_held_in_memory_outlive_midnight_but_not_the_next_open(market):
    row = bar("X", WINTER, local(market, WINTER, 15, 0), local(market, WINTER, 16, 16))
    nxt = WINTER + timedelta(days=1)
    assert time(0) < (datetime.min + intraday_store.HELD_BARS_DAY_START).time() < market.open
    for hh, mm, gone in ((0, 5, False), (8, 59, False), (9, 0, True), (9, 30, True)):
        assert intraday_store.is_superseded(row, {}, local(market, nxt, hh, mm), market) is gone


def test_a_split_removes_only_bars_fetched_up_to_the_split_day_in_new_york(tmp_path):
    split, day = date(2026, 12, 28), date(2026, 12, 24)
    table = tmp_path / "bars"
    # 23:30 on the split day in New York is already the 29th in UTC and in India.
    intraday_store.upsert_bars(pd.DataFrame([
        bar("OLD", day, local(US, day, 9, 30), local(US, split, 23, 30)),
        bar("NEW", day, local(US, day, 9, 30), local(US, split + timedelta(1), 0, 30)),
    ]), table_path=table, market=US)
    fresh = [bar(t, day, local(US, day, 9, 35), local(US, split + timedelta(1), 17, 0)) for t in ("OLD", "NEW")]
    intraday_store.upsert_bars(pd.DataFrame(fresh), split_replace={"OLD": split, "NEW": split},
                               table_path=table, market=US)
    left = intraday_store.read_bars(["OLD", "NEW"], [day], table_path=table).groupby("ticker").size()
    assert left.to_dict() == {"OLD": 1, "NEW": 2}

    stored = {"OLD": {day.isoformat(): local(US, split, 23, 30)}}
    today = split + timedelta(days=1)
    find = ingest_intraday.find_split_refetch_tickers
    assert find(["OLD"], {"OLD": [split]}, stored, today, US) == {"OLD"}
    assert find(["OLD"], {"OLD": [split]}, stored, today, IN) == set()


# ------------------------------------------------------------------ jobs
def test_market_today_is_the_markets_own_day(monkeypatch):
    now = utc(2026, 12, 29, 21, 30)  # 03:00 on the 30th in India, 16:30 on the 29th in New York
    monkeypatch.setattr(run_state, "datetime", SimpleNamespace(now=lambda tz=None: now.astimezone(tz)))
    assert run_state.market_today(US) == date(2026, 12, 29)
    assert run_state.market_today(IN) == run_state.market_today() == date(2026, 12, 30)
    monkeypatch.setattr(settings, "MARKET_PROFILE", US)
    assert run_state.market_today() == date(2026, 12, 29)
    assert not hasattr(run_state, "today_ist")


def test_us_intraday_job_uses_new_york_days_and_the_sp500(job):
    paths = job(US)
    write_prices(paths["bronze_prices"], [("^GSPC", "2026-12-28", 6900.0, 0.0), ("^GSPC", "2026-12-29", 6910.0, 0.0),
                                          ("^NSEI", "2026-12-25", 25000.0, 0.0)])
    calls = []

    def fetch(tickers, start, end):
        calls.append((start, end))
        return yahoo([local(US, date(2026, 12, 28), 15, 55), local(US, WINTER, 15, 55)])

    # 03:00 on the 30th in India. First before the final time in New York, then after it.
    ingest_intraday.run_ingest_intraday(["AAPL"], "r1", fetcher=fetch, now_fn=lambda: utc(2026, 12, 29, 21, 10))
    ingest_intraday.run_ingest_intraday(["AAPL"], "r2", fetcher=fetch, now_fn=lambda: utc(2026, 12, 29, 21, 30))
    ingest_intraday.run_ingest_intraday(["AAPL"], "r3", fetcher=fetch, now_fn=lambda: utc(2026, 12, 29, 22, 0))
    assert calls == [(date(2026, 12, 28),) * 2, (WINTER, WINTER)]


@pytest.mark.parametrize("market", [IN, US])
@pytest.mark.parametrize("index_works, saved", [(True, ["LIVE"]), (False, [])])
def test_intraday_tickers_without_data_do_not_stop_the_others(job, market, index_works, saved):
    """Two dead tickers are asked for from the oldest session, so before everyone else."""
    paths = job(market)
    monday = date(2026, 12, 28)
    write_prices(paths["bronze_prices"], [(market.index_ticker, d.isoformat(), 6900.0, 0.0) for d in (monday, WINTER)])
    store.save_state("intraday", store.SourceState(source="intraday", keys={
        "LIVE": store.KeyRange(covered_from=monday, last_date=monday)}))
    intraday_store.upsert_bars(intraday_store.parse_yf_intraday_frame(
        yahoo([local(market, monday, 9, 30), local(market, monday, 15, 55 if market is US else 25)]), ["LIVE"],
        run_id="r0", ingested_at=local(market, monday, 20, 0).isoformat()))
    asked, waits = [], []

    def fetch(tickers, start, end):
        asked.append(tuple(tickers))
        if set(tickers) <= {"GONE1", "GONE2"} or (tickers == (market.index_ticker,) and not index_works):
            return pd.DataFrame()
        return yahoo([local(market, WINTER, 15, 25)])

    result = ingest_intraday.run_ingest_intraday(["GONE1", "GONE2", "LIVE"], "r1", fetcher=fetch, sleep_fn=waits.append,
                                                 pause_s=0, now_fn=lambda: local(market, WINTER, 20, 0))
    assert asked[:2] == [("GONE1", "GONE2"), (market.index_ticker,)]
    assert sorted(set(result["ticker"])) == saved
    assert waits == ([] if saved else [30, 60, 120])
    if saved:
        state = store.load_state("intraday")
        assert state.last_attempt.no_data == ["GONE1", "GONE2"]
        assert set(state.keys) == {"LIVE"}
        assert not intraday_store.read_bars(["LIVE"], [WINTER]).empty


def test_us_intraday_keeps_what_it_loaded_when_the_index_check_fails(job):
    paths = job(US)
    monday = date(2026, 12, 28)
    write_prices(paths["bronze_prices"], [(US.index_ticker, d.isoformat(), 6900.0, 0.0) for d in (monday, WINTER)])
    first = [f"T{i:02d}" for i in range(ingest_intraday.MAX_BATCH_TICKERS)]

    def fetch(tickers, start, end):
        if tuple(tickers) == (US.index_ticker,):
            raise TimeoutError("read timed out")
        if tickers[0] != "T00":
            return pd.DataFrame()
        return pd.concat({t: yahoo([local(US, WINTER, 15, 25)]) for t in tickers}, axis=1)

    result = ingest_intraday.run_ingest_intraday([*first, "Z1", "Z2"], "r1", fetcher=fetch, sleep_fn=lambda _: None,
                                                 pause_s=0, now_fn=lambda: local(US, WINTER, 20, 0))
    assert len(result) and store.load_state("intraday").keys


@pytest.mark.parametrize("now, stored", [
    (utc(2026, 12, 29, 21, 10), ["2026-12-28"]), (utc(2026, 12, 29, 21, 16), ["2026-12-28", "2026-12-29"]),
])
def test_us_price_of_today_waits_for_the_new_york_close(job, monkeypatch, now, stored):
    job(US)
    asked = []

    def fetch(tickers, period=None, start=None, end=None):
        asked.append(end)
        return pd.DataFrame({"ticker": "AAPL", "date": ["2026-12-28", "2026-12-29"], "close": [1.0, 2.0],
                             "adj_close": [1.0, 2.0], "dividends": 0.0, "stock_splits": 0.0})

    monkeypatch.setattr(ingest_prices, "fetch_yfinance_prices", fetch)
    frame = ingest_prices.run_ingest_prices(["AAPL"], run_id="r", now_fn=lambda: now)
    assert asked == [date(2026, 12, 30)]  # exclusive: the last day asked for is the 29th
    assert frame.date.tolist() == stored


@pytest.mark.parametrize("market, asked", [(IN, 1), (US, 0)])
def test_only_india_asks_the_nse_for_a_missing_index_close(monkeypatch, market, asked):
    days = pd.DatetimeIndex(["2026-12-29"], name="Date")
    raw = pd.concat({t: pd.DataFrame({"Open": 1.0, "High": 3.0, "Low": 1.0, "Close": None, "Volume": 0.0}, index=days)
                     for t in ("^NSEI", "^GSPC")}, axis=1)
    calls = []
    monkeypatch.setattr(ingest_prices.yf, "download", lambda **kw: raw)
    monkeypatch.setattr(ingest_prices, "_nifty_close", lambda day: calls.append(day) or 2.0)
    frame = ingest_prices.fetch_yfinance_prices(["^NSEI", "^GSPC"], market=market).set_index("ticker")
    assert len(calls) == asked
    assert pd.isna(frame.close["^GSPC"])


@pytest.mark.parametrize("day, before, at_open", [
    ("2026-12-30", utc(2026, 12, 30, 14, 29), utc(2026, 12, 30, 14, 30)),
    ("2026-07-16", utc(2026, 7, 16, 13, 29), utc(2026, 7, 16, 13, 30)),
])
def test_us_guess_is_late_from_the_new_york_open(day, before, at_open):
    assert not score_predictions._is_late(before, day, US)
    assert score_predictions._is_late(at_open, day, US)
    assert score_predictions._is_late(before, day, IN)  # already past 09:15 in India


def test_us_guesses_are_scored_on_the_sp500_calendar_after_its_final_time(job):
    paths = job(US)
    days = ["2026-12-28", "2026-12-29"]
    write_delta_table(pd.DataFrame(
        [("^GSPC", d, 1.0, 0.0) for d in days] + [("AAPL", d, p, 0.0) for d, p in zip(days, (100.0, 101.0))]
        + [("^NSEI", d, 1.0, 0.0) for d in ("2026-12-26", "2026-12-27")],  # not a US session
        columns=["ticker", "date", "adj_close", "volume"]), paths["gold_stock_features"])
    write_delta_table(pd.DataFrame([{
        "guess_id": "g", "model_id": "m", "model_version": "v", "run_id": "r", "ticker": "AAPL",
        "as_of_date": "2026-12-28", "horizon": "1D", "horizon_sessions": 1, "issued_at": "2026-12-29T14:29:00+00:00",
        "predicted_return": 0.01, "direction": "UP"}]), paths["gold_prediction_guesses"])
    assert score_predictions.score_predictions(now_fn=lambda: utc(2026, 12, 29, 21, 10)).empty
    scored = score_predictions.score_predictions(now_fn=lambda: utc(2026, 12, 29, 21, 16)).iloc[0]
    assert (scored.target_date, scored.reason, bool(scored.counted)) == ("2026-12-29", None, True)


# ------------------------------------------------------------------ index, Gold and models
def test_us_calendar_and_excess_return_come_from_the_sp500():
    rows = [("^GSPC", "2026-12-28", 100.0), ("^GSPC", "2026-12-29", 101.0), ("^NSEI", "2026-12-25", 50.0),
            ("^NSEI", "2026-12-28", 50.0), ("AAPL", "2026-12-28", 10.0), ("AAPL", "2026-12-29", 10.5)]
    frame = pd.DataFrame(rows, columns=["ticker", "date", "adj_close"])
    assert market_calendar(frame, US) == ["2026-12-28", "2026-12-29"]
    assert market_calendar(frame, IN) == market_calendar(frame) == ["2026-12-25", "2026-12-28"]
    panel, calendar, _ = build_feature_panel(frame, US)
    assert calendar == ["2026-12-28", "2026-12-29"]
    assert panel.excess_return.iloc[-1] == pytest.approx(0.05 - 0.01)


def test_us_index_sessions_are_read_from_the_sp500(tmp_path):
    path = str(tmp_path / "prices")
    write_prices(path, [("^GSPC", "2026-12-28", 1.0, 0.0), ("^NSEI", "2026-12-25", 1.0, 0.0)])
    read = intraday_store.read_daily_nifty_dates
    assert read(since=date(2026, 12, 1), prices_path=path, market=US) == [date(2026, 12, 28)]
    assert read(since=date(2026, 12, 1), prices_path=path, market=IN) == [date(2026, 12, 25)]


def test_us_gold_uses_the_sp500_and_new_york_news_days(job, monkeypatch):
    paths = job(US)
    write_delta_table(pd.DataFrame(
        [(t, d, p, p, p, p, 1.0, r) for t, d, p, r in (
            ("^GSPC", "2026-12-28", 100.0, None), ("^GSPC", "2026-12-29", 101.0, 0.01),
            ("AAPL", "2026-12-28", 10.0, None), ("AAPL", "2026-12-29", 10.5, 0.05))],
        columns=["ticker", "date", "close", "adj_close", "high", "low", "volume", "daily_return"]),
        paths["silver_prices"])
    stamps = ["2026-12-29T23:30:00-05:00", "2026-07-15T23:30:00-04:00", "2026-07-15T09:00:00-04:00"]
    write_delta_table(pd.DataFrame({
        "ticker": "AAPL", "headline": ["a", "b", "c"], "published_at_local": stamps,
        "published_at": [datetime.fromisoformat(s).astimezone(timezone.utc).isoformat() for s in stamps],
        "sentiment_compound": [0.5, 0.1, 0.3], "sentiment_label": "Bullish"}), paths["silver_news"])
    now = utc(2026, 12, 30, 3, 0)  # still the 29th in New York
    fake = SimpleNamespace(now=lambda tz=None: now.astimezone(tz))
    monkeypatch.setattr(transform_gold, "datetime", SimpleNamespace(
        datetime=fake, timezone=timezone, date=SimpleNamespace(today=lambda: date(2026, 12, 30))))
    transform_gold.run_gold_pipeline("r")

    news_days = read_delta_table(paths["gold_sentiment_agg"]).set_index("date").news_count.to_dict()
    assert news_days == {"2026-12-29": 1, "2026-07-15": 2}
    gold = read_delta_table(paths["gold_stock_features"]).set_index(["ticker", "date"])
    assert gold.nifty_return["AAPL", "2026-12-29"] == 0.01
    assert gold.excess_return["AAPL", "2026-12-29"] == pytest.approx(0.04)
    assert set(read_delta_table(paths["gold_portfolio_summary"]).summary_date) == {"2026-12-29"}


def test_ownership_is_available_from_the_markets_own_date():
    raw = pd.DataFrame([{"ticker": "AAPL", "quarter_end": "2026-06-30", "promoters_pct": 1.0, "dii_pct": 2.0,
                         "fii_pct": 3.0, "published_at": "2026-07-15T21:00:00+00:00"}])
    assert build_shareholding_features(raw, US).avail.tolist() == ["2026-07-15"]
    assert build_shareholding_features(raw, IN).avail.tolist() == ["2026-07-16"]
    assert build_shareholding_features(raw).avail.tolist() == ["2026-07-16"]


# ------------------------------------------------------------------ the web process
def test_market_open_times():
    is_open = intraday_live.is_market_open
    assert is_open(utc(2026, 12, 29, 14, 35), US) and not is_open(utc(2026, 12, 29, 14, 25), US)
    assert is_open(utc(2026, 7, 15, 13, 30), US) and not is_open(utc(2026, 7, 15, 13, 29), US)
    assert is_open(utc(2026, 12, 29, 20, 59), US) and not is_open(utc(2026, 12, 29, 21, 0), US)
    assert not is_open(utc(2026, 12, 27, 15, 0), US)  # Sunday
    assert is_open(utc(2026, 12, 29, 3, 45), IN) and not is_open(utc(2026, 12, 29, 14, 35), IN)


@pytest.mark.parametrize("now, opens", [
    (utc(2026, 12, 29, 22, 0), utc(2026, 12, 30, 14, 31)),
    (utc(2026, 10, 30, 22, 0), utc(2026, 11, 2, 14, 31)),  # Friday to Monday, over the end of summer time
    (utc(2026, 3, 6, 23, 0), utc(2026, 3, 9, 13, 31)),  # and over its start
    (utc(2026, 12, 30, 14, 30, 59), utc(2026, 12, 30, 14, 31)),
])
def test_next_us_open_is_one_minute_after_0930_new_york(now, opens):
    assert intraday_live.next_weekday_open_ist(now, US) == opens


def live_service(root: Path, market, clock: list[datetime], fetcher) -> IntradayLiveService:
    folder = root / (market.db_prefix + "bronze")
    return IntradayLiveService(
        fetcher=fetcher, now_fn=lambda: clock[0], mono_fn=lambda: clock[0].timestamp(), live_enabled_fn=lambda: True,
        table_path=folder / "prices_intraday", prices_path=folder / "prices", market=market)


def test_both_countries_live_services_in_one_process(tmp_path, web):
    clock = [utc(2026, 12, 29, 14, 40)]  # New York 09:40, India 20:10
    bars = {US: [local(US, WINTER, 9, 30)], IN: [local(IN, WINTER, 9, 15), local(IN, WINTER, 15, 25)]}
    calls = []
    services = {}
    for market, ticker, before in ((US, "AAPL", "2026-12-28"), (IN, "TCS.NS", "2026-12-28")):
        write_prices(str(tmp_path / (market.db_prefix + "bronze") / "prices"), [
            (market.index_ticker, before, 1.0, 0.0), (ticker, before, 90.0, 0.0),
            *([(market.index_ticker, "2026-12-29", 1.0, 0.0)] if market == IN else []),
            # A row of the other country's index must never add a session.
            ((US if market == IN else IN).index_ticker, "2026-12-27", 1.0, 0.0)])

        def fetch(symbol, start, end, market=market):
            calls.append((market.id, start, end))
            return yahoo([t for t in bars[market] if t <= clock[0]])

        services[market] = live_service(tmp_path, market, clock, fetch)

    us, india = services[US].get("AAPL"), services[IN].get("TCS.NS")
    assert (us.market, us.status, us.sessions, us.prev_close) == ("open", "live", ["2026-12-29"], 90.0)
    assert us.next_refresh_at == "2026-12-29T14:41:00+00:00"
    assert (india.market, india.status, india.sessions, india.prev_close) == ("closed", "final", ["2026-12-29"], 90.0)
    assert india.next_refresh_at == "2026-12-30T09:16:00+05:30"
    assert calls == [("US", WINTER, WINTER), ("IN", WINTER, WINTER)]

    # 16:10 in New York: closed, not final yet, and it says when it will be. The service saves every 5 minutes.
    assert services[US].flush(force=True) == 1
    bars[US].append(local(US, WINTER, 15, 55))
    clock[0] = utc(2026, 12, 29, 21, 10)
    us = services[US].get("AAPL")
    assert (us.market, us.next_refresh_at) == ("closed", "2026-12-29T21:15:05+00:00")
    assert len(calls) == 2
    # 16:16: asked once more, final, saved, and not asked again. In India it is the next day by now.
    clock[0] = utc(2026, 12, 29, 21, 16)
    assert len(services[US].get("AAPL").bars) == 2
    assert services[US].get("AAPL").next_refresh_at == "2026-12-30T09:31:00-05:00"
    assert services[IN].get("TCS.NS").sessions == ["2026-12-29"]
    assert calls[2:] == [("US", WINTER, WINTER)]
    for market, ticker in ((US, "AAPL"), (IN, "TCS.NS")):
        services[market].shutdown()
        table = tmp_path / (market.db_prefix + "bronze") / "prices_intraday"
        assert intraday_store.list_partitions(table_path=table) == ["2026-12-29"]
        saved = intraday_store.read_bars(["AAPL", "TCS.NS"], [WINTER], table_path=table)
        assert set(saved.ticker) == {ticker} and len(saved) == 2


@pytest.mark.parametrize("market, minute, holiday", [(US, 44, False), (US, 45, True), (IN, 29, False), (IN, 30, True)])
def test_no_trades_a_quarter_of_an_hour_after_the_open_is_a_holiday(tmp_path, web, market, minute, holiday):
    now = local(market, WINTER, 9, minute)
    service = live_service(tmp_path, market, [now], lambda *a: None)
    answer = service.get("X")
    service.shutdown()
    wait = 900 if holiday else 60
    assert datetime.fromisoformat(answer.next_refresh_at) == now + timedelta(seconds=wait)


def test_live_service_defaults_to_india_and_finds_each_countrys_own_files(web, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DELTA_WAREHOUSE_PATH", tmp_path)
    text, tag = store.read_text("ingestion", market=US) if store.ensure_seeded(env={}, market=US) else ("", "")
    store.ensure_seeded(env={}, market=IN)
    store.save_text("ingestion", re.sub(r'"live": true', '"live": false', text), if_match=tag, who="t", market=US)
    for market, folder, enabled in ((None, "bronze", True), (IN, "bronze", True), (US, "us_bronze", False)):
        service = IntradayLiveService(**({} if market is None else {"market": market}))
        assert service._table_path == tmp_path / folder / "prices_intraday"
        assert service._prices_path == tmp_path / folder / "prices"
        assert service._live_enabled_fn() is enabled
        service.shutdown()


def features(root: Path, market, rows: list[tuple]) -> None:
    frame = pd.DataFrame(rows, columns=["ticker", "date", "close"])
    write_deltalake(str(root / (market.db_prefix + TABLES["gold_stock_features"])),
                    pa.Table.from_pandas(frame, preserve_index=False), partition_by=["ticker"])


def test_both_countries_snapshots_in_one_process(tmp_path, web):
    other = [("^NSEI", "2026-12-30", 1.0), ("^GSPC", "2026-12-30", 1.0)]
    features(tmp_path, US, [("^GSPC", "2026-12-28", 100.0), ("^GSPC", "2026-12-29", 101.0), other[0],
                            ("AAPL", "2026-12-28", 10.0), ("AAPL", "2026-12-29", 10.5), ("AAPL", "2026-12-30", 99.0)])
    features(tmp_path, IN, [("^NSEI", "2026-12-24", 200.0), ("^NSEI", "2026-12-29", 198.0), other[1],
                            ("TCS.NS", "2026-12-24", 20.0), ("TCS.NS", "2026-12-29", 20.2)])
    for market, ticker, level, change, excess in ((US, "AAPL", 101.0, 1.0, 4.0), (IN, "TCS.NS", 198.0, -1.0, 2.0)):
        wh = Warehouse(tmp_path, market)
        uni = Universe([UniverseStock(ticker, ticker, ticker)], [])
        snapshot = load_snapshot(wh)
        assert (snapshot.as_of, snapshot.has_nifty, len(snapshot.calendar)) == ("2026-12-29", True, 2)
        overview = build_market_overview(wh, uni, SETTINGS)
        assert (overview.nifty.close, overview.nifty.change_pct) == (level, change)
        row = build_stocks_response(wh, uni, SETTINGS).stocks[0]
        assert (row.date, row.excess_1d_pts) == ("2026-12-29", excess)
        assert [b.close for b in build_nifty_history(wh, None, None).bars][-1] == level


def test_both_countries_news_in_one_process(tmp_path, web):
    # 01:30 happens twice in New York on 1 November 2026, first at 05:30 UTC and then at 06:30 UTC.
    stamps = {US: ["2026-11-01T01:30:00.5-04:00", "2026-11-01T01:30:00-05:00", "2026-07-15T23:30:00-04:00"],
              IN: ["2026-07-15T23:30:00+05:30"]}
    for market, column in ((US, "published_at_local"), (IN, "published_at_ist")):
        n = len(stamps[market])
        write_deltalake(str(tmp_path / (market.db_prefix + TABLES["silver_news"])), pa.table({
            "ticker": [market.id] * n, "headline": ["h"] * n, "source": ["s"] * n,
            "url": [f"u{i}" for i in range(n)], column: stamps[market], "content": ["c"] * n,
            "sentiment_label": ["Bullish"] * n, "sentiment_compound": [0.1] * n}), partition_by=["ticker"])

    def feed(market, **options):
        return news.query_news(Warehouse(tmp_path, market), Universe([UniverseStock(market.id, market.id, "n")], []),
                               **{**dict(symbols=[], sentiment=None, source=None, start=date(2026, 1, 1), end=None,
                                         cursor=None, limit=30, today=date(2026, 12, 29)), **options})

    assert [i.published_at_ist for i in feed(US).items] == [
        "2026-11-01T01:30:00-05:00", "2026-11-01T01:30:00-04:00", "2026-07-15T23:30:00-04:00"]
    assert [i.published_at_ist for i in feed(IN).items] == ["2026-07-15T23:30:00+05:30"]
    assert feed(US, end=date(2026, 7, 15)).summary.total == 1  # the 16th in UTC and in India
    walked, cursor = [], None
    while True:
        page = feed(US, limit=1, cursor=cursor)
        walked += [i.published_at_ist for i in page.items]
        cursor = page.next_cursor
        if cursor is None:
            break
    assert walked == [i.published_at_ist for i in feed(US).items]


# ------------------------------------------------------------------ nothing left behind
def test_no_session_or_index_constant_is_left():
    files = ["etl/intraday_store.py", "etl/ingest_intraday.py", "etl/ingest_prices.py", "etl/run_state.py",
             "etl/score_predictions.py", "etl/transform_gold.py", "models/features.py", "models/context.py",
             "jobrunner/intraday_live.py", "jobrunner/platform/stock_rows.py", "jobrunner/platform/market.py",
             "jobrunner/platform/news.py", "jobrunner/platform/warehouse.py"]
    typed = re.compile(r"""["'](Asia/Kolkata|\^NSEI)["']|time\((9|15), ?\d+\)""")
    for name in files:
        assert not typed.search((ROOT / name).read_text(encoding="utf-8")), name
    for path in (ROOT / "jobrunner").rglob("*.py"):
        assert "MARKET_PROFILE" not in path.read_text(encoding="utf-8"), path.name
    # A forgotten market in the web process is an error, not India's times.
    for function in (intraday_live.is_market_open, intraday_live.next_weekday_open_ist):
        assert inspect.signature(function).parameters["market"].default is inspect.Parameter.empty
