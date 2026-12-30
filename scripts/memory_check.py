"""Run with python -m scripts.memory_check. Each scenario gets a fresh serving process."""

import argparse
import multiprocessing as mp
import statistics
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from itertools import chain
from pathlib import Path

import numpy as np
import pandas as pd
import psutil
import pyarrow as pa
from deltalake import write_deltalake

from config.markets import IN, US
from jobrunner.config import Settings
from jobrunner.platform.company_financials import load_shareholding_map
from jobrunner.platform.instruments import load_instruments
from jobrunner.platform.market import build_market_overview
from jobrunner.platform.news import load_articles, query_news
from jobrunner.platform.predictions import get_board, get_latest, get_stock_predictions, load_prediction_snapshot
from jobrunner.platform.stock_rows import build_detail, build_stocks_response, load_snapshot
from jobrunner.platform.universe import Universe, UniverseStock
from jobrunner.platform.warehouse import TABLES, Warehouse
from models.horizons import HORIZON_SESSIONS

# India baseline row counts and mean non-null string lengths. Unmarked fields
# are doubles, i and b mark integers and booleans. Features follow GOLD_DDLS.
TABLE_DATA = {
    "gold_stock_features": (164219,
        "ticker:10 date:10 open high low close adj_close volume dividends stock_splits market:2 "
        "currency:3 source:8 _run_id:12 _ingested_at:32 symbol:7 delivery_qty delivery_pct "
        "daily_return price_change _transformed_at:32 sma_20 sma_50 sma_200 ema_12 ema_26 macd "
        "macd_signal macd_hist bb_middle bb_upper bb_lower bb_pct_b bb_bandwidth rsi_14 atr_14 "
        "week_52_high week_52_low dist_52w volatility_20d delivery_spike nifty_return excess_return "
        "avg_sentiment news_count news_present:i"),
    "gold_sentiment_agg": (1051,
        "ticker:10 date:10 avg_sentiment news_count:i bullish_count:i bearish_count:i neutral_count:i "
        "_transformed_at:32"),
    "gold_predictions": (341,
        "ticker:10 as_of_date:10 current_close predicted_return implied_close baseline_return "
        "direction:7 model_version:7 horizon:9 test_mae_return test_direction_accuracy "
        "baseline_mae_return baseline_direction_accuracy beats_baseline:b train_end_date:10 "
        "_predicted_at:32"),
    "gold_prediction_guesses": (4780,
        "guess_id:32 model_id:9 model_version:3 run_id:12 ticker:10 as_of_date:10 horizon:2 "
        "horizon_sessions:i issued_at:32 origin_close predicted_return implied_close direction:3 "
        "train_end_date:10 target_date_est:10"),
    "gold_prediction_outcomes": (560,
        "guess_id:32 model_id:10 model_version:5 ticker:10 as_of_date:10 horizon:2 target_date:10 "
        "realized_return right:b always_up_right:b abs_error counted:b reason:5 scored_at:32"),
    "gold_prediction_backtests": (64,
        "model_id:9 model_version:3 run_id:12 horizon:2 tested_from:10 tested_to:10 n:i right_pct "
        "always_up_pct up_said:i up_right:i down_said:i down_right:i mae baseline_mae periods:i "
        "created_at:32"),
    "silver_news": (4980,
        "ticker:9 headline:87 source:22 url:309 published_at:25 published_at_ist:25 content:112 "
        "market:2 currency:3 _run_id:12 _ingested_at:32 symbol:7 sentiment_compound sentiment_positive "
        "sentiment_negative sentiment_label:7 _transformed_at:32"),
    "silver_fundamentals": (74,
        "ticker:10 period:3 revenue net_income eps pe_ratio market_cap debt_to_equity pb_ratio "
        "dividend_yield market:2 currency:3 source:8 _run_id:12 _ingested_at:32 symbol:7 profit_margin "
        "_transformed_at:32"),
    "silver_company_logos": (73,
        "ticker:10 logo_url:99 logo_source:8 source_page:37 item_id:8 checked_at:32 _run_id:12"),
    "silver_shareholding": (1927,
        "ticker:10 filing_id:23 published_at:25 revision:2 source:3 source_url:86 _run_id:12 "
        "_ingested_at:25 quarter_end:10 promoters_pct public_reported_pct employee_trusts_pct dii_pct "
        "fii_pct public_pct mutual_funds_pct government_pct coverage:8"),
    "silver_financial_results": (1455,
        "ticker:10 filing_id:24 published_at:25 revision:1 source:3 source_url:93 _run_id:12 "
        "_ingested_at:25 period_start:10 period_end:10 period_type:6 consolidated:b revenue "
        "other_income total_income profit owners_profit basic_eps equity owners_equity paid_up_capital "
        "face_value current_borrowings noncurrent_borrowings total_debt coverage:8"),
    "silver_company_profile": (146,
        "ticker:10 filing_id:28 published_at:0 revision:1 source:3 source_url:0 _run_id:12 "
        "_ingested_at:25 as_of_date:10 macro:16 sector:19 industry:14 basic_industry:20 issued_shares "
        "face_value market_cap book_value roe_pct debt_to_equity dividend_yield_pct trailing_eps "
        "trailing_pe price_to_book"),
    "bronze_instruments": (17786,
        "source:5 code:6 kind:8 symbol:7 name:43 isin:12 isin_alt:12 series:1 _run_id:12 "
        "_ingested_at:32"),
    "silver_fx_rates": (2600, "rate_date:10 base:3 quote:3 rate source:8 _run_id:12 _ingested_at:32"),
}

FEATURES = "gold_stock_features"
CTX = mp.get_context("spawn")


def symbols(market):
    return [f"S{i:04d}" for i in range(503 if market == US else 73)]


def random_text(rng, n, width):
    chars = rng.integers(97, 123, size=(n, width), dtype=np.uint8)
    return pa.Array.from_buffers(pa.string(), n, [
        None, pa.py_buffer(np.arange(n + 1, dtype=np.int32) * width), pa.py_buffer(chars)
    ])


GROWING = {"gold_prediction_guesses", "gold_prediction_outcomes", "silver_news"}


def year_batches(key, market, days, refresh):
    rng = np.random.default_rng(123 + int(refresh))
    stocks = symbols(market)
    per_day = 12023 if market == US else 1745
    news = key == "silver_news"
    size = (760000 if market == US else 110000) if news else 252 * per_day
    sources = random_text(rng, 64, 22)
    dates = pa.array(days[-252:])
    times = pa.array([d + "T12:00:00+00:00" for d in days[-252:]])
    issued = pa.array([d + "T12:00:00.000000+00:00" for d in days[-252:]])
    for start in range(0, size, 70000):
        n = min(70000, size - start)
        pos = np.arange(start, start + n)
        slot = pos % per_day
        day = pos // per_day
        horizon = slot % 8
        sessions = np.array(list(HORIZON_SESSIONS.values()))[horizon]
        # Independent of the other columns, identical in both prediction tables.
        ids = np.random.default_rng(start + int(refresh)).bytes(16 * n).hex().encode()
        offsets = pa.py_buffer(np.arange(n + 1, dtype=np.int32) * 32)
        data = {}
        if news:
            article = np.arange(n) * 5 // 7
            day = pos * 252 // size
            data.update(url=random_text(rng, int(article[-1])+1, 309).take(article),
                        ticker=pa.array(stocks).take(pos % len(stocks)),
                        source=sources.take(article % len(sources)),
                        published_at=times.take(day),
                        sentiment_label=pa.array(["bullish", "bearish", "neutral"]).take(article % 3))
            data[market.news_time_column] = times.take(day)
        else:
            data.update(guess_id=pa.Array.from_buffers(pa.string(), n, [None, offsets, pa.py_buffer(ids)]),
                        model_id=pa.array(["pooled-gb", "stock-gb", "sector-gb"]).take(slot // 8 % 3),
                        ticker=pa.array(stocks).take(slot // 24), horizon_sessions=sessions,
                        horizon=pa.array(list(HORIZON_SESSIONS)).take(horizon),
                        issued_at=issued.take(day), direction=pa.array(["UP", "DOWN"]).take(pos % 2),
                        as_of_date=dates.take(day), train_end_date=dates.take(day),
                        target_date=dates.take(np.minimum(day + sessions, 251)),
                        target_date_est=dates.take(np.minimum(day + sessions, 251)))
        columns = {}
        for spec in TABLE_DATA[key][1].split():
            name, _, kind = spec.partition(":")
            if name == IN.news_time_column:
                name = market.news_time_column
            if name in data:
                columns[name] = data[name]
            elif kind == "b":
                columns[name] = rng.random(n) > .5
            elif kind:
                columns[name] = random_text(rng, n, int(kind))
            else:
                columns[name] = rng.random(n)
        batch = pa.record_batch(columns)
        if key == "gold_prediction_outcomes":
            batch = batch.filter(pa.array(day + sessions < 252))
        yield batch


def generate(root, market, refresh=False, one_year=False):
    rng = np.random.default_rng(42 + int(refresh))
    stocks = symbols(market)
    days = pd.bdate_range(end="2026-12-29", periods=2512).strftime("%Y-%m-%d").to_numpy()
    tickers = stocks + [market.index_ticker]
    for key, (rows, fields) in TABLE_DATA.items():
        if one_year and key in GROWING:
            batches = year_batches(key, market, days, refresh)
            first = next(batches)
            reader = pa.RecordBatchReader.from_batches(first.schema, chain([first], batches))
            write_deltalake(str(root / (market.db_prefix + TABLES[key])), reader, mode="overwrite",
                            partition_by=["ticker"] if key == "silver_news" else None)
            continue
        if refresh and key != FEATURES:
            continue
        n = rows
        if key == "silver_fx_rates":
            dates = pd.bdate_range(end="2026-12-29", periods=n).strftime("%Y-%m-%d").to_numpy()
        elif market == US and key not in {"gold_prediction_guesses", "gold_prediction_outcomes",
                                         "gold_prediction_backtests"}:
            n = round(rows * len(stocks) / 73)
        if key == FEATURES:
            n = len(tickers) * len(days) if market == US else rows
            sessions = n // len(tickers)
            ticker = np.repeat(tickers, sessions)
            dates = np.tile(days[-sessions:], len(tickers))
            ticker = np.append(ticker, [market.index_ticker] * (n - len(ticker)))
            dates = np.append(dates, days[:n - len(dates)])
        elif key != "silver_fx_rates":
            ticker = np.resize(stocks, n)
            dates = rng.choice(days, n)
        data = {}
        for spec in fields.split():
            name, _, kind = spec.partition(":")
            if name == IN.news_time_column:
                name = market.news_time_column
            if market == US and name.startswith("delivery_"):
                continue
            if name in ("ticker", "symbol") and key != "bronze_instruments":
                values = ticker
            elif name == "date" or name.endswith("_date") or name in {
                "period_start", "period_end", "quarter_end", "target_date_est", "tested_from", "tested_to"
            }:
                values = dates
            elif name in ("published_at", market.news_time_column, "issued_at"):
                values = [d + "T12:00:00+00:00" for d in dates]
            elif name == "rate":
                values = rng.uniform(70, 95, n)
            elif name in ("base", "quote"):
                values = np.repeat("USD" if name == "base" else "INR", n)
            elif name == "period_type":
                values = rng.choice(["quarter", "year"], n)
            elif name == "coverage":
                values = rng.choice(["partial", "complete"], n)
            elif name == "model_id":
                values = rng.choice(["stock-gb", "pooled-gb", "sector-gb"], n)
            elif name == "horizon":
                values = rng.choice(["1D", "2D", "1W", "2W", "1M", "3M", "6M", "1Y"], n)
            elif name == "guess_id":
                values = [f"{i:032x}" for i in range(n)]
            elif name == "logo_url":
                values = ["https://example.org/" + s for s in random_text(rng, n, 79).to_pylist()]
            elif name == "source" and key == "bronze_instruments":
                values = rng.choice(["nasdaq", "nyse"] if market == US else ["nse_eq", "amfi"], n)
            elif not kind:
                values = rng.random(n)
            elif kind in ("i", "b"):
                values = rng.integers(0, 50, n) if kind == "i" else rng.random(n) > 0.5
            elif kind == "0":
                values = pa.nulls(n, pa.string())
            else:
                values = random_text(rng, n, int(kind))
            data[name] = values
        write_deltalake(str(root / (market.db_prefix + TABLES[key])), pa.table(data),
                        mode="overwrite", partition_by=["ticker"] if key == FEATURES else None)


def requests(root, market, clock):
    wh = Warehouse(root, market=market, clock=clock)
    uni = Universe([UniverseStock(t, t, t) for t in symbols(market)], [])
    settings = Settings("", "", root, root, 1, 1, "", "")
    calls = (
        lambda: build_market_overview(wh, uni, settings),
        lambda: build_stocks_response(wh, uni, settings),
        lambda: build_detail(wh, uni, settings, uni.stocks[0].symbol),
    )
    return wh, uni, calls


def serve(wh, uni, calls, concurrent=False):
    if concurrent:
        barrier = threading.Barrier(8)

        def first(i):
            barrier.wait()
            return calls[i % 3]()

        with ThreadPoolExecutor(8) as pool:
            list(pool.map(first, range(8)))
    else:
        for call in calls:
            if call() is None:
                raise RuntimeError("Missing dashboard response")
    load_articles(wh, uni)
    load_shareholding_map(wh)
    load_instruments(wh)


def kernel_peak(process):
    if hasattr(process.memory_info(), "peak_wset"):
        return process.memory_info().peak_wset
    status = Path("/proc/self/status")
    if status.exists():
        for line in status.read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
    return 0


def route_times(wh, uni, one_year):
    today = date(2026, 12, 29)
    def feed(**kwargs):
        options = dict(symbols=[], sentiment=None, source=None, start=date(2016, 1, 1),
                       end=None, cursor=None, limit=25, today=today)
        return query_news(wh, uni, **(options | kwargs))

    first = feed()
    deep = feed(end=date(2026 if one_year else 2017, 3, 1))
    routes = {
        "board": lambda: get_board(wh),
        "latest": lambda: get_latest(wh, uni),
        "history": lambda: get_stock_predictions(wh, uni, uni.stocks[0].symbol),
        "news": lambda: feed(start=None),
        "stock": lambda: feed(symbols=[uni.stocks[0].symbol]),
        "sentiment": lambda: feed(sentiment="bullish"),
        "source": lambda: feed(source=first.items[0].source),
        "range": feed,
        "deep": lambda: feed(cursor=deep.next_cursor),
    }
    elapsed = {}
    for name, call in routes.items():
        start = time.perf_counter()
        call()
        elapsed[name] = round(1000 * (time.perf_counter() - start), 2)
    return elapsed


def retained(wh, uni):
    articles = load_articles(wh, uni)
    snap = load_prediction_snapshot(wh)
    facts = articles.facts.nbytes + articles.links.base.nbytes
    latest = snap.guesses.memory_usage(index=True, deep=True).sum()
    outcomes = sys.getsizeof(snap.outcomes_by_guess) + sum(
        sys.getsizeof(row) + sum(map(sys.getsizeof, row.values())) for row in snap.outcomes_by_guess.values()
    )
    print(f"{wh.market.db_prefix or 'IN'} news {len(articles.facts)} articles {facts/1e6:.2f} MB "
          f"latest {len(snap.guesses)} rows {latest/1e6:.2f} MB outcomes {outcomes/1e6:.2f} MB", flush=True)


def measure(root, scenario, limit, one_year):
    now = 0
    india = requests(root, IN, lambda: now)
    serve(*india)
    process = psutil.Process()
    base = peak = process.memory_info().rss
    stop = threading.Event()

    def sample():
        nonlocal peak
        while not stop.wait(0.01):
            peak = max(peak, process.memory_info().rss)

    thread = threading.Thread(target=sample, daemon=True)
    thread.start()
    us = requests(root, US, lambda: now)
    start = time.perf_counter()
    serve(*us, concurrent=scenario == "concurrent")
    cold = time.perf_counter() - start
    if scenario == "refresh":
        old = load_snapshot(us[0])
        writer = CTX.Process(target=generate, args=(root, US, True, one_year))
        writer.start()
        writer.join()
        if writer.exitcode:
            raise RuntimeError("refresh failed")
        now += 61
        serve(*us)
        assert old is not load_snapshot(us[0])
        del old
    serving_peak = max(peak, kernel_peak(process))
    warm = []
    for call in us[2]:
        times = []
        for _ in range(7):
            start = time.perf_counter()
            call()
            times.append((time.perf_counter() - start) * 1000)
        warm.append(round(statistics.median(times), 3))
    routes = route_times(*us[:2], one_year)
    if scenario == "first":
        retained(*india[:2])
        retained(*us[:2])
    stop.set()
    thread.join()
    steady = process.memory_info().rss
    kernel = kernel_peak(process)
    peak = max(peak, steady)
    kernel_mb = f"{(kernel-base)/1e6:.1f}" if kernel else "unavailable"
    print(f"{scenario} India={base/1e6:.1f} MB added sampled={(peak-base)/1e6:.1f} "
          f"kernel={kernel_mb} steady={(steady-base)/1e6:.1f} MB "
          f"cold={cold:.3f}s warm overview/stocks/detail={warm} ms", flush=True)
    total = max(peak, kernel) / 1e6
    print(f"total peak={total:.1f} MB routes ms={routes} before warm={serving_peak/1e6:.1f} MB", flush=True)
    if (total > 1520 if one_year else total - base / 1e6 > limit) or max(routes.values()) >= 2000:
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit-mb", type=float, default=600)
    parser.add_argument("--one-year", action="store_true")
    args = parser.parse_args()
    print(f"pandas {pd.__version__}", flush=True)
    failed = False
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for market in (IN, US):
            generate(root, market, one_year=args.one_year)
        for scenario in ("first", "refresh", "concurrent"):
            child = CTX.Process(target=measure, args=(root, scenario, args.limit_mb, args.one_year))
            child.start()
            child.join()
            if child.exitcode:
                print(f"{scenario} exit {child.exitcode}", flush=True)
                failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
