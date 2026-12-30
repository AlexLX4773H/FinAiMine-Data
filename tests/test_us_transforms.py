"""US Silver, Gold, models and quality checks, and that India's stay as they were."""

import json
import logging

import numpy as np
import pandas as pd
import pytest

from config import settings, spark_config, store
from config.markets import IN, US
from config.spark_config import read_delta_table, write_delta_table
from etl import qa, score_predictions, transform_gold, transform_silver
from etl.splits import repair_splits
from models import context, train
from models.context import FUNDS_GROUP, SHAREHOLDING_COLS, ModelContext, attach_sector_context
from models.features import FEATURE_COLS
from models.horizons import HORIZON_IDS, HORIZONS
from models.registry import FORECASTERS, active_models
from models.sector_gb import SectorGBForecaster
from models.stock_gb import StockGBForecaster

MODULES = (settings, qa, score_predictions, transform_gold, transform_silver, context, train)
SCORES = ["sentiment_compound", "sentiment_positive", "sentiment_negative", "sentiment_label"]


@pytest.fixture
def job(tmp_path, monkeypatch):
    """A job process that serves one country, with only that country's tables."""
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")

    def serve(market):
        monkeypatch.setattr(settings, "MARKET", market.id)
        monkeypatch.setattr(settings, "MARKET_PROFILE", market)
        paths = {key: str(tmp_path / "wh" / (market.db_prefix + key)) for key in settings.table_paths_for(market)}
        for module in MODULES:
            monkeypatch.setattr(module, "TABLE_PATHS", paths)
        monkeypatch.setattr(train, "ARTIFACTS_DIR", tmp_path / "artifacts" / market.config_subdir)
        store.ensure_seeded(env={}, market=market)
        return paths

    return serve


def sessions(n, end="2026-12-29"):
    return pd.bdate_range(end=end, periods=n).strftime("%Y-%m-%d").tolist()


def bronze_prices(tickers, n=30, seed=1):
    rng = np.random.default_rng(seed)
    frames = []
    for ticker in tickers:
        px = 100 * np.cumprod(1 + rng.normal(0.0005, 0.015, n))
        frames.append(pd.DataFrame({
            "ticker": ticker, "date": sessions(n), "open": px, "high": px * 1.01, "low": px * 0.99, "close": px,
            "adj_close": px, "volume": 1000.0, "dividends": 0.0, "stock_splits": 0.0, "source": "yfinance",
            "_ingested_at": "2026-12-30T00:00:00+00:00",
        }))
    return pd.concat(frames, ignore_index=True)


def article(ticker, headline, content, published="2026-12-29T15:00:00+00:00"):
    return {"ticker": ticker, "headline": headline, "content": content, "url": headline,
            "published_at": published, "published_at_local": published}


# ---------------------------------------------------------------- Silver

def test_us_silver_needs_no_indian_tables(job):
    paths = job(US)
    prices = bronze_prices(["AAPL", "^GSPC"])
    prices.loc[3, "close"] = np.nan
    write_delta_table(prices, paths["bronze_prices"])

    transform_silver.run_silver_pipeline()

    silver = read_delta_table(paths["silver_prices"])
    assert len(silver) == 60
    assert not [c for c in silver if c.startswith("delivery_")]
    hole = silver[silver["close"].isna()]
    assert hole["date"].tolist() == [prices.loc[3, "date"]] and hole["close_source"].isna().all()


def test_us_news_scores_only_new_or_changed_articles(job, monkeypatch):
    paths = job(US)
    news = [article("AAPL", "Apple profit surges", "great"), article("MSFT", "Apple profit surges", "great"),
            article("MSFT", "Microsoft loses a lawsuit", ""), article("MSFT", "Shares fall", None)]
    write_delta_table(pd.DataFrame(news), paths["bronze_news"])
    transform_silver.transform_silver_news()

    news[0]["content"] = "terrible loss"
    news.append(article("AAPL", "Apple wins", "good"))
    write_delta_table(pd.DataFrame(news), paths["bronze_news"])
    scored = []
    real = transform_silver.score_sentiment
    monkeypatch.setattr(transform_silver, "score_sentiment", lambda text: scored.append(text) or real(text))
    transform_silver.transform_silver_news()
    assert sorted(scored) == ["Apple profit surges terrible loss", "Apple wins good"]
    kept = read_delta_table(paths["silver_news"])

    write_delta_table(kept.iloc[:1].assign(headline="something else"), paths["silver_news"])
    transform_silver.transform_silver_news()
    full = read_delta_table(paths["silver_news"])
    order = ["ticker", "headline"]
    pd.testing.assert_frame_equal(
        kept.drop(columns="_transformed_at").sort_values(order, ignore_index=True),
        full.drop(columns="_transformed_at").sort_values(order, ignore_index=True))
    assert len(full) == 5 and full[SCORES].notna().all().all()


def test_indian_news_is_scored_again_every_run(job, monkeypatch):
    paths = job(IN)
    write_delta_table(pd.DataFrame([article("TCS.NS", "TCS gains", "good")]), paths["bronze_news"])
    scored = []
    real = transform_silver.score_sentiment
    monkeypatch.setattr(transform_silver, "score_sentiment", lambda text: scored.append(text) or real(text))
    transform_silver.transform_silver_news()
    transform_silver.transform_silver_news()
    assert len(scored) == 2


@pytest.mark.parametrize("ratio", [1.281, 1.196, 1.025, 0.947, 2.39, 0.487329])
def test_us_spin_off_ratio_does_not_rescale_an_adjusted_history(job, ratio):
    paths = job(US)
    prices = bronze_prices(["GE"], n=120)
    # An ordinary fall of exactly the size of the ratio, weeks before the spin-off.
    price_cols = ["open", "high", "low", "close", "adj_close"]
    prices.loc[60:, price_cols] = prices.loc[60:, price_cols] / prices.loc[60, "close"] * prices.loc[59, "close"] / ratio
    prices.loc[100, "stock_splits"] = ratio
    write_delta_table(prices, paths["bronze_prices"])

    silver = transform_silver.transform_silver_prices().reset_index(drop=True)

    assert (silver["split_factor"] == 1).all()
    pd.testing.assert_frame_equal(silver[price_cols], prices[price_cols])


@pytest.mark.parametrize("ratio", [2.0, 3.0, 20.0, 1.5, 0.125, 0.333333])
def test_us_share_split_that_yahoo_left_open_is_still_repaired(ratio):
    prices = bronze_prices(["GE"], n=120)
    prices.loc[:, ["close", "adj_close"]] = 100.0
    prices.loc[100:, ["close", "adj_close"]] = 100.0 / ratio
    prices.loc[100, "stock_splits"] = ratio
    out = repair_splits(prices, odd_ratios=False)
    np.testing.assert_allclose(out["close"], 100.0 / ratio)


# ---------------------------------------------------------------- Gold

@pytest.mark.parametrize("market,stock", [(US, "AAPL"), (IN, "TCS.NS")])
def test_gold_delivery_columns_and_index(job, market, stock):
    paths = job(market)
    prices = bronze_prices([stock, market.index_ticker])
    prices["daily_return"] = prices.groupby("ticker")["close"].pct_change()
    write_delta_table(prices, paths["silver_prices"])

    transform_gold.run_gold_pipeline()

    gold = read_delta_table(paths["gold_stock_features"])
    summary = read_delta_table(paths["gold_portfolio_summary"])
    for frame in (gold, summary):
        assert ("delivery_spike" in frame) == (market == IN)
        assert "delivery_pct" not in frame
    wide = gold.pivot(index="date", columns="ticker", values="daily_return")
    excess = gold[gold["ticker"] == stock].set_index("date")["excess_return"].sort_index()
    np.testing.assert_allclose(excess, wide[stock] - wide[market.index_ticker])
    assert excess.notna().sum() == 29


def test_sentiment_counts(job):
    paths = job(US)
    rows = [article("AAPL", f"h{i}", "") | {"sentiment_compound": v, "sentiment_label": label}
            for i, (v, label) in enumerate([(0.5, "Bullish"), (0.1, "Bullish"), (-0.4, "Bearish"), (0.0, "Neutral")])]
    write_delta_table(pd.DataFrame(rows), paths["silver_news"])
    transform_gold.transform_gold_sentiment_agg()
    row = read_delta_table(paths["gold_sentiment_agg"]).iloc[0]
    assert (row["news_count"], row["bullish_count"], row["bearish_count"], row["neutral_count"]) == (4, 2, 1, 1)
    assert row["avg_sentiment"] == 0.05


# ---------------------------------------------------------------- models

def test_us_context_never_touches_ownership(job, monkeypatch, caplog):
    paths = job(US)
    write_delta_table(pd.DataFrame([{"ticker": "AAPL", "macro": "Technology", "sector": "Technology"}]),
                      paths["silver_company_profile"])
    read = []
    monkeypatch.setattr(context, "read_delta_table", lambda path: read.append(path) or read_delta_table(path))
    loaded = context.load_model_context()
    assert read == [paths["silver_company_profile"]]
    assert loaded.has_profiles and not loaded.has_shareholding
    assert not caplog.records


def test_stock_model_inputs_per_country(job):
    job(US)
    assert {StockGBForecaster.features_for_horizon(h.sessions) for h in HORIZONS} == {FEATURE_COLS}
    job(IN)
    assert StockGBForecaster.features_for_horizon(21) == FEATURE_COLS
    assert StockGBForecaster.features_for_horizon(63) == FEATURE_COLS + SHAREHOLDING_COLS


def test_us_stocks_are_grouped_by_their_own_sectors(job):
    job(US)
    banks, tech = ["BRK-B", "JPM", "BAC", "C"], ["AAPL", "MSFT", "NVDA", "ORCL"]
    profiles = pd.DataFrame(
        [{"ticker": t, "macro": "Financial Services", "sector": "Financial Services"} for t in banks]
        + [{"ticker": t, "macro": "Technology", "sector": "Technology"} for t in tech]
        + [{"ticker": t, "macro": None, "sector": None} for t in ("SPY", "QQQ")])
    prices = bronze_prices([*banks, *tech, "SPY", "QQQ", "NEWCO", "^GSPC"], n=20)
    panel, _, _ = train.build_feature_panel(prices)
    groups = attach_sector_context(panel, profiles).groupby("ticker")["sector_group"].first()
    assert groups["BRK-B"] == groups["JPM"] == "Financial Services"
    assert groups["AAPL"] == "Technology"
    assert groups["SPY"] == groups["NEWCO"] == FUNDS_GROUP


def test_us_training_writes_only_us_tables_and_artifacts(job, tmp_path, monkeypatch, caplog):
    paths = job(US)
    stocks = ["AAPL", "MSFT", "NVDA", "BRK-B"]
    prices = bronze_prices([*stocks, "^GSPC"], n=420)
    prices = prices[(prices["ticker"] != "BRK-B") | (prices["date"] >= sessions(150)[0])]  # too short for stock-gb
    write_delta_table(prices, paths["gold_stock_features"])
    write_delta_table(pd.DataFrame({"ticker": stocks, "macro": "Technology", "sector": "Technology"}),
                      paths["silver_company_profile"])
    monkeypatch.setattr(train, "HORIZONS", tuple(h for h in HORIZONS if h.id in ("1D", "3M")))

    with caplog.at_level(logging.WARNING):
        _, report = train.train_and_predict_with_report()

    assert report.ok and report.succeeded == ["pooled-gb", "stock-gb", "sector-gb"]
    assert not [r for r in caplog.records if "shareholding" in r.getMessage()]
    written = {p.name for p in (tmp_path / "wh").iterdir()}
    assert {n for n in written if "gold" in n} >= {"us_gold_predictions", "us_gold_prediction_guesses",
                                                   "us_gold_prediction_backtests"}
    assert all(name.startswith("us_") for name in written)
    assert {p.name for p in (tmp_path / "artifacts").iterdir()} == {"us"}
    manifest = json.loads((tmp_path / "artifacts/us/stock-gb/manifest.json").read_text())
    assert manifest["has_shareholding"] is False
    for horizon in manifest["horizons"].values():
        assert horizon["features"] == list(FEATURE_COLS)

    guesses = read_delta_table(paths["gold_prediction_guesses"])
    assert set(guesses.loc[guesses["model_id"] == "stock-gb", "ticker"]) == {"AAPL", "MSFT", "NVDA"}
    assert set(guesses.loc[guesses["model_id"] == "pooled-gb", "ticker"]) == set(stocks)
    assert not [i for i in qa.run_qa(expect_predictions=True) if "BRK-B" in i]

    _, again = train.train_and_predict_with_report(forecasters=FORECASTERS[:1])
    assert again.guesses_written == 8
    assert len(read_delta_table(paths["gold_prediction_guesses"])) == len(guesses) + 8


def test_artifacts_folder_per_country(load_settings, tmp_path):
    env = {"ARTIFACTS_DIR": str(tmp_path / "models")}
    assert load_settings(env).ARTIFACTS_DIR == tmp_path / "models"
    assert not (tmp_path / "models/us").exists()
    assert load_settings(env | {"MARKET": "US"}).ARTIFACTS_DIR == tmp_path / "models/us"


@pytest.mark.parametrize("model_cls", FORECASTERS)
def test_a_model_fitted_per_group_equals_one_fitted_on_that_group_alone(job, model_cls):
    """Stocks may be fitted side by side; the guesses must not depend on it."""
    job(US)
    prices = bronze_prices([*"ABCDEFGH", "^GSPC"], n=400)
    panel, _, closes = train.build_feature_panel(prices)
    profiles = pd.DataFrame({"ticker": list("ABCDEFGH"), "macro": ["X"] * 4 + ["Y"] * 4, "sector": ["X"] * 4 + ["Y"] * 4})
    panel = context.enrich_model_panel(panel, ModelContext(profiles, pd.DataFrame()))
    frame = panel.assign(label=train.attach_horizon_label(panel, closes, 5)).dropna(subset=["label"])
    model = model_cls()
    model.fit(frame, 5)
    whole = model.predict(frame)
    assert np.isfinite(whole).all()
    if model_cls in (StockGBForecaster, SectorGBForecaster):
        part = frame[frame["ticker"].isin(["A"] if model_cls is StockGBForecaster else list("ABCD"))]
        alone = model_cls()
        alone.fit(part, 5)
        np.testing.assert_array_equal(alone.predict(part), whole[frame["ticker"].isin(part["ticker"].unique())])


# ---------------------------------------------------------------- reading only what is needed

def test_read_delta_table_columns(tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    path = str(tmp_path / "t")
    write_delta_table(pd.DataFrame({"a": [1, 2], "b": ["x", None], "ticker": ["A", "B"]}), path, partition_by=["ticker"])
    assert list(read_delta_table(path)) == ["a", "b", "ticker"]
    some = read_delta_table(path, columns=["b", "ticker", "missing"]).sort_values("ticker", ignore_index=True)
    assert list(some) == ["b", "ticker"] and some["b"].isna().tolist() == [False, True]
    assert read_delta_table(str(tmp_path / "none"), columns=["a"]).empty


# ---------------------------------------------------------------- quality checks

def us_gold(paths, tickers=("AAPL", "^GSPC"), n=5, **changes):
    gold = bronze_prices(tickers, n=n).assign(**changes)
    for key in ("silver_prices", "gold_stock_features"):
        write_delta_table(gold, paths[key])
    return gold


def test_us_checks_name_twenty_missing_stocks_and_the_index(job, monkeypatch):
    paths = job(US)
    us_gold(paths, tickers=("AAPL",))
    tracked = ["AAPL", "^GSPC", *(f"S{i:02d}" for i in range(30))]
    monkeypatch.setattr(store, "tracked_tickers", lambda: tracked)
    issue = next(i for i in qa.run_qa() if "without a row" in i)
    assert "31 tracked tickers" in issue and "^GSPC" in issue
    assert "S18" in issue and "S19" not in issue and issue.endswith("and 11 more")

    monkeypatch.setattr(store, "tracked_tickers", lambda: tracked[:21])
    issue = next(i for i in qa.run_qa() if "without a row" in i)
    assert "S18" in issue and "more" not in issue


def test_us_checks_name_stocks_with_a_hole_in_their_history():
    days = ["2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24"]
    has = {"^GSPC": days, "FULL": days, "NEW": days[2:], "GONE": days[:2], "HOLE": [days[0], days[3]]}
    frame = pd.DataFrame([(t, d, 1.0) for t, ds in has.items() for d in ds], columns=["ticker", "date", "close"])
    (issue,) = qa._issues_session_gaps(frame, "silver_prices", "^GSPC")
    assert "1 stock(s) lack sessions" in issue and issue.endswith("HOLE 2")
    assert qa._issues_session_gaps(frame[frame.ticker != "HOLE"], "silver_prices", "^GSPC") == []
    assert qa._issues_session_gaps(frame[frame.ticker != "^GSPC"], "silver_prices", "^GSPC") == []


def test_indian_checks_still_name_every_missing_stock(job, monkeypatch):
    paths = job(IN)
    us_gold(paths, tickers=("TCS.NS", "^NSEI"))
    monkeypatch.setattr(store, "tracked_tickers", lambda: ["TCS.NS", *(f"S{i:02d}.NS" for i in range(30))])
    issue = next(i for i in qa.run_qa() if "without a row" in i)
    assert "S29.NS" in issue and "more" not in issue


def test_us_checks_accept_days_without_trades_but_flag_zero_prices(job, monkeypatch):
    paths = job(US)
    monkeypatch.setattr(store, "tracked_tickers", lambda: ["AAPL", "^GSPC"])
    us_gold(paths, volume=0.0)
    assert qa.run_qa() == []
    us_gold(paths, open=0.0)
    issues = qa.run_qa()
    assert any("zero open" in i for i in issues)
    assert not [i for i in issues if any(w in i.lower() for w in ("fund", "deliver", "nse", "nifty"))]


def test_prediction_checks_read_the_whole_ledger(job, monkeypatch):
    paths = job(US)
    monkeypatch.setattr(store, "tracked_tickers", lambda: ["AAPL", "^GSPC"])
    day = us_gold(paths)["date"].max()
    guesses = pd.DataFrame([
        {"guess_id": f"{m.id}-{h}", "model_id": m.id, "model_version": m.version, "ticker": "AAPL", "as_of_date": day,
         "horizon": h, "direction": "UP", "predicted_return": 0.01} for m in active_models() for h in HORIZON_IDS])
    write_delta_table(guesses, paths["gold_prediction_guesses"])
    assert not qa.run_qa(expect_predictions=True)

    bad = pd.concat([guesses, guesses.iloc[:1]], ignore_index=True)
    bad.loc[1, "predicted_return"] = -0.01
    bad.loc[2, "predicted_return"] = np.inf
    bad.loc[3, "direction"] = "SIDEWAYS"
    write_delta_table(bad[bad["horizon"] != "1Y"], paths["gold_prediction_guesses"])
    slot = {"model_id": "m", "ticker": "AAPL", "as_of_date": day, "horizon": "1D", "counted": True}
    write_delta_table(pd.DataFrame([slot, slot, slot | {"counted": False}]), paths["gold_prediction_outcomes"])
    text = "\n".join(qa.run_qa(expect_predictions=True))
    for part in ("1 duplicate guess_id", "1 row(s) with invalid direction", "1 row(s) with non-finite",
                 "1 row(s) where direction disagrees", "missing guesses for stock-gb/1Y", "1 duplicate counted"):
        assert part in text
