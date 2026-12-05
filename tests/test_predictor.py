"""The return model must train on the full price history, even when news or delivery data is recent only."""

import numpy as np
import pandas as pd

from etl.transform_gold import compute_technical_indicators
from models.predictor import StockPredictor


def gold_frame(n=300, news_days=5, delivery_days=15, seed=0):
    """A gold_stock_features-like frame for one ticker: dense prices, sparse news and delivery %."""
    rng = np.random.default_rng(seed)
    close = 100 * np.cumprod(1 + rng.normal(0, 0.01, n))
    df = pd.DataFrame({
        "ticker": "AAA.NS",
        "date": pd.bdate_range("2025-01-01", periods=n).strftime("%Y-%m-%d"),
        "close": close, "adj_close": close, "high": close * 1.01, "low": close * 0.99,
        "delivery_pct": np.nan,
    })
    if delivery_days:
        df.loc[df.index[-delivery_days:], "delivery_pct"] = rng.uniform(30, 60, delivery_days)
    df["daily_return"] = df["close"].pct_change()
    df = compute_technical_indicators(df)
    df["excess_return"] = df["daily_return"] - 0.0005
    df["avg_sentiment"] = np.nan
    if news_days:
        df.loc[df.index[-news_days:], "avg_sentiment"] = 0.3
    df["news_present"] = df["avg_sentiment"].notna().astype(int)
    return df


def test_trains_on_full_history_when_news_and_delivery_are_recent_only():
    df = gold_frame()
    result = StockPredictor().train(df)
    assert result["status"] == "success", result
    # About 300 rows minus the 50-day SMA warm-up: the sparse columns must not cut it to ~5 rows.
    assert result["train_samples"] + result["test_samples"] > 200
    assert {"avg_sentiment", "delivery_spike"} <= set(StockPredictor().feature_cols)


def test_prediction_is_for_the_last_feature_date():
    df = gold_frame()
    predictor = StockPredictor()
    assert predictor.train(df)["status"] == "success"
    prediction = predictor.predict_next(df)
    assert prediction["as_of_date"] == df["date"].iloc[-1]
    assert np.isfinite(prediction["predicted_return"])


def test_without_any_news_or_delivery_data_still_trains():
    result = StockPredictor().train(gold_frame(news_days=0, delivery_days=0))
    assert result["status"] == "success", result
