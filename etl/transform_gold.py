"""
Gold: technicals, delivery spike, vs-Nifty, sentiment join, ticker-level portfolio snapshot.
"""

import datetime
import logging
from typing import Optional

import numpy as np
import pandas as pd

from config import settings
from config.market_args import require_market
from config.markets import IN
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import read_delta_table, write_delta_table
from etl import run_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

SUMMARY_COLS = [
    "ticker", "summary_date", "date", "close", "adj_close", "daily_return", "excess_return",
    "nifty_return", "rsi_14", "macd_hist", "delivery_pct", "delivery_spike", "avg_sentiment",
    "news_count", "news_present", "volatility_20d", "dist_52w", "return_rank",
]


def _true_range(df: pd.DataFrame) -> pd.Series:
    prev_close = df["close"].shift(1)
    tr1 = df["high"] - df["low"]
    tr2 = (df["high"] - prev_close).abs()
    tr3 = (df["low"] - prev_close).abs()
    return pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)


def compute_technical_indicators(df_ticker: pd.DataFrame) -> pd.DataFrame:
    df = df_ticker.sort_values(by="date").copy()
    close = df["close"]

    df["sma_20"] = close.rolling(window=20, min_periods=20).mean()
    df["sma_50"] = close.rolling(window=50, min_periods=50).mean()
    df["sma_200"] = close.rolling(window=200, min_periods=200).mean()
    df["ema_12"] = close.ewm(span=12, adjust=False, min_periods=12).mean()
    df["ema_26"] = close.ewm(span=26, adjust=False, min_periods=26).mean()

    df["macd"] = df["ema_12"] - df["ema_26"]
    df["macd_signal"] = df["macd"].ewm(span=9, adjust=False, min_periods=9).mean()
    df["macd_hist"] = df["macd"] - df["macd_signal"]

    rolling_std = close.rolling(window=20, min_periods=20).std()
    df["bb_middle"] = df["sma_20"]
    df["bb_upper"] = df["bb_middle"] + (2 * rolling_std)
    df["bb_lower"] = df["bb_middle"] - (2 * rolling_std)
    bb_span = df["bb_upper"] - df["bb_lower"]
    df["bb_pct_b"] = np.where(bb_span > 0, (close - df["bb_lower"]) / bb_span, np.nan)
    df["bb_bandwidth"] = np.where(df["bb_middle"] > 0, bb_span / df["bb_middle"], np.nan)

    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    df["rsi_14"] = 100.0 - (100.0 / (1.0 + rs))

    df["atr_14"] = _true_range(df).rolling(window=14, min_periods=14).mean()

    df["week_52_high"] = close.rolling(window=252, min_periods=20).max()
    df["week_52_low"] = close.rolling(window=252, min_periods=20).min()
    rng = df["week_52_high"] - df["week_52_low"]
    df["dist_52w"] = np.where(rng > 0, (close - df["week_52_low"]) / rng, np.nan)

    if "daily_return" in df.columns:
        df["volatility_20d"] = df["daily_return"].rolling(window=20, min_periods=20).std() * np.sqrt(252)

    if "delivery_pct" in df.columns:
        dmean = df["delivery_pct"].rolling(window=20, min_periods=5).mean()
        df["delivery_spike"] = np.where(dmean > 0, df["delivery_pct"] / dmean, np.nan)
    elif settings.MARKET_PROFILE == IN:
        df["delivery_spike"] = np.nan

    return df


def transform_gold_sentiment_agg():
    logger.info("Transforming silver_news → gold_sentiment_agg...")
    market = settings.MARKET_PROFILE
    df = read_delta_table(TABLE_PATHS["silver_news"], columns=[
        "ticker", "headline", "published_at", market.news_time_column, "sentiment_compound", "sentiment_label",
    ])
    if df.empty:
        logger.warning("No data in silver_news.")
        return df

    if market != IN:
        # The offset changes with daylight saving, and pandas needs one zone to take the local day.
        published = pd.to_datetime(df[market.news_time_column], utc=True, errors="coerce", format="ISO8601")
        df["date"] = published.dt.tz_convert(market.tz).dt.strftime("%Y-%m-%d")
    elif market.news_time_column in df.columns:
        df["date"] = pd.to_datetime(df[market.news_time_column], errors="coerce").dt.strftime("%Y-%m-%d")
    else:
        df["date"] = pd.to_datetime(df["published_at"], errors="coerce").dt.strftime("%Y-%m-%d")
    df = df.dropna(subset=["date"])
    df = df.assign(**{label: df["sentiment_label"] == label for label in ("Bullish", "Bearish", "Neutral")})

    grouped = df.groupby(["ticker", "date"]).agg(
        avg_sentiment=("sentiment_compound", "mean"),
        news_count=("headline", "count"),
        bullish_count=("Bullish", "sum"),
        bearish_count=("Bearish", "sum"),
        neutral_count=("Neutral", "sum"),
    ).reset_index()
    grouped["avg_sentiment"] = grouped["avg_sentiment"].round(3)
    grouped["_transformed_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()

    write_delta_table(grouped, TABLE_PATHS["gold_sentiment_agg"], mode="overwrite", partition_by=["ticker"])
    logger.info("Wrote %d gold_sentiment_agg rows.", len(grouped))
    return grouped


def transform_gold_stock_features():
    logger.info("Transforming silver_prices → gold_stock_features...")
    df = read_delta_table(TABLE_PATHS["silver_prices"])
    if df.empty:
        logger.warning("No data in silver_prices.")
        return df

    features_list = []
    for _, group in df.groupby("ticker"):
        features_list.append(compute_technical_indicators(group))
    del df  # over a million rows for the US: keep one copy at a time
    gold_df = pd.concat(features_list, ignore_index=True)
    del features_list

    # The stored names stay: ``nifty_return`` is the return of the country's own index.
    nifty = gold_df.loc[gold_df["ticker"] == settings.MARKET_PROFILE.index_ticker, ["date", "daily_return"]].rename(
        columns={"daily_return": "nifty_return"}
    )
    if not nifty.empty:
        gold_df = gold_df.merge(nifty, on="date", how="left")
        gold_df["excess_return"] = gold_df["daily_return"] - gold_df["nifty_return"]
    else:
        gold_df["nifty_return"] = np.nan
        gold_df["excess_return"] = np.nan

    sent = read_delta_table(TABLE_PATHS["gold_sentiment_agg"])
    if sent.empty:
        gold_df["avg_sentiment"] = np.nan
        gold_df["news_count"] = np.nan
        gold_df["news_present"] = 0
    else:
        gold_df = gold_df.merge(
            sent[["ticker", "date", "avg_sentiment", "news_count"]],
            on=["ticker", "date"],
            how="left",
        )
        gold_df["news_present"] = gold_df["news_count"].notna().astype(int)

    gold_df["_transformed_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    write_delta_table(gold_df, TABLE_PATHS["gold_stock_features"], mode="overwrite", partition_by=["ticker"])
    logger.info("Wrote %d gold_stock_features rows.", len(gold_df))
    return gold_df


def transform_gold_portfolio_summary():
    logger.info("Generating gold_portfolio_summary (one row per ticker)...")
    df_prices = read_delta_table(TABLE_PATHS["gold_stock_features"], columns=SUMMARY_COLS)
    if df_prices.empty:
        logger.warning("No price data for portfolio summary.")
        return pd.DataFrame()

    # The whole latest row per ticker. groupby().last() would take each column's last *non-null*
    # value and mix in older days (e.g. yesterday's sentiment when there is no news today).
    latest = (
        df_prices.sort_values(["ticker", "date"])
        .drop_duplicates(subset=["ticker"], keep="last")
        .reset_index(drop=True)
    )
    summary_date = datetime.datetime.now(settings.MARKET_PROFILE.tz).strftime("%Y-%m-%d")
    latest["summary_date"] = summary_date
    if "daily_return" in latest.columns:
        latest["return_rank"] = latest["daily_return"].rank(ascending=False, method="min")
    keep = [c for c in SUMMARY_COLS if c in latest.columns]
    snapshot = latest[keep].copy()
    snapshot["_transformed_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()

    write_delta_table(snapshot, TABLE_PATHS["gold_portfolio_summary"], mode="overwrite")
    logger.info("Portfolio snapshot: %d tickers.", len(snapshot))
    return snapshot


def run_gold_pipeline(run_id: Optional[str] = None):
    logger.info("=== Starting Gold Pipeline ===")
    with run_state.recording("transform_gold", run_id or new_run_id()):
        transform_gold_sentiment_agg()
        transform_gold_stock_features()
        transform_gold_portfolio_summary()
    logger.info("=== Gold Pipeline Finished ===")


if __name__ == "__main__":
    require_market()
    run_gold_pipeline()
