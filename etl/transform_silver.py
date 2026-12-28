"""
Silver transforms: typed, keyed, no OHLCV zero-fill. VADER analyzer once per run.
"""

import datetime
import logging
from typing import Optional

import numpy as np
import pandas as pd

from config.settings import TABLE_PATHS, new_run_id, ticker_to_nse_symbol
from config.spark_config import read_delta_table, write_delta_table
from etl import run_state
from etl.splits import repair_splits

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

_vader = None


def _get_vader():
    global _vader
    if _vader is not None:
        return _vader
    # Imported here so a missing VADER falls back to the keyword scorer below.
    try:
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

        _vader = SentimentIntensityAnalyzer()
    except Exception:
        _vader = False
    return _vader


def score_sentiment(text: str) -> dict:
    analyzer = _get_vader()
    if analyzer:
        return analyzer.polarity_scores(text or "")
    t = (text or "").lower()
    pos = sum(1 for w in ["gain", "surge", "bull", "growth", "profit", "beat", "high", "upgrade", "record"] if w in t)
    neg = sum(1 for w in ["loss", "drop", "bear", "fall", "decline", "miss", "low", "downgrade", "crisis"] if w in t)
    total = pos + neg + 1e-6
    return {"compound": round((pos - neg) / total, 3), "pos": pos, "neg": neg, "neu": 1.0}


def transform_silver_prices():
    logger.info("Transforming bronze_prices → silver_prices...")
    df = read_delta_table(TABLE_PATHS["bronze_prices"])
    if df.empty:
        logger.warning("No data in bronze_prices.")
        return df

    df["ticker"] = df["ticker"].astype(str).str.upper().str.strip()
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    df = df.dropna(subset=["ticker", "date"])

    for col in ["open", "high", "low", "close", "adj_close", "volume", "dividends", "stock_splits"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    sort_cols = ["ticker", "date"]
    if "_ingested_at" in df.columns:
        sort_cols = sort_cols + ["_ingested_at"]
    df = df.sort_values(by=sort_cols)
    df = df.drop_duplicates(subset=["ticker", "date"], keep="last")

    if "close_source" not in df:
        df["close_source"] = None
    df["close_source"] = df["close_source"].fillna(df["source"]).where(df["close"].notna())

    bhav = read_delta_table(TABLE_PATHS["bronze_bhavcopy"])
    if not bhav.empty:
        bhav = bhav.copy()
        bhav["symbol"] = bhav["symbol"].astype(str).str.upper().str.strip()
        bhav["bhav_date"] = pd.to_datetime(bhav["bhav_date"], errors="coerce").dt.strftime("%Y-%m-%d")
        if "series" in bhav.columns:
            bhav = bhav[bhav["series"].fillna("EQ").isin(["EQ", "BE"])]
        if "close" in bhav and "series" in bhav:
            bhav["eq_close"] = pd.to_numeric(bhav["close"], errors="coerce").where(bhav["series"] == "EQ")
            bhav = bhav.sort_values("series", kind="stable")
        keep = [c for c in ["symbol", "bhav_date", "delivery_qty", "delivery_pct", "eq_close"] if c in bhav.columns]
        bhav = bhav[keep].drop_duplicates(subset=["symbol", "bhav_date"], keep="last")
        df["symbol"] = df["ticker"].map(ticker_to_nse_symbol)
        df = df.merge(
            bhav,
            left_on=["symbol", "date"],
            right_on=["symbol", "bhav_date"],
            how="left",
            suffixes=("", "_bhav"),
        )
        if "eq_close" in df:
            # An exchange close is unadjusted. Never substitute a BSE price or a previous day.
            close = df.pop("eq_close")
            recover = (df["ticker"].str.endswith(".NS") & df["close"].isna()
                       & close.gt(0) & close.between(df["low"].round(2), df["high"].round(2)))
            # Yahoo floats can be a fraction of a paisa below an exact NSE high (or above a low).
            df.loc[recover, "high"] = np.maximum(df.loc[recover, "high"], close[recover])
            df.loc[recover, "low"] = np.minimum(df.loc[recover, "low"], close[recover])
            df.loc[recover, "close"] = close[recover]
            df.loc[recover, "close_source"] = "nse_bhavcopy"
            logger.info("Recovered %d equity closes from NSE bhavcopy", recover.sum())
        df = df.drop(columns=["bhav_date"], errors="ignore")

    df = repair_splits(df)

    px = df["adj_close"].where(df["adj_close"].notna(), df["close"])
    grouped = px.groupby(df["ticker"])
    df["daily_return"] = grouped.pct_change(fill_method=None)
    df["price_change"] = grouped.diff()

    df["_transformed_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    logger.info("Writing %d rows to silver_prices.", len(df))
    write_delta_table(df, TABLE_PATHS["silver_prices"], mode="overwrite", partition_by=["ticker"])
    return df


def transform_silver_news():
    logger.info("Transforming bronze_news → silver_news...")
    df = read_delta_table(TABLE_PATHS["bronze_news"])
    if df.empty:
        logger.warning("No data in bronze_news.")
        return df

    df["ticker"] = df["ticker"].astype(str).str.upper().str.strip()
    df["headline"] = df["headline"].fillna("").astype(str)
    df["content"] = df["content"].fillna("").astype(str)
    df = df.drop_duplicates(subset=["ticker", "headline"], keep="last")

    compounds, pos_scores, neg_scores, labels = [], [], [], []
    for _, row in df.iterrows():
        scores = score_sentiment(f"{row['headline']} {row['content']}".strip())
        comp = scores.get("compound", 0.0)
        compounds.append(comp)
        pos_scores.append(scores.get("pos", 0.0))
        neg_scores.append(scores.get("neg", 0.0))
        if comp >= 0.05:
            labels.append("Bullish")
        elif comp <= -0.05:
            labels.append("Bearish")
        else:
            labels.append("Neutral")

    df["sentiment_compound"] = compounds
    df["sentiment_positive"] = pos_scores
    df["sentiment_negative"] = neg_scores
    df["sentiment_label"] = labels
    df["_transformed_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()

    logger.info("Writing %d scored news rows to silver_news.", len(df))
    write_delta_table(df, TABLE_PATHS["silver_news"], mode="overwrite", partition_by=["ticker"])
    return df


def transform_silver_fundamentals():
    logger.info("Transforming bronze_fundamentals → silver_fundamentals...")
    df = read_delta_table(TABLE_PATHS["bronze_fundamentals"])
    if df.empty:
        logger.warning("No data in bronze_fundamentals.")
        return df

    df["ticker"] = df["ticker"].astype(str).str.upper().str.strip()
    for col in ["revenue", "net_income", "eps", "pe_ratio", "market_cap", "debt_to_equity", "pb_ratio", "dividend_yield"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    rev, ni = df["revenue"], df["net_income"]
    df["profit_margin"] = np.where((rev > 0) & ni.notna(), ni / rev * 100, np.nan)
    df["_transformed_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    df = df.drop_duplicates(subset=["ticker", "period"], keep="last")

    logger.info("Writing %d rows to silver_fundamentals.", len(df))
    write_delta_table(df, TABLE_PATHS["silver_fundamentals"], mode="overwrite", partition_by=["ticker"])
    return df


def transform_silver_mutual_funds():
    logger.info("Transforming bronze_mutual_funds → silver_mutual_funds...")
    df = read_delta_table(TABLE_PATHS["bronze_mutual_funds"])
    if df.empty:
        logger.warning("No data in bronze_mutual_funds.")
        return df

    df["scheme_code"] = df["scheme_code"].astype(str)
    df["nav"] = pd.to_numeric(df["nav"], errors="coerce")
    df = df[df["nav"].notna() & (df["nav"] > 0)]
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    df = df.dropna(subset=["date"]).drop_duplicates(subset=["scheme_code", "date"]).sort_values(["scheme_code", "date"])
    df["nav_change"] = df.groupby("scheme_code")["nav"].pct_change() * 100
    df["_transformed_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()

    logger.info("Writing %d rows to silver_mutual_funds.", len(df))
    write_delta_table(df, TABLE_PATHS["silver_mutual_funds"], mode="overwrite")
    return df


def run_silver_pipeline(run_id: Optional[str] = None):
    logger.info("=== Starting Silver Pipeline ===")
    with run_state.recording("transform_silver", run_id or new_run_id()):
        transform_silver_prices()
        transform_silver_news()
        transform_silver_fundamentals()
        transform_silver_mutual_funds()
    logger.info("=== Silver Pipeline Finished ===")


if __name__ == "__main__":
    run_silver_pipeline()
