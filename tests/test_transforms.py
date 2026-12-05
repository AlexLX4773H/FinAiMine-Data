"""Gold portfolio summary and QA checks, against a temporary warehouse (no network)."""

import numpy as np
import pandas as pd
import pytest

from config import spark_config
from config.spark_config import read_delta_table, write_delta_table
from etl import qa, transform_gold


@pytest.fixture
def warehouse(tmp_path, monkeypatch):
    """Point every table at tmp_path (TABLE_PATHS is one shared dict), on the deltalake engine.

    tmp_path is local to this process, so the Spark cluster (DELTA_ENGINE=spark in the image) can't use it.
    """
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    for name in list(transform_gold.TABLE_PATHS):
        monkeypatch.setitem(transform_gold.TABLE_PATHS, name, str(tmp_path / name))
    return transform_gold.TABLE_PATHS


def features(rows):
    cols = ["ticker", "date", "close", "adj_close", "high", "low", "daily_return",
            "avg_sentiment", "news_count", "delivery_pct"]
    return pd.DataFrame(rows, columns=cols)


def test_portfolio_summary_uses_each_tickers_latest_row_only(warehouse):
    write_delta_table(features([
        ("AAA.NS", "2026-12-03", 100.0, 100.0, 101.0, 99.0, 0.01, 0.5, 3.0, 40.0),
        ("AAA.NS", "2026-12-04", 102.0, 102.0, 103.0, 101.0, 0.02, np.nan, np.nan, np.nan),
        ("BBB.NS", "2026-12-04", 50.0, 50.0, 51.0, 49.0, -0.01, 0.1, 1.0, 55.0),
    ]), warehouse["gold_stock_features"])

    transform_gold.transform_gold_portfolio_summary()

    summary = read_delta_table(warehouse["gold_portfolio_summary"]).set_index("ticker")
    aaa = summary.loc["AAA.NS"]
    assert aaa["date"] == "2026-12-04" and aaa["close"] == 102.0
    # No news and no bhavcopy on the latest day: missing, not carried over from the day before.
    assert pd.isna(aaa["avg_sentiment"])
    assert pd.isna(aaa["delivery_pct"])
    assert summary.loc["BBB.NS", "avg_sentiment"] == 0.1


def predictions(rows):
    return pd.DataFrame(rows, columns=["ticker", "as_of_date", "model_version", "predicted_return"])


def _prediction_issues(issues):
    return [i for i in issues if i.startswith("gold_predictions")]


def test_qa_ignores_older_predictions_kept_as_history(warehouse):
    write_delta_table(features([
        ("AAA.NS", "2026-12-03", 100.0, 100.0, 101.0, 99.0, 0.01, np.nan, np.nan, np.nan),
        ("AAA.NS", "2026-12-04", 102.0, 102.0, 103.0, 101.0, 0.02, np.nan, np.nan, np.nan),
    ]), warehouse["gold_stock_features"])
    write_delta_table(predictions([
        ("AAA.NS", "2026-12-03", "v2", 0.001),   # yesterday's prediction, kept on purpose
        ("AAA.NS", "2026-12-04", "v2", 0.002),
    ]), warehouse["gold_predictions"])

    assert _prediction_issues(qa.run_qa()) == []


def test_qa_flags_a_ticker_whose_latest_prediction_is_stale(warehouse):
    write_delta_table(features([
        ("AAA.NS", "2026-12-04", 102.0, 102.0, 103.0, 101.0, 0.02, np.nan, np.nan, np.nan),
        ("BBB.NS", "2026-12-04", 50.0, 50.0, 51.0, 49.0, -0.01, np.nan, np.nan, np.nan),
    ]), warehouse["gold_stock_features"])
    write_delta_table(predictions([
        ("AAA.NS", "2026-12-04", "v2", 0.002),
        ("BBB.NS", "2026-12-02", "v2", 0.001),
        ("BBB.NS", "2026-12-01", "v2", 0.001),
    ]), warehouse["gold_predictions"])

    issues = _prediction_issues(qa.run_qa())
    assert len(issues) == 1 and issues[0].startswith("gold_predictions: 1 ")
