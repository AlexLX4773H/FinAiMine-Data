"""Tests for split detection/repair (etl/splits.py) and silver end-to-end integration."""

import logging

import numpy as np
import pandas as pd
import pytest

from config import spark_config
from config.spark_config import read_delta_table, write_delta_table
from etl import create_silver_tables, ingest_prices, transform_gold, transform_silver
from etl.splits import repair_splits


def _frame(ticker: str, rows: list[tuple[str, float, float | None, float | None]]) -> pd.DataFrame:
    """Build synthetic OHLCV frame from (date, close, adj_close_or_none, stock_split_or_none)."""
    records = []
    for day, close, adj, split in rows:
        records.append({
            "ticker": ticker,
            "date": day,
            "open": close * 0.99,
            "high": close * 1.01,
            "low": close * 0.98,
            "close": close,
            "adj_close": close if adj is None else adj,
            "volume": 1000.0,
            "dividends": 0.0,
            "stock_splits": 0.0 if split is None else split,
            "source": "yfinance",
        })
    return pd.DataFrame(records)


def test_ingest_prices_requests_actions(monkeypatch):
    seen = {}

    def fake_download(**kwargs):
        seen.update(kwargs)
        return pd.DataFrame({
            "Date": pd.to_datetime(["2026-02-27"]),
            "Open": [25.0],
            "High": [26.0],
            "Low": [24.5],
            "Close": [25.75],
            "Adj Close": [25.75],
            "Volume": [5000.0],
            "Dividends": [0.0],
            "Stock Splits": [10.0],
        })

    monkeypatch.setattr(ingest_prices.yf, "download", fake_download)
    df = ingest_prices.fetch_yfinance_prices(["SYN1.NS"])
    assert seen["actions"] is True
    assert df.iloc[0]["stock_splits"] == 10.0
    assert df.iloc[0]["dividends"] == 0.0


def test_split_on_listed_date(caplog):
    df = _frame("SYN1.NS", [
        ("2026-02-25", 248.00, None, 0.0),
        ("2026-02-26", 249.55, None, 0.0),
        ("2026-02-27", 25.75, None, 10.0),
        ("2026-03-02", 26.00, None, 0.0),
    ])
    with caplog.at_level(logging.INFO, logger="etl.splits"):
        out = repair_splits(df)

    assert out.loc[0, "close"] == pytest.approx(24.80)
    assert out.loc[1, "close"] == pytest.approx(24.955)
    assert out.loc[1, "open"] == pytest.approx(249.55 * 0.99 / 10.0)
    assert out.loc[1, "high"] == pytest.approx(249.55 * 1.01 / 10.0)
    assert out.loc[1, "low"] == pytest.approx(249.55 * 0.98 / 10.0)
    assert out.loc[1, "adj_close"] == pytest.approx(24.955)
    assert out.loc[1, "volume"] == pytest.approx(10000.0)
    assert out.loc[1, "split_factor"] == pytest.approx(10.0)
    assert out.loc[2, "close"] == pytest.approx(25.75)
    assert out.loc[2, "volume"] == pytest.approx(1000.0)
    assert out.loc[2, "split_factor"] == pytest.approx(1.0)
    assert out.loc[3, "split_factor"] == pytest.approx(1.0)

    info_lines = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert len(info_lines) == 1
    assert "SYN1.NS" in info_lines[0] and "2026-02-27" in info_lines[0] and "10" in info_lines[0]

    # Idempotent: repairing again leaves every value and split_factor unchanged.
    again = repair_splits(out)
    pd.testing.assert_frame_equal(again, out)


def test_split_break_before_listed_date_and_hard_market_drop():
    df_a = _frame("SYNA.NS", [
        ("2026-01-30", 157.42, None, 0.0),
        ("2026-02-02", 14.06, None, 0.0),
        ("2026-02-03", 14.50, None, 0.0),
        ("2026-02-06", 14.80, None, 10.0),
    ])
    out_a = repair_splits(df_a)
    assert out_a.loc[0, "close"] == pytest.approx(15.742)
    assert out_a.loc[0, "split_factor"] == pytest.approx(10.0)
    assert out_a.loc[1, "close"] == pytest.approx(14.06)
    assert out_a.loc[1, "split_factor"] == pytest.approx(1.0)

    # A 10:1 split and a real -31% day at once, as silver ETFs had on 2 Feb 2026: the split goes, the crash stays.
    df_b = _frame("SYNB.NS", [
        ("2026-01-30", 322.49, None, 0.0),
        ("2026-02-02", 22.25, None, 0.0),
        ("2026-02-06", 23.00, None, 10.0),
    ])
    out_b = repair_splits(df_b)
    assert out_b.loc[0, "close"] == pytest.approx(32.249)
    assert out_b.loc[0, "split_factor"] == pytest.approx(10.0)
    assert out_b.loc[1, "close"] == pytest.approx(22.25)
    assert out_b.loc[1, "split_factor"] == pytest.approx(1.0)


def test_split_five_months_earlier():
    df = _frame("SYN15.NS", [
        ("2025-12-31", 4279.00, None, 0.0),
        ("2026-01-01", 2864.93, None, 0.0),
        ("2026-03-15", 2900.00, None, 0.0),
        ("2026-06-04", 2950.00, None, 1.5),
    ])
    out = repair_splits(df)
    assert out.loc[0, "close"] == pytest.approx(4279.00 / 1.5)
    assert out.loc[0, "split_factor"] == pytest.approx(1.5)
    assert out.loc[1, "close"] == pytest.approx(2864.93)
    assert out.loc[1, "split_factor"] == pytest.approx(1.0)


def test_split_blips_rescale_only_wrong_scale_rows():
    df_100 = _frame("BLIP100.NS", [
        ("2019-12-16", 33.596, None, 0.0),
        ("2019-12-17", 0.3355, None, 0.0),
        ("2019-12-18", 0.3365, None, 0.0),
        ("2019-12-19", 33.65, None, 100.0),
        ("2019-12-20", 33.70, None, 0.0),
    ])
    out_100 = repair_splits(df_100)
    assert out_100["close"].tolist() == pytest.approx([33.596, 33.55, 33.65, 33.65, 33.70])
    assert out_100["volume"].tolist() == pytest.approx([1000.0, 10.0, 10.0, 1000.0, 1000.0])
    assert out_100["split_factor"].tolist() == pytest.approx([1.0, 0.01, 0.01, 1.0, 1.0])
    pd.testing.assert_frame_equal(repair_splits(out_100), out_100)

    df_10 = _frame("BLIP10.NS", [
        ("2025-05-01", 321.9, None, 0.0),
        ("2025-05-02", 36.61, None, 0.0),
        ("2025-05-05", 36.89, None, 0.0),
        ("2025-05-06", 351.39, None, 10.0),
    ])
    out_10 = repair_splits(df_10)
    assert out_10["close"].tolist() == pytest.approx([321.9, 366.1, 368.9, 351.39])
    assert out_10["volume"].tolist() == pytest.approx([1000.0, 100.0, 100.0, 1000.0])
    assert out_10["split_factor"].tolist() == pytest.approx([1.0, 0.1, 0.1, 1.0])
    pd.testing.assert_frame_equal(repair_splits(out_10), out_10)


def test_adjusted_history_crash_and_demerger_are_untouched(caplog):
    adjusted = _frame("ADJ.NS", [
        ("2026-02-26", 24.95, None, 0.0),
        ("2026-02-27", 25.75, None, 10.0),
    ])
    crash = _frame("CRASH.NS", [
        ("2026-02-26", 100.0, None, 0.0),
        ("2026-02-27", 72.0, None, 0.0),  # -28%
    ])
    demerger = _frame("DEMERG.NS", [
        ("2026-02-26", 100.0, None, 0.0),
        ("2026-02-27", 60.0, None, 0.0),  # -40%
    ])
    combined = pd.concat([adjusted, crash, demerger], ignore_index=True)
    with caplog.at_level(logging.WARNING, logger="etl.splits"):
        out = repair_splits(combined)
    assert (out["split_factor"] == 1.0).all()
    assert out.set_index(["ticker", "date"])["close"].to_dict() == combined.set_index(["ticker", "date"])["close"].to_dict()
    assert caplog.records == []


def test_close_and_adj_close_are_judged_separately():
    # Only close broken; adj_close already adjusted.
    only_close = _frame("C_ONLY.NS", [
        ("2026-02-26", 250.0, 25.0, 0.0),
        ("2026-02-27", 25.5, 25.5, 10.0),
    ])
    out_c = repair_splits(only_close)
    assert out_c.loc[0, "close"] == pytest.approx(25.0)
    assert out_c.loc[0, "adj_close"] == pytest.approx(25.0)
    assert out_c.loc[0, "volume"] == pytest.approx(10000.0)
    assert out_c.loc[0, "split_factor"] == pytest.approx(10.0)

    # Only adj_close broken; close already adjusted.
    only_adj = _frame("A_ONLY.NS", [
        ("2026-02-26", 25.0, 250.0, 0.0),
        ("2026-02-27", 25.5, 25.5, 10.0),
    ])
    out_a = repair_splits(only_adj)
    assert out_a.loc[0, "close"] == pytest.approx(25.0)
    assert out_a.loc[0, "adj_close"] == pytest.approx(25.0)
    assert out_a.loc[0, "volume"] == pytest.approx(1000.0)
    assert out_a.loc[0, "split_factor"] == pytest.approx(1.0)


def test_reverse_split_step_and_blip():
    step = _frame("REV.NS", [
        ("2026-02-26", 10.0, None, 0.0),
        ("2026-02-27", 100.0, None, 0.1),
    ])
    out_step = repair_splits(step)
    assert out_step.loc[0, "close"] == pytest.approx(100.0)
    assert out_step.loc[0, "volume"] == pytest.approx(100.0)
    assert out_step.loc[0, "split_factor"] == pytest.approx(0.1)
    pd.testing.assert_frame_equal(repair_splits(out_step), out_step)

    blip = _frame("REVBLIP.NS", [
        ("2026-02-24", 10.0, None, 0.0),
        ("2026-02-25", 100.0, None, 0.0),
        ("2026-02-26", 10.0, None, 0.1),
    ])
    out_blip = repair_splits(blip)
    assert out_blip["close"].tolist() == pytest.approx([10.0, 10.0, 10.0])
    assert out_blip["volume"].tolist() == pytest.approx([1000.0, 10000.0, 1000.0])
    assert out_blip["split_factor"].tolist() == pytest.approx([1.0, 10.0, 1.0])


def test_warns_on_remaining_extreme_moves_only(caplog):
    df = pd.concat([
        _frame("EDGE_OK.NS", [
            ("2026-02-25", 100.0, None, 0.0),
            ("2026-02-26", 40.0, None, 0.0),   # exact -60%
            ("2026-02-27", 100.0, None, 0.0),  # exact +150%
        ]),
        _frame("BIG_DROP.NS", [
            ("2026-02-26", 100.0, None, 0.0),
            ("2026-02-27", 35.0, None, 0.0),   # -65%
        ]),
        _frame("BIG_JUMP.NS", [
            ("2026-02-26", 100.0, None, 0.0),
            ("2026-02-27", 260.0, None, 0.0),  # +160%
        ]),
    ], ignore_index=True)
    with caplog.at_level(logging.WARNING, logger="etl.splits"):
        repair_splits(df)
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
    assert all("possible unadjusted split" in w for w in warnings)
    assert any("BIG_DROP.NS" in w for w in warnings)
    assert any("BIG_JUMP.NS" in w for w in warnings)


@pytest.mark.parametrize("prior,factor", [(25.0, 1.0), (250.0, 10.0)])
def test_silver_after_indian_full_history_reload(tmp_path, monkeypatch, prior, factor):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    for name in transform_silver.TABLE_PATHS:
        monkeypatch.setitem(transform_silver.TABLE_PATHS, name, str(tmp_path / name))
    bronze = _frame("SYN1.NS", [
        ("2026-02-25", prior, None, 0.0),
        ("2026-02-26", prior, None, 0.0),
        ("2026-02-27", 25.5, None, 10.0),
    ])
    write_delta_table(bronze, transform_silver.TABLE_PATHS["bronze_prices"], mode="overwrite", partition_by=["ticker"])
    silver = transform_silver.transform_silver_prices().sort_values("date")
    assert silver.split_factor.tolist() == [factor, factor, 1.0]
    assert silver.daily_return.iloc[1:].tolist() == pytest.approx([0.0, 0.02])


def test_silver_and_gold_end_to_end_with_split_factor_schema_evolution(tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    for name in list(transform_silver.TABLE_PATHS):
        monkeypatch.setitem(transform_silver.TABLE_PATHS, name, str(tmp_path / name))

    # Seed an existing silver_prices WITHOUT split_factor to verify overwrite schema evolution.
    old_silver = _frame("SYN1.NS", [("2026-02-26", 249.55, None, 0.0)])
    write_delta_table(old_silver, transform_silver.TABLE_PATHS["silver_prices"], mode="overwrite", partition_by=["ticker"])

    bronze = _frame("SYN1.NS", [
        ("2026-02-25", 248.00, None, 0.0),
        ("2026-02-26", 249.55, None, 0.0),
        ("2026-02-27", 25.75, None, 10.0),
        ("2026-03-02", 26.00, None, 0.0),
    ])
    write_delta_table(bronze, transform_silver.TABLE_PATHS["bronze_prices"], mode="overwrite", partition_by=["ticker"])

    transform_silver.transform_silver_prices()
    silver = read_delta_table(transform_silver.TABLE_PATHS["silver_prices"]).sort_values("date").reset_index(drop=True)
    assert "split_factor" in silver.columns
    assert silver["split_factor"].tolist() == pytest.approx([10.0, 10.0, 1.0, 1.0])
    assert silver.loc[2, "daily_return"] == pytest.approx(25.75 / 24.955 - 1.0)
    assert np.isfinite(silver.loc[2, "daily_return"])

    transform_gold.transform_gold_stock_features()
    gold = read_delta_table(transform_gold.TABLE_PATHS["gold_stock_features"])
    assert "split_factor" in gold.columns
    assert len(gold) == 4

    silver_ddl = next(s for s in create_silver_tables.SILVER_DDLS if s.key == "silver_prices")
    assert ("split_factor", "DOUBLE") in silver_ddl.columns


def test_tighter_tolerance_and_exact_split_date_preference():
    # [100, 60, 61, 62] with a 2:1 listed on day 4 stays untouched (a -40% move is too far from a halving).
    df_untouched = _frame("NOFIX.NS", [
        ("2026-03-01", 100.0, None, 0.0),
        ("2026-03-02", 60.0, None, 0.0),
        ("2026-03-03", 61.0, None, 0.0),
        ("2026-03-04", 62.0, None, 2.0),
    ])
    out_untouched = repair_splits(df_untouched)
    assert out_untouched["close"].tolist() == pytest.approx([100.0, 60.0, 61.0, 62.0])
    assert out_untouched["split_factor"].tolist() == pytest.approx([1.0, 1.0, 1.0, 1.0])

    # [200, 120, 60, 61] with a 2:1 on day 3 gives [100, 60, 60, 61] and is idempotent.
    df_exact = _frame("EXACT.NS", [
        ("2026-03-01", 200.0, None, 0.0),
        ("2026-03-02", 120.0, None, 0.0),
        ("2026-03-03", 60.0, None, 2.0),
        ("2026-03-04", 61.0, None, 0.0),
    ])
    out_exact = repair_splits(df_exact)
    assert out_exact["close"].tolist() == pytest.approx([100.0, 60.0, 60.0, 61.0])
    assert out_exact["split_factor"].tolist() == pytest.approx([2.0, 2.0, 1.0, 1.0])
    again = repair_splits(out_exact)
    pd.testing.assert_frame_equal(again, out_exact)

    # Exact listed split date wins over an off-date candidate even when the off-date has smaller error.
    df_tie = _frame("TIE.NS", [
        ("2026-03-01", 200.0, None, 0.0),
        ("2026-03-02", 100.0, None, 0.0),  # err = 0.0 (off date)
        ("2026-03-03", 52.0, None, 2.0),   # err = |log(0.52) + log(2)| = 0.039, within 0.139 (exact listed date)
    ])
    out_tie = repair_splits(df_tie)
    assert out_tie["close"].tolist() == pytest.approx([100.0, 50.0, 52.0])
    assert out_tie["split_factor"].tolist() == pytest.approx([2.0, 2.0, 1.0])
