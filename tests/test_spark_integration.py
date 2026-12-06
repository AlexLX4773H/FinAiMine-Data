import numpy as np
import pandas as pd
import pytest
from deltalake import DeltaTable

from config.spark_config import read_delta_table, upsert_delta_table, write_delta_table

pytestmark = pytest.mark.spark


def test_spark_write_then_deltalake_read(spark_engine, shared_tmp_dir):
    df = pd.DataFrame({"ticker": ["^NSEI", "M&M.NS", "BAJAJ-AUTO.NS"],
                       "date": ["2026-11-30"] * 3,
                       "close": [1.0, np.nan, 3.0],
                       "note": [None, None, None]})
    path = str(shared_tmp_dir / "rt")
    write_delta_table(df, path, partition_by=["ticker"])
    dt = DeltaTable(path)
    back = dt.to_pandas()
    assert sorted(back["ticker"]) == sorted(df["ticker"])
    assert back["note"].isna().all()
    assert back.loc[back["ticker"] == "M&M.NS", "close"].isna().all()
    assert dt.protocol().min_reader_version == 1


def test_spark_upsert_updates_inserts_and_dedupes(spark_engine, shared_tmp_dir):
    path = str(shared_tmp_dir / "up")
    upsert_delta_table(pd.DataFrame({"k": ["a", "b"], "v": [1.0, 2.0]}), path, key_cols=["k"])
    upsert_delta_table(pd.DataFrame({"k": ["b", "b", "c"], "v": [20.0, 21.0, 3.0]}), path, key_cols=["k"])
    out = read_delta_table(path).sort_values("k")
    assert out["v"].tolist() == [1.0, 21.0, 3.0]
    last_commit = next(iter(DeltaTable(path).history(1)))  # deltalake 1.7 returns a generator
    assert last_commit["operation"] == "MERGE"


def test_spark_upsert_casts_all_null_column_to_table_type(spark_engine, shared_tmp_dir):
    path = str(shared_tmp_dir / "cast")
    upsert_delta_table(pd.DataFrame({"k": ["a"], "pe": [12.5]}), path, key_cols=["k"])
    upsert_delta_table(pd.DataFrame({"k": ["b"], "pe": [None]}), path, key_cols=["k"])
    out = read_delta_table(path).sort_values("k")
    assert out["pe"].iloc[0] == 12.5
    assert pd.isna(out["pe"].iloc[1])


def test_sql_kernel_reads_a_registered_table(spark_engine, shared_tmp_dir, monkeypatch):
    """The SQL editor's kernel code: bronze.t is registered from TABLE_PATHS and queried by name."""
    from deltalake import write_deltalake

    import config.settings as cfg
    from workspace import catalog, notebook_helpers, sql_kernel

    path = shared_tmp_dir / "t"
    write_deltalake(str(path), pd.DataFrame({"x": [1, 2, 3]}))
    monkeypatch.setattr(cfg, "TABLE_PATHS", {"bronze_t": str(path)})
    monkeypatch.setattr(catalog, "_REGISTERED", {})
    monkeypatch.setattr(notebook_helpers, "_SESSION", None)
    out = sql_kernel.run_payload("SHOW TABLES IN bronze; SELECT count(*) AS n FROM bronze.t", 10, "g")
    assert out["rows"] == [["3"]] and out["columns"] == ["n"] and out["truncated"] is False


def test_spark_upsert_keeps_columns_missing_from_batch(spark_engine, shared_tmp_dir):
    path = str(shared_tmp_dir / "missing")
    upsert_delta_table(pd.DataFrame({"k": ["a"], "v": [1.0], "delivery_pct": [55.0]}), path, key_cols=["k"])
    upsert_delta_table(pd.DataFrame({"k": ["a", "b"], "v": [2.0, 3.0]}), path, key_cols=["k"])
    out = read_delta_table(path).sort_values("k")
    assert out["v"].tolist() == [2.0, 3.0]
    assert out["delivery_pct"].iloc[0] == 55.0
    assert pd.isna(out["delivery_pct"].iloc[1])
