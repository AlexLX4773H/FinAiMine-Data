import numpy as np
import pandas as pd
import pytest

from config import spark_config
from config.spark_config import spark_schema_for


def test_schema_maps_dtypes():
    df = pd.DataFrame({"f": [1.5, np.nan], "i": [1, 2], "b": [True, False],
                       "s": ["a", None], "n": [None, None]})
    fields = spark_schema_for(df).fields
    assert [type(f.dataType).__name__ for f in fields] == [
        "DoubleType", "LongType", "BooleanType", "StringType", "StringType"]
    assert all(f.nullable for f in fields)


def test_deltalake_engine_never_starts_spark(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    monkeypatch.setattr(spark_config, "get_spark", lambda *a, **k: pytest.fail("Spark must not start"))
    path = str(tmp_path / "t")
    spark_config.write_delta_table(pd.DataFrame({"ticker": ["A"], "v": [1.0]}), path)
    spark_config.upsert_delta_table(pd.DataFrame({"ticker": ["A"], "v": [2.0]}), path, key_cols=["ticker"])
    assert spark_config.read_delta_table(path)["v"].tolist() == [2.0]


def test_spark_engine_routes_to_spark_helpers(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "spark")
    monkeypatch.setattr(spark_config, "_spark_write",
                        lambda df, path, mode, partition_by: calls.append(("write", mode)))
    monkeypatch.setattr(spark_config, "_spark_upsert",
                        lambda df, path, key_cols, partition_by: calls.append(("upsert", tuple(key_cols))) or df)
    monkeypatch.setattr(spark_config, "_spark_read", lambda path: calls.append(("read",)) or pd.DataFrame())
    df, path = pd.DataFrame({"ticker": ["A"]}), str(tmp_path / "t")
    spark_config.write_delta_table(df, path)
    spark_config.upsert_delta_table(df, path, key_cols=["ticker"])
    spark_config.read_delta_table(path)
    assert calls == [("write", "overwrite"), ("upsert", ("ticker",)), ("read",)]


def test_spark_engine_errors_are_not_swallowed(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "spark")

    def boom(*args, **kwargs):
        raise RuntimeError("cluster down")

    monkeypatch.setattr(spark_config, "_spark_write", boom)
    with pytest.raises(RuntimeError, match="cluster down"):
        spark_config.write_delta_table(pd.DataFrame({"a": [1]}), str(tmp_path / "t"))


def test_resolve_driver_host_passes_explicit_values_through():
    assert spark_config.resolve_driver_host("10.0.0.5") == "10.0.0.5"


def test_schema_casts_only_mismatched_shared_columns():
    from pyspark.sql import types as T

    source = T.StructType([T.StructField("k", T.StringType()),
                           T.StructField("v", T.StringType()),
                           T.StructField("new", T.StringType())])
    target = T.StructType([T.StructField("k", T.StringType()),
                           T.StructField("v", T.DoubleType())])
    casts = spark_config.schema_casts(source, target)
    assert list(casts) == ["v"]
    assert isinstance(casts["v"], T.DoubleType)
