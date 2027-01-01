import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from config import spark_config
from config.spark_config import spark_schema_for


def test_spark_string_arrays_keep_unknown_and_empty_separate():
    class Spark:
        def createDataFrame(self, data, schema):
            assert schema["indexes"].dataType.simpleString() == "array<string>"
            return data.indexes.tolist()

    values = [None, [], ["first", "second"]]
    frame = pd.DataFrame({"indexes": pd.Series(values, dtype=pd.ArrowDtype(pa.list_(pa.string())))})
    assert spark_config.to_spark_df(Spark(), frame) == values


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
    monkeypatch.setattr(spark_config, "_spark_read", lambda path, columns=None: calls.append(("read",)) or pd.DataFrame())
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


def test_deltalake_upsert_keeps_one_row_per_key_when_the_batch_repeats_a_key(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    path = str(tmp_path / "t")
    spark_config.upsert_delta_table(pd.DataFrame({"k": ["a", "b"], "v": [1.0, 2.0]}), path, key_cols=["k"])
    spark_config.upsert_delta_table(pd.DataFrame({"k": ["b", "b", "c"], "v": [20.0, 21.0, 3.0]}), path,
                                    key_cols=["k"])
    out = spark_config.read_delta_table(path).sort_values("k")
    assert out["k"].tolist() == ["a", "b", "c"]
    assert out["v"].tolist() == [1.0, 21.0, 3.0]  # last write wins, as on the Spark engine


def test_deltalake_upsert_dedupes_the_first_write_too(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    path = str(tmp_path / "t")
    spark_config.upsert_delta_table(pd.DataFrame({"k": ["a", "a"], "v": [1.0, 2.0]}), path, key_cols=["k"])
    assert spark_config.read_delta_table(path)["v"].tolist() == [2.0]


def _columns(path):
    from deltalake import DeltaTable

    return [f.name for f in DeltaTable(path).schema().fields]


def test_deltalake_write_never_stores_the_pandas_index(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    df = pd.DataFrame({"k": ["a", "b", "c"], "v": [1.0, 2.0, 3.0]})
    filtered = df[df["v"] > 1.0]  # a filtered frame has a non-default index
    spark_config.write_delta_table(filtered, str(tmp_path / "w"))
    spark_config.upsert_delta_table(filtered, str(tmp_path / "u"), key_cols=["k"])
    spark_config.upsert_delta_table(df[df["v"] < 3.0], str(tmp_path / "u"), key_cols=["k"])
    # What pandas 2 leaves after such a filter: 0, 1 like the default index, but stored as a column (pandas 3 doesn't).
    numbered = df.head(2).set_axis(pd.Index([0, 1], dtype="int64"))
    spark_config.upsert_delta_table(numbered, str(tmp_path / "u"), key_cols=["k"])
    assert _columns(str(tmp_path / "w")) == ["k", "v"]
    assert _columns(str(tmp_path / "u")) == ["k", "v"]


def test_deltalake_write_drops_index_columns_read_back_from_an_older_table(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    old = pd.DataFrame({"k": ["a"], "v": [1.0], "__index_level_0__": [7]})
    spark_config.write_delta_table(old, str(tmp_path / "t"))
    assert _columns(str(tmp_path / "t")) == ["k", "v"]


def test_deltalake_overwrite_replaces_the_schema_like_spark(monkeypatch, tmp_path):
    """Silver/Gold are rebuilt by overwrite: a column whose type changed must not break the rebuild."""
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    monkeypatch.setattr(spark_config, "get_spark", lambda *a, **k: None)  # no Spark fallback on a PC
    path = str(tmp_path / "t")
    spark_config.write_delta_table(pd.DataFrame({"k": ["a"], "n": [1], "gone": ["x"]}), path)
    spark_config.write_delta_table(pd.DataFrame({"k": ["b", "c"], "n": [1.5, np.nan]}), path)
    out = spark_config.read_delta_table(path).sort_values("k")
    assert list(out.columns) == ["k", "n"]
    assert out["n"].iloc[0] == 1.5 and pd.isna(out["n"].iloc[1])


def test_deltalake_upsert_adds_new_columns_and_keeps_old_rows(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    path = str(tmp_path / "t")
    spark_config.upsert_delta_table(pd.DataFrame({"k": ["a", "b"], "v": [1.0, 2.0]}), path, key_cols=["k"])
    spark_config.upsert_delta_table(pd.DataFrame({"k": ["b", "c"], "v": [3.0, 4.0], "n": [7.0, 8.0]}), path,
                                    key_cols=["k"])
    out = spark_config.read_delta_table(path).set_index("k").sort_index()
    assert out["v"].tolist() == [1.0, 3.0, 4.0]
    assert pd.isna(out.loc["a", "n"]) and out.loc[["b", "c"], "n"].tolist() == [7.0, 8.0]
