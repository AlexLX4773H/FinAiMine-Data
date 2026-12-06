"""Schema, history and the CREATE statement for a Delta table (NEW_PLAN_04 Task 2)."""

import decimal

import pandas as pd
import pyarrow as pa
from deltalake import write_deltalake

from jobrunner import tables


def sql_str(path):
    """How a path appears inside a Spark SQL string literal (backslashes escaped)."""
    return str(path).replace("\\", "\\\\")


def make_table(path, description="it's demo"):
    t = pa.table({
        "ticker": pa.array(["A"]), "n": pa.array([1], pa.int64()), "i": pa.array([1], pa.int32()),
        "s": pa.array([1], pa.int16()), "b": pa.array([1], pa.int8()), "f": pa.array([1.0], pa.float32()),
        "x": pa.array([1.0]), "ok": pa.array([True]), "dt": pa.array([1], pa.date32()),
        "ts": pa.array([1], pa.timestamp("us", tz="UTC")), "tsn": pa.array([1], pa.timestamp("us")),
        "dec": pa.array([decimal.Decimal("1.23")], pa.decimal128(10, 2)), "bin": pa.array([b"x"]),
        "arr": pa.array([[1]], pa.list_(pa.int64())), "m": pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64())),
        "st": pa.array([{"a": 1, "b": "x"}], pa.struct([("a", pa.int64()), ("b", pa.string())])),
        "my col": pa.array(["v"]),
    })
    write_deltalake(str(path), t, partition_by=["ticker"],
                    configuration={"delta.appendOnly": "false"}, description=description)


def test_create_statement_is_exact(tmp_path):
    make_table(tmp_path / "prices")
    assert tables.create_statement("bronze_prices", str(tmp_path / "prices")) == (
        "CREATE TABLE IF NOT EXISTS bronze.prices (\n"
        "  ticker STRING,\n  n BIGINT,\n  i INT,\n  s SMALLINT,\n  b TINYINT,\n  f FLOAT,\n  x DOUBLE,\n"
        "  ok BOOLEAN,\n  dt DATE,\n  ts TIMESTAMP,\n  tsn TIMESTAMP_NTZ,\n  dec DECIMAL(10,2),\n  bin BINARY,\n"
        "  arr ARRAY<BIGINT>,\n  m MAP<STRING, BIGINT>,\n  st STRUCT<a: BIGINT, b: STRING>,\n  `my col` STRING\n"
        ")\nUSING DELTA\nPARTITIONED BY (ticker)\n"
        f"LOCATION '{sql_str(tmp_path / 'prices')}'\n"
        "COMMENT 'it\\'s demo'\n"
        "TBLPROPERTIES (\n  'delta.appendOnly' = 'false'\n);"
    )


def test_create_statement_leaves_out_empty_clauses(tmp_path):
    p = tmp_path / "plain"
    write_deltalake(str(p), pd.DataFrame({"a": [1]}))
    assert tables.create_statement("gold_plain", str(p)) == (
        "CREATE TABLE IF NOT EXISTS gold.plain (\n  a BIGINT\n)\nUSING DELTA\n"
        f"LOCATION '{sql_str(p)}';"
    )


def test_not_null_columns_are_marked(tmp_path):
    p = tmp_path / "nn"
    schema = pa.schema([pa.field("k", pa.string(), nullable=False), pa.field("v", pa.float64())])
    write_deltalake(str(p), pa.table({"k": ["a"], "v": [1.0]}, schema=schema))
    assert "  k STRING NOT NULL,\n  v DOUBLE\n" in tables.create_statement("gold_nn", str(p))


def test_spark_type_edge_cases():
    assert tables.spark_type({"type": "array", "elementType": "integer", "containsNull": True}) == "ARRAY<INT>"
    assert tables.spark_type("decimal(38,18)") == "DECIMAL(38,18)"
    assert tables.spark_type("something_new") == "SOMETHING_NEW"


def test_schema_marks_partition_columns(tmp_path):
    make_table(tmp_path / "p")
    cols = {c.name: c for c in tables.table_schema(str(tmp_path / "p"))}
    assert (cols["ticker"].partition, cols["n"].partition) == (True, False)
    assert (cols["n"].type, cols["n"].nullable) == ("BIGINT", True)
    assert cols["st"].type == "STRUCT<a: BIGINT, b: STRING>"


def test_history_lists_versions_newest_first(tmp_path):
    p = str(tmp_path / "h")
    write_deltalake(p, pd.DataFrame({"a": [1]}))
    write_deltalake(p, pd.DataFrame({"a": [2]}), mode="append")
    entries = tables.table_history(p)
    assert [e.version for e in entries] == [1, 0]
    assert entries[0].operation == "WRITE" and "mode=Append" in entries[0].parameters
    assert entries[0].timestamp_utc.endswith("+00:00")


def test_ddl_endpoint_404_for_unknown_and_not_created(logged_in, monkeypatch, tmp_path):
    import config.settings as cfg

    monkeypatch.setitem(cfg.TABLE_PATHS, "gold_missing", str(tmp_path / "nope"))
    assert logged_in.get("/tables/nope_x/ddl").status_code == 404
    r = logged_in.get("/tables/gold_missing/ddl")
    assert r.status_code == 404 and "can't be read yet" in r.text


def test_ddl_endpoint_escapes_html(logged_in, monkeypatch, tmp_path):
    import config.settings as cfg

    make_table(tmp_path / "t", description="<b>x</b>")
    monkeypatch.setitem(cfg.TABLE_PATHS, "gold_t", str(tmp_path / "t"))
    r = logged_in.get("/tables/gold_t/ddl")
    assert r.status_code == 200 and "&lt;b&gt;x&lt;/b&gt;" in r.text and "<b>x</b>" not in r.text
    assert 'data-copy="#ddl-gold_t"' in r.text


def test_schema_and_history_endpoints(logged_in, monkeypatch, tmp_path):
    import config.settings as cfg

    make_table(tmp_path / "t")
    monkeypatch.setitem(cfg.TABLE_PATHS, "gold_t", str(tmp_path / "t"))
    assert "TIMESTAMP_NTZ" in logged_in.get("/tables/gold_t/schema").text
    assert "WRITE" in logged_in.get("/tables/gold_t/history").text
