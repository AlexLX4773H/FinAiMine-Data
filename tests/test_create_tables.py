"""Tests for Spark SQL medallion DDL definitions, backup/restore helpers, and safety guards."""

import pytest

from config.settings import BACKUP_TABLE_PATHS, TABLE_PATHS
from etl.create_bronze_tables import BRONZE_DDLS
from etl.create_gold_tables import GOLD_DDLS
from etl.create_silver_tables import SILVER_DDLS
from etl.table_ddl import (
    _safe_delete_table_dir,
    backup_medallion_tables,
    build_create_sql,
    medallion_ddls,
    recreate_medallion_tables,
    restore_medallion_tables,
)


class _FakeTable:
    def __init__(self, columns):
        self.columns = list(columns)
        self.schema = None


class _FakeSpark:
    def __init__(self, table_cols=None):
        self.calls = []
        self.table_cols = table_cols or {}

    def sql(self, query):
        self.calls.append(query)

    def table(self, name):
        return _FakeTable(self.table_cols.get(name, []))


def test_medallion_ddls_cover_every_table_in_table_paths():
    covered = [s.key for layer in ("bronze", "silver", "gold") for s in medallion_ddls(layer)]
    assert len(covered) == len(set(covered)) == len(TABLE_PATHS)
    assert set(covered) == set(TABLE_PATHS)
    assert set(BACKUP_TABLE_PATHS) == {f"backup_{k}" for k in TABLE_PATHS}
    assert len(BRONZE_DDLS) == 10 and len(SILVER_DDLS) == 9 and len(GOLD_DDLS) == 7


def test_build_create_sql_includes_columns_partition_and_location(tmp_path):
    spec = BRONZE_DDLS[0]
    sql = build_create_sql("bronze.prices", spec, str(tmp_path / "prices"))
    assert sql.startswith("CREATE TABLE bronze.prices (\n  ticker STRING,")
    assert "USING DELTA" in sql
    assert "PARTITIONED BY (ticker)" in sql
    assert "LOCATION '" in sql


def test_safe_delete_table_dir_refuses_warehouse_root_or_escape(tmp_path):
    wh = tmp_path / "wh"
    wh.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    with pytest.raises(ValueError, match="Refusing to delete"):
        _safe_delete_table_dir(str(wh), wh)
    with pytest.raises(ValueError, match="Refusing to delete"):
        _safe_delete_table_dir(str(outside), wh)

    inside = wh / "bronze" / "prices"
    (inside / "_delta_log").mkdir(parents=True)
    (inside / "part-0.parquet").write_bytes(b"x")
    _safe_delete_table_dir(str(inside), wh)
    assert not inside.exists() and wh.is_dir()


def test_recreate_drops_clears_and_creates_in_order(tmp_path):
    wh = tmp_path / "wh"
    paths = {s.key: str(wh / "silver" / s.key.split("_", 1)[1]) for s in SILVER_DDLS}
    old_file = wh / "silver" / "prices" / "stale.parquet"
    old_file.parent.mkdir(parents=True)
    old_file.write_bytes(b"old")

    spark = _FakeSpark()
    created = recreate_medallion_tables("silver", SILVER_DDLS, spark=spark, table_paths=paths, warehouse_root=wh)
    assert created == ["silver.prices", "silver.news", "silver.fundamentals", "silver.mutual_funds",
                       "silver.company_logos", "silver.shareholding", "silver.financial_results",
                       "silver.company_profile", "silver.fund_nav_cache"]
    assert not old_file.exists()
    assert spark.calls[0] == "CREATE DATABASE IF NOT EXISTS silver"
    assert "DROP TABLE IF EXISTS silver.prices" in spark.calls
    assert any(c.startswith("CREATE TABLE silver.prices (") for c in spark.calls)


def test_backup_and_restore_align_columns_with_spark_sql(tmp_path):
    wh = tmp_path / "wh"
    bak = tmp_path / "bak"
    spec = BRONZE_DDLS[0]
    src_path = wh / "bronze" / "prices"
    bak_path = bak / "bronze" / "prices"
    (src_path / "_delta_log").mkdir(parents=True)
    (bak_path / "_delta_log").mkdir(parents=True)

    table_paths = {"bronze_prices": str(src_path)}
    backup_paths = {"backup_bronze_prices": str(bak_path)}
    src_cols = [col for col, _ in spec.columns]
    # Pretend backup lacks `symbol` (e.g. new column added in recreated DDL)
    bak_cols = [c for c in src_cols if c != "symbol"]
    spark = _FakeSpark({"bronze.prices": src_cols, "backup.bronze_prices": bak_cols})

    backed = backup_medallion_tables("bronze", (spec,), spark=spark, table_paths=table_paths, backup_paths=backup_paths)
    assert backed == ["backup.bronze_prices"]
    assert any("CREATE OR REPLACE TABLE backup.bronze_prices" in c and "PARTITIONED BY (ticker)" in c for c in spark.calls)

    spark.calls.clear()
    restored = restore_medallion_tables("bronze", (spec,), spark=spark, table_paths=table_paths, backup_paths=backup_paths)
    assert restored == ["bronze.prices"]
    insert_sql = next(c for c in spark.calls if c.startswith("INSERT OVERWRITE bronze.prices"))
    assert "CAST(ticker AS STRING) AS ticker" in insert_sql
    assert "CAST(NULL AS STRING) AS symbol" in insert_sql


def test_recreate_with_backup_before_and_restore_after(tmp_path):
    wh = tmp_path / "wh"
    bak = tmp_path / "bak"
    spec = GOLD_DDLS[2]  # gold_predictions (non-partitioned)
    dst_path = wh / "gold" / "predictions"
    bak_path = bak / "gold" / "predictions"
    (dst_path / "_delta_log").mkdir(parents=True)
    (bak_path / "_delta_log").mkdir(parents=True)

    cols = [c for c, _ in spec.columns]
    spark = _FakeSpark({"gold.predictions": cols, "backup.gold_predictions": cols})
    recreate_medallion_tables(
        "gold", (spec,),
        backup_before=True,
        restore_after=True,
        spark=spark,
        table_paths={"gold_predictions": str(dst_path)},
        backup_paths={"backup_gold_predictions": str(bak_path)},
        warehouse_root=wh,
    )
    bak_idx = next(i for i, c in enumerate(spark.calls) if "CREATE OR REPLACE TABLE backup.gold_predictions" in c)
    create_idx = next(i for i, c in enumerate(spark.calls) if c.startswith("CREATE TABLE gold.predictions ("))
    restore_idx = next(i for i, c in enumerate(spark.calls) if c.startswith("INSERT OVERWRITE gold.predictions"))
    assert bak_idx < create_idx < restore_idx
