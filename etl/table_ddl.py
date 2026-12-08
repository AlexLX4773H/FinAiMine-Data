"""
Shared Spark SQL DDL, mirror backup, and column-aligned restore helpers for the medallion tables.
"""

import logging
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from config.settings import (
    BACKUP_TABLE_PATHS,
    BACKUP_WAREHOUSE_PATH,
    DELTA_WAREHOUSE_PATH,
    TABLE_PATHS,
)
from config.spark_config import get_spark
from workspace import catalog

logger = logging.getLogger(__name__)

_PLAIN_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class TableDDL:
    """Declarative Spark SQL structure for one Delta table in TABLE_PATHS."""

    key: str
    columns: Tuple[Tuple[str, str], ...]
    partition_by: Tuple[str, ...] = ()


def quote_ident(name: str) -> str:
    return name if _PLAIN_IDENT.match(name) else "`" + name.replace("`", "``") + "`"


def sql_string(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def build_create_sql(table_name: str, spec: TableDDL, location: str) -> str:
    """Build a Spark SQL CREATE TABLE ... USING DELTA statement for spec at location."""
    cols = ",\n".join(f"  {quote_ident(col)} {dtype}" for col, dtype in spec.columns)
    parts = [f"CREATE TABLE {table_name} (\n{cols}\n)", "USING DELTA"]
    if spec.partition_by:
        part_cols = ", ".join(quote_ident(c) for c in spec.partition_by)
        parts.append(f"PARTITIONED BY ({part_cols})")
    parts.append(f"LOCATION {sql_string(location)}")
    return "\n".join(parts)


def _safe_delete_table_dir(table_path: str, allowed_root: Path) -> None:
    """Delete table_path only if it resolves strictly inside allowed_root."""
    root_real = Path(allowed_root).resolve()
    target_real = Path(table_path).resolve()
    if target_real == root_real or not target_real.is_relative_to(root_real):
        raise ValueError(f"Refusing to delete path outside {root_real}: {target_real}")
    if target_real.exists():
        shutil.rmtree(target_real)


def medallion_ddls(layer: str) -> Tuple[TableDDL, ...]:
    """Return the TableDDL specs for 'bronze', 'silver', or 'gold'."""
    if layer == "bronze":
        from etl.create_bronze_tables import BRONZE_DDLS

        return BRONZE_DDLS
    if layer == "silver":
        from etl.create_silver_tables import SILVER_DDLS

        return SILVER_DDLS
    if layer == "gold":
        from etl.create_gold_tables import GOLD_DDLS

        return GOLD_DDLS
    raise ValueError(f"Unknown medallion layer: {layer!r}")


def _layers_for(layer: str) -> Tuple[str, ...]:
    if layer == "all":
        return catalog.LAYERS
    if layer in catalog.LAYERS:
        return (layer,)
    raise ValueError(f"layer must be one of bronze, silver, gold, all (got {layer!r})")


def _has_delta_log(path: str) -> bool:
    return (Path(path) / "_delta_log").is_dir()


def backup_medallion_tables(
    layer: str,
    specs: Optional[Sequence[TableDDL]] = None,
    *,
    spark=None,
    table_paths: Optional[Mapping[str, str]] = None,
    backup_paths: Optional[Mapping[str, str]] = None,
) -> List[str]:
    """Mirror existing medallion tables into backup.<layer>_<table> using Spark SQL."""
    spark = spark or get_spark(required=True)
    src_map = table_paths if table_paths is not None else TABLE_PATHS
    bak_map = backup_paths if backup_paths is not None else BACKUP_TABLE_PATHS

    backed_up: List[str] = []
    for target_layer in _layers_for(layer):
        layer_specs = specs if specs is not None else medallion_ddls(target_layer)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {target_layer}")
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog.BACKUP_LAYER}")
        for spec in layer_specs:
            src_path = src_map[spec.key]
            bak_key = f"{catalog.BACKUP_LAYER}_{spec.key}"
            bak_path = bak_map[bak_key]
            if not _has_delta_log(src_path):
                logger.info("Skipping backup for %s (source table does not exist yet).", spec.key)
                continue

            src_sql = catalog.sql_name(spec.key)
            bak_sql = catalog.sql_name(bak_key)
            Path(bak_path).parent.mkdir(parents=True, exist_ok=True)
            if Path(bak_path).exists() and not _has_delta_log(bak_path):
                _safe_delete_table_dir(bak_path, BACKUP_WAREHOUSE_PATH)

            spark.sql(f"DROP TABLE IF EXISTS {src_sql}")
            spark.sql(f"CREATE TABLE IF NOT EXISTS {src_sql} USING DELTA LOCATION {sql_string(src_path)}")

            src_cols = set(spark.table(src_sql).columns)
            part_cols = [c for c in spec.partition_by if c in src_cols]
            part_clause = (
                f"PARTITIONED BY ({', '.join(quote_ident(c) for c in part_cols)})\n"
                if part_cols
                else ""
            )
            sql = (
                f"CREATE OR REPLACE TABLE {bak_sql}\n"
                f"USING DELTA\n"
                f"{part_clause}"
                f"LOCATION {sql_string(bak_path)}\n"
                f"AS SELECT * FROM {src_sql}"
            )
            logger.info("Spark SQL backup:\n%s", sql)
            spark.sql(sql)
            backed_up.append(bak_sql)
    return backed_up


def restore_medallion_tables(
    layer: str,
    specs: Optional[Sequence[TableDDL]] = None,
    *,
    spark=None,
    table_paths: Optional[Mapping[str, str]] = None,
    backup_paths: Optional[Mapping[str, str]] = None,
) -> List[str]:
    """Restore mirror backup data back into medallion tables, aligning columns by name."""
    spark = spark or get_spark(required=True)
    dst_map = table_paths if table_paths is not None else TABLE_PATHS
    bak_map = backup_paths if backup_paths is not None else BACKUP_TABLE_PATHS

    restored: List[str] = []
    for target_layer in _layers_for(layer):
        layer_specs = specs if specs is not None else medallion_ddls(target_layer)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {target_layer}")
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog.BACKUP_LAYER}")
        for spec in layer_specs:
            dst_path = dst_map[spec.key]
            bak_key = f"{catalog.BACKUP_LAYER}_{spec.key}"
            bak_path = bak_map[bak_key]
            if not _has_delta_log(bak_path):
                logger.info("Skipping restore for %s (no backup table exists).", spec.key)
                continue

            dst_sql = catalog.sql_name(spec.key)
            bak_sql = catalog.sql_name(bak_key)

            spark.sql(f"DROP TABLE IF EXISTS {bak_sql}")
            spark.sql(f"CREATE TABLE IF NOT EXISTS {bak_sql} USING DELTA LOCATION {sql_string(bak_path)}")

            if not _has_delta_log(dst_path):
                Path(dst_path).parent.mkdir(parents=True, exist_ok=True)
                spark.sql(f"DROP TABLE IF EXISTS {dst_sql}")
                create_sql = build_create_sql(dst_sql, spec, dst_path)
                logger.info("Creating missing destination table before restore:\n%s", create_sql)
                spark.sql(create_sql)
            else:
                spark.sql(f"DROP TABLE IF EXISTS {dst_sql}")
                spark.sql(f"CREATE TABLE IF NOT EXISTS {dst_sql} USING DELTA LOCATION {sql_string(dst_path)}")

            bak_cols = set(spark.table(bak_sql).columns)
            dst_table = spark.table(dst_sql)
            fields = getattr(getattr(dst_table, "schema", None), "fields", None)
            if fields:
                dst_cols = [(f.name, f.dataType.simpleString().upper()) for f in fields]
            else:
                dst_cols = list(spec.columns)

            select_exprs = []
            for col_name, col_type in dst_cols:
                ident = quote_ident(col_name)
                if col_name in bak_cols:
                    select_exprs.append(f"CAST({ident} AS {col_type}) AS {ident}")
                else:
                    select_exprs.append(f"CAST(NULL AS {col_type}) AS {ident}")

            sql = f"INSERT OVERWRITE {dst_sql}\nSELECT {', '.join(select_exprs)}\nFROM {bak_sql}"
            logger.info("Spark SQL restore:\n%s", sql)
            spark.sql(sql)
            restored.append(dst_sql)
    return restored


def recreate_medallion_tables(
    layer: str,
    specs: Sequence[TableDDL],
    *,
    backup_before: bool = False,
    restore_after: bool = False,
    spark=None,
    table_paths: Optional[Mapping[str, str]] = None,
    backup_paths: Optional[Mapping[str, str]] = None,
    warehouse_root: Optional[Path] = None,
) -> List[str]:
    """Drop old tables + directories and recreate fresh Delta tables with Spark SQL DDL."""
    if layer not in catalog.LAYERS:
        raise ValueError(f"Unknown medallion layer: {layer!r}")

    spark = spark or get_spark(required=True)
    paths = table_paths if table_paths is not None else TABLE_PATHS
    root = warehouse_root if warehouse_root is not None else DELTA_WAREHOUSE_PATH

    if backup_before:
        backup_medallion_tables(
            layer,
            specs,
            spark=spark,
            table_paths=paths,
            backup_paths=backup_paths,
        )

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer}")
    created: List[str] = []
    for spec in specs:
        path = paths[spec.key]
        sql_name = catalog.sql_name(spec.key)

        drop_sql = f"DROP TABLE IF EXISTS {sql_name}"
        logger.info("Spark SQL drop:\n%s", drop_sql)
        spark.sql(drop_sql)

        _safe_delete_table_dir(path, root)
        Path(path).parent.mkdir(parents=True, exist_ok=True)

        create_sql = build_create_sql(sql_name, spec, path)
        logger.info("Spark SQL create:\n%s", create_sql)
        spark.sql(create_sql)
        created.append(sql_name)

    if restore_after:
        restore_medallion_tables(
            layer,
            specs,
            spark=spark,
            table_paths=paths,
            backup_paths=backup_paths,
        )

    return created
