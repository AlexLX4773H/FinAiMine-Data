"""
FinAiMine-Data — Delta Lake helpers.

Default engine is native deltalake (Rust / PyArrow). PySpark is optional.
"""

import logging
import sys
from pathlib import Path
from typing import Optional

import pandas as pd

from config.settings import DELTA_WAREHOUSE_PATH, SPARK_MASTER, SPARK_DRIVER_MEMORY

logger = logging.getLogger(__name__)

_spark_session = None


def get_spark():
    """
    Optional SparkSession with Delta Lake. Returns None if JVM/Spark cannot start.
    """
    global _spark_session
    if _spark_session is not None:
        return _spark_session

    try:
        from pyspark.sql import SparkSession
        from delta import configure_spark_with_delta_pip

        builder = (
            SparkSession.builder
            .appName("FinAIMine")
            .master(SPARK_MASTER)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
            .config("spark.sql.warehouse.dir", str(DELTA_WAREHOUSE_PATH))
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.pyspark.python", sys.executable)
            .config("spark.pyspark.driver.python", sys.executable)
            .config(
                "spark.driver.extraJavaOptions",
                "-Duser.timezone=Asia/Kolkata "
                "--add-opens=java.base/java.lang=ALL-UNNAMED "
                "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
                "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED "
                "--add-opens=java.base/java.io=ALL-UNNAMED "
                "--add-opens=java.base/java.net=ALL-UNNAMED "
                "--add-opens=java.base/java.nio=ALL-UNNAMED "
                "--add-opens=java.base/java.util=ALL-UNNAMED "
                "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED "
                "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED "
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
            )
        )
        _spark_session = configure_spark_with_delta_pip(builder).getOrCreate()
        return _spark_session
    except Exception as e:
        logger.warning("PySpark unavailable (%s). Using deltalake/pandas.", e)
        return None


def _table_exists(table_path: str) -> bool:
    p = Path(table_path)
    if not p.exists():
        return False
    try:
        return any(p.iterdir())
    except OSError:
        return False


def write_delta_table(
    df: pd.DataFrame,
    table_path: str,
    mode: str = "overwrite",
    partition_by: Optional[list] = None,
):
    """Write a DataFrame to Delta. Prefers native deltalake."""
    if df is None or df.empty:
        logger.warning("Skipping write to %s (empty frame).", table_path)
        return

    Path(table_path).mkdir(parents=True, exist_ok=True)
    parts = partition_by or []

    try:
        from deltalake import write_deltalake

        kwargs = {
            "mode": mode,
            "partition_by": parts if parts else None,
        }
        try:
            write_deltalake(table_path, df, schema_mode="merge", **kwargs)
        except TypeError:
            write_deltalake(table_path, df, **kwargs)
        except Exception:
            write_deltalake(table_path, df, **kwargs)
        return
    except Exception as dl_err:
        logger.info("deltalake write failed (%s); trying Spark.", dl_err)

    spark = get_spark()
    if spark is not None:
        try:
            spark_df = spark.createDataFrame(df)
            writer = spark_df.write.format("delta").mode(mode)
            if parts:
                writer = writer.partitionBy(*parts)
            writer.save(table_path)
            return
        except Exception as spark_err:
            logger.info("Spark Delta write failed (%s).", spark_err)

    logger.error("Could not write Delta table at %s", table_path)
    raise RuntimeError(f"Failed to write {table_path}")


def read_delta_table(table_path: str) -> pd.DataFrame:
    p = Path(table_path)
    if not p.exists() or not any(p.iterdir()):
        return pd.DataFrame()

    try:
        from deltalake import DeltaTable

        return DeltaTable(table_path).to_pandas()
    except Exception:
        pass

    spark = get_spark()
    if spark is not None:
        try:
            return spark.read.format("delta").load(table_path).toPandas()
        except Exception:
            pass

    parquet_files = [f for f in p.glob("**/*.parquet") if not f.name.startswith(".")]
    if parquet_files:
        try:
            return pd.concat([pd.read_parquet(f) for f in parquet_files], ignore_index=True)
        except Exception:
            pass

    csv_files = [f for f in p.glob("**/*.csv") if not f.name.startswith(".")]
    if csv_files:
        try:
            return pd.concat([pd.read_csv(f) for f in csv_files], ignore_index=True)
        except Exception:
            pass

    return pd.DataFrame()


def upsert_delta_table(
    df: pd.DataFrame,
    table_path: str,
    key_cols: list,
    partition_by: Optional[list] = None,
) -> pd.DataFrame:
    """
    MERGE incoming rows into a Delta table on key_cols (last write wins).
    Falls back to concat + drop_duplicates if native merge is unavailable.
    """
    if df is None or df.empty:
        logger.warning("Skipping upsert to %s (empty frame).", table_path)
        return df

    for col in key_cols:
        if col not in df.columns:
            raise ValueError(f"Upsert key {col} missing from incoming frame for {table_path}")

    if not _table_exists(table_path):
        write_delta_table(df, table_path, mode="overwrite", partition_by=partition_by)
        logger.info("Created %s (%d rows).", table_path, len(df))
        return df

    try:
        from deltalake import DeltaTable

        dt = DeltaTable(table_path)
        predicate = " AND ".join([f"t.{c} = s.{c}" for c in key_cols])
        (
            dt.merge(df, predicate=predicate, source_alias="s", target_alias="t")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
        logger.info("Merged %d rows into %s on %s.", len(df), table_path, key_cols)
        return df
    except Exception as merge_err:
        logger.info("Native MERGE unavailable (%s); using concat upsert.", merge_err)

    existing = read_delta_table(table_path)
    if existing.empty:
        write_delta_table(df, table_path, mode="overwrite", partition_by=partition_by)
        return df

    incoming = df.copy()
    for col in set(existing.columns) - set(incoming.columns):
        incoming[col] = pd.NA
    for col in set(incoming.columns) - set(existing.columns):
        existing[col] = pd.NA
    incoming = incoming[existing.columns]
    combined = pd.concat([existing, incoming], ignore_index=True)
    combined = combined.drop_duplicates(subset=key_cols, keep="last")
    write_delta_table(combined, table_path, mode="overwrite", partition_by=partition_by)
    logger.info("Concat-upsert %s: %d -> %d rows.", table_path, len(existing), len(combined))
    return combined
