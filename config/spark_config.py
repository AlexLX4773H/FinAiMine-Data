"""
FinAiMine-Data — Delta Lake helpers.

DELTA_ENGINE (config.settings) picks the engine:
  deltalake (default) - native Rust writer/reader; Spark is only a fallback (Windows dev).
  spark               - every write, MERGE and read goes through Spark (the CasaOS cluster),
                        and Spark errors are raised instead of falling back.
"""

import logging
import socket
import sys
from pathlib import Path
from typing import Dict, Optional, Sequence
from urllib.parse import urlparse
from urllib.request import url2pathname

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from pandas.api import types as ptypes

from config.resources import format_mib, parse_size_mib
from config.settings import (
    DELTA_ENGINE,
    DELTA_JARS_BAKED,
    MARKET,
    SPARK_CORES_MAX,
    SPARK_DRIVER_BIND_ADDRESS,
    SPARK_DRIVER_HOST,
    SPARK_DRIVER_MEMORY,
    SPARK_EVENT_LOG_DIR,
    SPARK_EXECUTOR_MEMORY,
    SPARK_MASTER,
    SPARK_SHUFFLE_PARTITIONS,
    SPARK_SQL_WAREHOUSE_DIR,
    SPARK_UI_PORT,
)

logger = logging.getLogger(__name__)

WRITE_BATCH_ROWS = 100_000

# pyspark and delta-spark are imported inside the Spark functions: the deltalake engine (Windows dev)
# never loads them, and importing pyspark is slow.

_spark_session = None

_DRIVER_JAVA_OPTIONS = (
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
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
)


# --------------------------------------------------------------------------- session

def resolve_driver_host(value: str) -> str:
    """'auto' = this machine's / container's own IP (what executors connect back to)."""
    if value.strip().lower() == "auto":
        return socket.gethostbyname(socket.gethostname())
    return value


def _ensure_event_log_dir(uri: str) -> None:
    if uri.startswith("file:"):
        Path(url2pathname(urlparse(uri).path)).mkdir(parents=True, exist_ok=True)


def us_result_limit(driver_memory: str) -> str:
    """What one read may hand to the driver in a US job: two thirds of its memory, at least Spark's default of 1 GB.

    A year of US news or guesses is about half a gigabyte, so the default would stop these jobs after two years.
    """
    return format_mib(max(1024, parse_size_mib(driver_memory) * 2 // 3))


def get_spark(required: bool = False):
    """
    SparkSession with Delta Lake.

    If Spark can't start: required=False logs a warning and returns None;
    required=True raises RuntimeError.
    """
    global _spark_session
    if _spark_session is not None:
        return _spark_session

    try:
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder
            .appName("FinAIMine")
            .master(SPARK_MASTER)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
            .config("spark.executor.memory", SPARK_EXECUTOR_MEMORY)
            .config("spark.sql.warehouse.dir", SPARK_SQL_WAREHOUSE_DIR)
            .config("spark.driver.host", resolve_driver_host(SPARK_DRIVER_HOST))
            .config("spark.driver.bindAddress", SPARK_DRIVER_BIND_ADDRESS)
            .config("spark.ui.port", str(SPARK_UI_PORT))
            .config("spark.sql.shuffle.partitions", str(SPARK_SHUFFLE_PARTITIONS))
            .config("spark.sql.execution.arrow.pyspark.enabled", "true")
            .config("spark.ui.showConsoleProgress", "false")  # keeps run logs readable
            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
            .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "false")
            .config("spark.pyspark.python", sys.executable)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.driver.extraJavaOptions", _DRIVER_JAVA_OPTIONS)
            .config("spark.executor.extraJavaOptions", "-Duser.timezone=Asia/Kolkata")
        )
        if MARKET == "US":
            builder = builder.config("spark.driver.maxResultSize", us_result_limit(SPARK_DRIVER_MEMORY))
        if SPARK_CORES_MAX:
            builder = builder.config("spark.cores.max", SPARK_CORES_MAX)
        if SPARK_EVENT_LOG_DIR:
            _ensure_event_log_dir(SPARK_EVENT_LOG_DIR)
            builder = (
                builder
                .config("spark.eventLog.enabled", "true")
                .config("spark.eventLog.dir", SPARK_EVENT_LOG_DIR)
            )

        if DELTA_JARS_BAKED:
            _spark_session = builder.getOrCreate()
        else:
            from delta import configure_spark_with_delta_pip

            _spark_session = configure_spark_with_delta_pip(builder).getOrCreate()
        return _spark_session
    except Exception as e:
        if required:
            raise RuntimeError(f"Spark is required (DELTA_ENGINE=spark) but could not start: {e}") from e
        logger.warning("PySpark unavailable (%s). Using deltalake/pandas.", e)
        return None


# --------------------------------------------------------------------------- pandas -> Spark

def spark_schema_for(df: pd.DataFrame):
    """Spark schema for a pandas frame, decided from dtypes only (no JVM, no type inference)."""
    from pyspark.sql import types as T

    fields = []
    for name, dtype in df.dtypes.items():
        if dtype == pd.ArrowDtype(pa.list_(pa.string())):
            spark_type = T.ArrayType(T.StringType())
        elif ptypes.is_bool_dtype(dtype):
            spark_type = T.BooleanType()
        elif ptypes.is_float_dtype(dtype):
            spark_type = T.DoubleType()
        elif ptypes.is_integer_dtype(dtype):
            spark_type = T.LongType() if dtype.itemsize >= 8 else T.IntegerType()
        elif ptypes.is_datetime64_any_dtype(dtype):
            spark_type = T.TimestampType()
        else:
            spark_type = T.StringType()
        fields.append(T.StructField(str(name), spark_type, nullable=True))
    return T.StructType(fields)


def _is_null(value) -> bool:
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):  # list-like values
        return False


def to_spark_df(spark, df: pd.DataFrame):
    """pandas -> Spark with an explicit schema; string columns get str values and real nulls."""
    from pyspark.sql import types as T

    schema = spark_schema_for(df)
    out = df.copy()
    out.columns = [str(c) for c in out.columns]
    for field in schema.fields:
        if isinstance(field.dataType, T.ArrayType):
            out[field.name] = pd.Series(
                [None if v is pd.NA else list(v) for v in out[field.name]], index=out.index, dtype=object,
            )
        elif isinstance(field.dataType, T.StringType):
            out[field.name] = pd.Series(
                [None if _is_null(v) else str(v) for v in out[field.name]],
                index=out.index,
                dtype=object,
            )
    return spark.createDataFrame(out, schema=schema)


def schema_casts(source, target) -> Dict[str, object]:
    """Columns present in both schemas whose types differ -> the target's type."""
    target_types = {f.name: f.dataType for f in target.fields}
    return {
        f.name: target_types[f.name]
        for f in source.fields
        if f.name in target_types and f.dataType != target_types[f.name]
    }


def _align_to_table(spark, sdf, table_path: str):
    """Cast incoming columns to the existing table's types (e.g. an all-null batch column)."""
    from pyspark.sql import functions as F

    target = spark.read.format("delta").load(table_path).schema
    for name, data_type in schema_casts(sdf.schema, target).items():
        sdf = sdf.withColumn(name, F.col(name).cast(data_type))
    return sdf


def _present(wanted: Sequence[str], available: Sequence[str]) -> list[str]:
    return [c for c in wanted if c in available]


def _has_delta_log(table_path: str) -> bool:
    return (Path(table_path) / "_delta_log").is_dir()


# --------------------------------------------------------------------------- Spark engine

def _spark_write(df: pd.DataFrame, table_path: str, mode: str, partition_by: Optional[list]) -> None:
    spark = get_spark(required=True)
    sdf = to_spark_df(spark, df)
    if mode == "append" and _has_delta_log(table_path):
        sdf = _align_to_table(spark, sdf, table_path)
    writer = sdf.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    elif mode == "append":
        writer = writer.option("mergeSchema", "true")
    writer.save(table_path)


def _spark_read(table_path: str, columns: Optional[Sequence[str]] = None) -> pd.DataFrame:
    if not _has_delta_log(table_path):
        return pd.DataFrame()
    spark = get_spark(required=True)
    sdf = spark.read.format("delta").load(table_path)
    if columns is not None:
        sdf = sdf.select(*(f"`{c}`" for c in _present(columns, sdf.columns)))
    return sdf.toPandas()


def _spark_upsert(df: pd.DataFrame, table_path: str, key_cols: list, partition_by: Optional[list]) -> pd.DataFrame:
    df = df.drop_duplicates(subset=key_cols, keep="last")
    if not _has_delta_log(table_path):
        _spark_write(df, table_path, "overwrite", partition_by)
        logger.info("Created %s (%d rows) with Spark.", table_path, len(df))
        return df

    from delta.tables import DeltaTable

    spark = get_spark(required=True)
    source = _align_to_table(spark, to_spark_df(spark, df), table_path)
    condition = " AND ".join(f"t.`{c}` <=> s.`{c}`" for c in key_cols)
    (
        DeltaTable.forPath(spark, table_path).alias("t")
        .merge(source.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    logger.info("Spark MERGE %d rows into %s on %s.", len(df), table_path, key_cols)
    return df


# --------------------------------------------------------------------------- public helpers

def _table_exists(table_path: str) -> bool:
    p = Path(table_path)
    if not p.exists():
        return False
    try:
        return any(p.iterdir())
    except OSError:
        return False


def _plain_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Data columns only, with a default index.

    deltalake stores a non-default pandas index (any frame after a filter or drop_duplicates) as
    an extra __index_level_N__ column; tables written before this fix may already hold one.
    """
    junk = [c for c in df.columns if str(c).startswith("__index_level_")]
    if not junk and df.index.name is None and df.index.equals(pd.RangeIndex(len(df))):
        return df  # a copy of a big frame costs as much memory as the frame
    return df.drop(columns=junk).reset_index(drop=True)


def write_delta_table(
    df: pd.DataFrame,
    table_path: str,
    mode: str = "overwrite",
    partition_by: Optional[list] = None,
    *, allow_empty: bool = False,
):
    """Write a DataFrame to Delta. overwrite replaces the schema too (like Spark's overwriteSchema)."""
    if df is None or (df.empty and not allow_empty):
        logger.warning("Skipping write to %s (empty frame).", table_path)
        return
    df = _plain_frame(df)

    if DELTA_ENGINE == "spark":
        _spark_write(df, table_path, mode, partition_by)
        return

    Path(table_path).mkdir(parents=True, exist_ok=True)
    parts = partition_by or []

    try:
        kwargs = {"mode": mode, "partition_by": parts or None}
        # In one piece, a million rows for 504 tickers take 1 GB more while they are written.
        table = pa.Table.from_pandas(df, preserve_index=False)
        try:
            schema_mode = "overwrite" if mode == "overwrite" else "merge"
            write_deltalake(table_path, table.to_reader(WRITE_BATCH_ROWS), schema_mode=schema_mode, **kwargs)
        except Exception:
            write_deltalake(table_path, table.to_reader(WRITE_BATCH_ROWS), **kwargs)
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


def read_delta_table(table_path: str, columns: Optional[Sequence[str]] = None) -> pd.DataFrame:
    """The whole table, or only ``columns`` of it. Columns the table doesn't have are left out."""
    if DELTA_ENGINE == "spark":
        return _spark_read(table_path, columns)

    if not _table_exists(table_path):
        return pd.DataFrame()

    try:
        table = DeltaTable(table_path)
        if columns is not None:
            return table.to_pandas(columns=_present(columns, [f.name for f in table.schema().fields]))
        return table.to_pandas()
    except Exception:
        pass

    whole = _read_without_deltalake(table_path)
    return whole if columns is None else whole[_present(columns, whole.columns)]


def _read_without_deltalake(table_path: str) -> pd.DataFrame:
    spark = get_spark()
    if spark is not None:
        try:
            return spark.read.format("delta").load(table_path).toPandas()
        except Exception:
            pass

    parquet_files = [f for f in Path(table_path).glob("**/*.parquet") if not f.name.startswith(".")]
    if parquet_files:
        try:
            return pd.concat([pd.read_parquet(f) for f in parquet_files], ignore_index=True)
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
    deltalake engine: falls back to concat + drop_duplicates if native merge is unavailable.
    """
    if df is None or df.empty:
        logger.warning("Skipping upsert to %s (empty frame).", table_path)
        return df

    for col in key_cols:
        if col not in df.columns:
            raise ValueError(f"Upsert key {col} missing from incoming frame for {table_path}")
    # One row per key, last wins: a MERGE refuses several source rows for one target row,
    # and the first write must not store duplicate keys either (same rule on both engines).
    df = _plain_frame(df.drop_duplicates(subset=key_cols, keep="last"))

    if DELTA_ENGINE == "spark":
        return _spark_upsert(df, table_path, key_cols, partition_by)

    if not _table_exists(table_path):
        write_delta_table(df, table_path, mode="overwrite", partition_by=partition_by)
        logger.info("Created %s (%d rows).", table_path, len(df))
        return df

    try:
        dt = DeltaTable(table_path)
        predicate = " AND ".join([f"t.{c} = s.{c}" for c in key_cols])
        source = pa.Table.from_pandas(df, preserve_index=False)  # a frame would bring its index along as a column
        (
            dt.merge(source, predicate=predicate, source_alias="s", target_alias="t", merge_schema=True)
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
