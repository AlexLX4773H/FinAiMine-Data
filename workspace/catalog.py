"""
Catalog names for the Delta tables: bronze.prices, silver.news, gold.stock_features …

The name comes from the TABLE_PATHS key, split at the first underscore. Nothing here imports
pyspark at module level, so the web app can use the naming functions.
"""

from pathlib import Path
from typing import Dict, List, Mapping, Optional, Set, Tuple

LAYERS: Tuple[str, ...] = ("bronze", "silver", "gold")

# What each Spark session (by id) already has: "<layer>" for databases, "<layer>.<name>" for tables.
_REGISTERED: Dict[int, Set[str]] = {}


def layer_of(key: str) -> str:
    """'bronze_prices' -> 'bronze'. ValueError for a key outside the three layers."""
    layer, _, rest = key.partition("_")
    if layer not in LAYERS or not rest:
        raise ValueError(f"not a bronze/silver/gold table key: {key!r}")
    return layer


def sql_name(key: str) -> str:
    """'gold_stock_features' -> 'gold.stock_features'."""
    layer = layer_of(key)
    return f"{layer}.{key[len(layer) + 1:]}"


def _sql_string(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def register_tables(spark, table_paths: Optional[Mapping[str, str]] = None) -> List[str]:
    """
    Make bronze.*, silver.* and gold.* queryable in this Spark session: external Delta tables over
    the warehouse folders. Only tables that exist (have a _delta_log) are registered, and only once
    per session, so calling this before every query is cheap and picks up tables created since.
    Returns the names registered by this call.
    """
    if table_paths is None:
        from config.settings import TABLE_PATHS

        table_paths = TABLE_PATHS
    done = _REGISTERED.setdefault(id(spark), set())
    for layer in LAYERS:
        if layer not in done:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer}")
            done.add(layer)
    added = []
    for key, path in table_paths.items():
        try:
            name = sql_name(key)
        except ValueError:
            continue
        if name in done or not (Path(path) / "_delta_log").is_dir():
            continue
        spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION {_sql_string(path)}")
        done.add(name)
        added.append(name)
    return added
