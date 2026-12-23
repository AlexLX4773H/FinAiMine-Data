"""
Catalog names for the Delta tables: bronze.prices, silver.news, gold.stock_features …

The name comes from the TABLE_PATHS key, split at the first underscore. Nothing here imports
pyspark at module level, so the web app can use the naming functions.
"""

from pathlib import Path
from typing import Dict, List, Mapping, Optional, Set, Tuple

LAYERS: Tuple[str, ...] = ("bronze", "silver", "gold")
BACKUP_LAYER = "backup"
TRACKING_KEY = "operations_tracking_requests"


def workspace_paths() -> Dict[str, str]:
    from config import settings as cfg

    return {**cfg.TABLE_PATHS, **cfg.BACKUP_TABLE_PATHS, TRACKING_KEY: str(cfg.TRACKING_REQUESTS_PATH)}

# What each Spark session (by id) already has: "<layer>" for databases, "<layer>.<name>" for tables.
_REGISTERED: Dict[int, Set[str]] = {}
# Commit-0 mtime_ns per (spark id, sql_name) so recreated tables refresh in long-lived interactive sessions.
_LOG_V0_STAMPS: Dict[Tuple[int, str], int] = {}


def layer_of(key: str) -> str:
    """'bronze_prices' -> 'bronze'; 'backup_bronze_prices' -> 'backup'. ValueError for anything else."""
    if key == TRACKING_KEY:
        return "operations"
    layer, _, rest = key.partition("_")
    if layer in LAYERS and rest:
        return layer
    if layer == BACKUP_LAYER and rest:
        sub_layer, _, sub_rest = rest.partition("_")
        if sub_layer in LAYERS and sub_rest:
            return BACKUP_LAYER
    raise ValueError(f"not a bronze/silver/gold/backup table key: {key!r}")


def sql_name(key: str) -> str:
    """'gold_stock_features' -> 'gold.stock_features'; 'backup_bronze_prices' -> 'backup.bronze_prices'."""
    layer = layer_of(key)
    return f"{layer}.{key[len(layer) + 1:]}"


def _sql_string(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def register_tables(spark, table_paths: Optional[Mapping[str, str]] = None) -> List[str]:
    """
    Make bronze.*, silver.*, gold.* and backup.* queryable in this Spark session: external Delta tables over
    the warehouse folders. Only tables that exist (have a _delta_log) are registered, and only once
    per session (unless commit 0 on disk was recreated), so calling this before every query is cheap.
    Returns the names registered or refreshed by this call.
    """
    include_backup = False
    if table_paths is None:
        table_paths = workspace_paths()
        include_backup = True
    done = _REGISTERED.setdefault(id(spark), set())
    layers_to_create = list(LAYERS)
    if include_backup or any(k.startswith(f"{BACKUP_LAYER}_") for k in table_paths):
        layers_to_create.append(BACKUP_LAYER)
    if TRACKING_KEY in table_paths:
        layers_to_create.append("operations")
    for layer in layers_to_create:
        if layer not in done:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer}")
            done.add(layer)
    added = []
    for key, path in table_paths.items():
        try:
            name = sql_name(key)
        except ValueError:
            continue
        if not (Path(path) / "_delta_log").is_dir():
            continue
        v0 = Path(path) / "_delta_log" / "00000000000000000000.json"
        try:
            stamp: Optional[int] = v0.stat().st_mtime_ns
        except OSError:
            stamp = None
        if name in done:
            prev = _LOG_V0_STAMPS.get((id(spark), name))
            if stamp is not None and prev is not None and stamp != prev:
                spark.sql(f"DROP TABLE IF EXISTS {name}")
                spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION {_sql_string(path)}")
                _LOG_V0_STAMPS[(id(spark), name)] = stamp
                added.append(name)
            continue
        spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION {_sql_string(path)}")
        done.add(name)
        if stamp is not None:
            _LOG_V0_STAMPS[(id(spark), name)] = stamp
        added.append(name)
    return added
