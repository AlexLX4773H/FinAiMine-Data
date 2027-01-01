"""
Catalog names for the Delta tables: bronze.prices, silver.news, gold.stock_features …

The name comes from the TABLE_PATHS key, split at the first underscore. Nothing here imports
pyspark at module level, so the web app can use the naming functions.
"""

import re
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Set, Tuple

from config.markets import IN, MARKETS, US, Market

LAYERS: Tuple[str, ...] = ("bronze", "silver", "gold")
BACKUP_LAYER = "backup"
TRACKING_KEY = "operations_tracking_requests"
STOCKS_KEY = "operations_stocks"
BACKUP_LAYERS = (*LAYERS, "operations")
# A word that starts with us_: every database, table and job of the US has such a name. The one rule for it, also for
# SQL (jobrunner/sql_engine.py) and notebooks (jobrunner/us_access.py). `previous_close` and `status_us` don't match.
US_NAME = re.compile(rf"(?<![a-z0-9]){US.db_prefix}", re.IGNORECASE)
_PLAIN_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def workspace_paths() -> Dict[str, str]:
    from config import settings as cfg

    paths = {}
    for market in MARKETS.values():
        if market == cfg.MARKET_PROFILE:
            tables, backups, tracking = cfg.TABLE_PATHS, cfg.BACKUP_TABLE_PATHS, cfg.TRACKING_REQUESTS_PATH
        else:
            tables = cfg.table_paths_for(market)
            backups = cfg.backup_table_paths_for(market)
            tracking = cfg.tracking_requests_path(market)
        for key, path in {**tables, **backups, TRACKING_KEY: str(tracking)}.items():
            paths[physical_key(key, market)] = path
    return paths


def market_of(key: str) -> Market:
    return US if key.startswith(US.db_prefix) else IN


def physical_key(key: str, market: Market) -> str:
    return market.db_prefix + key.removeprefix(US.db_prefix)


# What each Spark session (by id) already has: "<layer>" for databases, "<layer>.<name>" for tables.
_REGISTERED: Dict[int, Set[str]] = {}
# Commit-0 mtime_ns per (spark id, sql_name) so recreated tables refresh in long-lived interactive sessions.
_LOG_V0_STAMPS: Dict[Tuple[int, str], int] = {}


def layer_of(key: str) -> str:
    """'bronze_prices' -> 'bronze'; 'backup_bronze_prices' -> 'backup'. ValueError for anything else."""
    prefix = market_of(key).db_prefix
    key = key.removeprefix(prefix)
    if key in (TRACKING_KEY, STOCKS_KEY):
        return prefix + "operations"
    layer, _, rest = key.partition("_")
    if layer in LAYERS and rest:
        return prefix + layer
    if layer == BACKUP_LAYER and rest:
        sub_layer, _, sub_rest = rest.partition("_")
        if rest == STOCKS_KEY or (sub_layer in LAYERS and sub_rest):
            return prefix + BACKUP_LAYER
    raise ValueError(f"not a bronze/silver/gold/backup table key: {key!r}")


def sql_name(key: str) -> str:
    """'gold_stock_features' -> 'gold.stock_features'; 'backup_bronze_prices' -> 'backup.bronze_prices'."""
    layer = layer_of(key)
    return f"{layer}.{key[len(layer) + 1:]}"


def quote_ident(name: str) -> str:
    return name if _PLAIN_IDENT.match(name) else "`" + name.replace("`", "``") + "`"


def sql_string(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def register_tables(spark, table_paths: Optional[Mapping[str, str]] = None) -> List[str]:
    """
    Make bronze.*, silver.*, gold.* and backup.* queryable in this Spark session: external Delta tables over
    the warehouse folders. Only tables that exist (have a _delta_log) are registered, and only once
    per session (unless commit 0 on disk was recreated), so calling this before every query is cheap.
    Returns the names registered or refreshed by this call.
    """
    if table_paths is None:
        table_paths = workspace_paths()
    done = _REGISTERED.setdefault(id(spark), set())
    layers_to_create = []
    for market in MARKETS.values():
        keys = [k for k in table_paths if market_of(k) == market]
        if not keys:
            continue
        prefix = market.db_prefix
        layers_to_create.extend(prefix + layer for layer in LAYERS)
        if any(k.startswith(prefix + BACKUP_LAYER + "_") for k in keys):
            layers_to_create.append(prefix + BACKUP_LAYER)
        if any(prefix + key in keys for key in (TRACKING_KEY, STOCKS_KEY)):
            layers_to_create.append(prefix + "operations")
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
                spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION {sql_string(path)}")
                _LOG_V0_STAMPS[(id(spark), name)] = stamp
                added.append(name)
            continue
        spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION {sql_string(path)}")
        done.add(name)
        if stamp is not None:
            _LOG_V0_STAMPS[(id(spark), name)] = stamp
        added.append(name)
    return added
