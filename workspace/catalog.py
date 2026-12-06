"""
Catalog names for the Delta tables: bronze.prices, silver.news, gold.stock_features …

The name comes from the TABLE_PATHS key, split at the first underscore. Nothing here imports
pyspark at module level, so the web app can use the naming functions.
"""

from typing import Tuple

LAYERS: Tuple[str, ...] = ("bronze", "silver", "gold")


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
