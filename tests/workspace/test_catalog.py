import pytest

from workspace import catalog


@pytest.mark.parametrize("key, layer, name", [
    ("bronze_prices", "bronze", "bronze.prices"),
    ("silver_mutual_funds", "silver", "silver.mutual_funds"),
    ("gold_stock_features", "gold", "gold.stock_features"),
])
def test_layer_and_sql_name(key, layer, name):
    assert (catalog.layer_of(key), catalog.sql_name(key)) == (layer, name)


def test_unknown_layer_is_rejected():
    with pytest.raises(ValueError):
        catalog.layer_of("platinum_x")
