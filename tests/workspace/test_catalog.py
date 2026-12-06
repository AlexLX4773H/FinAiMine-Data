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


class FakeSpark:
    def __init__(self):
        self.calls = []

    def sql(self, query):
        self.calls.append(query)


def test_register_tables_creates_layers_and_existing_tables(tmp_path):
    (tmp_path / "p" / "_delta_log").mkdir(parents=True)
    spark = FakeSpark()
    names = catalog.register_tables(spark, {"bronze_prices": str(tmp_path / "p"), "gold_x": str(tmp_path / "nope")})
    location = str(tmp_path / "p").replace("\\", "\\\\")
    assert names == ["bronze.prices"]
    assert spark.calls == ["CREATE DATABASE IF NOT EXISTS bronze", "CREATE DATABASE IF NOT EXISTS silver",
                           "CREATE DATABASE IF NOT EXISTS gold",
                           f"CREATE TABLE IF NOT EXISTS bronze.prices USING DELTA LOCATION '{location}'"]
    assert catalog.register_tables(spark, {"bronze_prices": str(tmp_path / "p")}) == []  # already registered


def test_register_tables_picks_up_a_table_created_later(tmp_path):
    spark = FakeSpark()
    assert catalog.register_tables(spark, {"gold_late": str(tmp_path / "late")}) == []
    (tmp_path / "late" / "_delta_log").mkdir(parents=True)
    assert catalog.register_tables(spark, {"gold_late": str(tmp_path / "late")}) == ["gold.late"]
