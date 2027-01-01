import os
from pathlib import Path

import pytest

from workspace import catalog


@pytest.fixture(autouse=True)
def _forget_spark_sessions(monkeypatch):
    # Sessions are remembered by id(), and a new fake can get the id of one a previous test left behind.
    monkeypatch.setattr(catalog, "_REGISTERED", {})
    monkeypatch.setattr(catalog, "_LOG_V0_STAMPS", {})


@pytest.mark.parametrize("key, layer, name", [
    ("us_bronze_prices", "us_bronze", "us_bronze.prices"),
    ("us_backup_bronze_prices", "us_backup", "us_backup.bronze_prices"),
    ("us_operations_tracking_requests", "us_operations", "us_operations.tracking_requests"),
    ("bronze_prices", "bronze", "bronze.prices"),
    ("silver_mutual_funds", "silver", "silver.mutual_funds"),
    ("gold_stock_features", "gold", "gold.stock_features"),
    ("backup_bronze_prices", "backup", "backup.bronze_prices"),
])
def test_layer_and_sql_name(key, layer, name):
    assert (catalog.layer_of(key), catalog.sql_name(key)) == (layer, name)


def test_unknown_layer_is_rejected():
    with pytest.raises(ValueError):
        catalog.layer_of("platinum_x")
    with pytest.raises(ValueError):
        catalog.layer_of("backup_platinum_x")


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


def test_register_tables_refreshes_when_commit_zero_changes(tmp_path):
    log_dir = tmp_path / "p" / "_delta_log"
    log_dir.mkdir(parents=True)
    v0 = log_dir / "00000000000000000000.json"
    v0.write_text("{}", encoding="utf-8")
    spark = FakeSpark()
    paths = {"bronze_prices": str(tmp_path / "p"), "backup_bronze_prices": str(tmp_path / "b")}
    assert catalog.register_tables(spark, paths) == ["bronze.prices"]
    assert catalog.register_tables(spark, paths) == []
    st = v0.stat()
    os.utime(v0, ns=(st.st_atime_ns, st.st_mtime_ns + 10_000_000))
    assert catalog.register_tables(spark, paths) == ["bronze.prices"]
    assert any(c.startswith("DROP TABLE IF EXISTS bronze.prices") for c in spark.calls)


@pytest.mark.parametrize("country", ["IN", "US"])
def test_workspace_paths_are_country_independent(load_settings, country):
    load_settings({"MARKET": country})
    paths = catalog.workspace_paths()
    assert len(paths) == len(set(paths.values())) == 65 + 57
    for key, path in paths.items():
        market = catalog.market_of(key)
        assert catalog.physical_key(key.removeprefix("us_"), market) == key
        assert market.id == ("US" if key.startswith("us_") else "IN")
        assert Path(path).parent.name.startswith("us_") == (market.id == "US")


def test_register_us_tables_only(tmp_path, monkeypatch):
    monkeypatch.setattr(catalog, "_REGISTERED", {})
    spark = FakeSpark()
    (tmp_path / "_delta_log").mkdir()
    paths = {"us_bronze_prices": str(tmp_path), "us_backup_bronze_prices": str(tmp_path / "missing")}
    assert catalog.register_tables(spark, paths) == ["us_bronze.prices"]
    assert all("EXISTS us_" in call for call in spark.calls)
