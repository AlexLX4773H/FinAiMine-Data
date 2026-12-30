import numpy as np
import pandas as pd
import pytest
from deltalake import DeltaTable

from config.spark_config import read_delta_table, upsert_delta_table, write_delta_table
from etl.nse_filings_store import rebuild_silver_from_bronze, upsert_filings_batch

pytestmark = pytest.mark.spark


def test_spark_write_then_deltalake_read(spark_engine, shared_tmp_dir):
    df = pd.DataFrame({"ticker": ["^NSEI", "M&M.NS", "BAJAJ-AUTO.NS"],
                       "date": ["2026-11-30"] * 3,
                       "close": [1.0, np.nan, 3.0],
                       "note": [None, None, None]})
    path = str(shared_tmp_dir / "rt")
    write_delta_table(df, path, partition_by=["ticker"])
    dt = DeltaTable(path)
    back = dt.to_pandas()
    assert sorted(back["ticker"]) == sorted(df["ticker"])
    assert back["note"].isna().all()
    assert back.loc[back["ticker"] == "M&M.NS", "close"].isna().all()
    assert dt.protocol().min_reader_version == 1


def test_spark_upsert_updates_inserts_and_dedupes(spark_engine, shared_tmp_dir):
    path = str(shared_tmp_dir / "up")
    upsert_delta_table(pd.DataFrame({"k": ["a", "b"], "v": [1.0, 2.0]}), path, key_cols=["k"])
    upsert_delta_table(pd.DataFrame({"k": ["b", "b", "c"], "v": [20.0, 21.0, 3.0]}), path, key_cols=["k"])
    out = read_delta_table(path).sort_values("k")
    assert out["v"].tolist() == [1.0, 21.0, 3.0]
    last_commit = next(iter(DeltaTable(path).history(1)))  # deltalake 1.7 returns a generator
    assert last_commit["operation"] == "MERGE"


def test_spark_upsert_casts_all_null_column_to_table_type(spark_engine, shared_tmp_dir):
    path = str(shared_tmp_dir / "cast")
    upsert_delta_table(pd.DataFrame({"k": ["a"], "pe": [12.5]}), path, key_cols=["k"])
    upsert_delta_table(pd.DataFrame({"k": ["b"], "pe": [None]}), path, key_cols=["k"])
    out = read_delta_table(path).sort_values("k")
    assert out["pe"].iloc[0] == 12.5
    assert pd.isna(out["pe"].iloc[1])


def test_sql_kernel_reads_a_registered_table(spark_engine, shared_tmp_dir, monkeypatch):
    """The SQL editor's kernel code: bronze.t is registered from TABLE_PATHS and queried by name."""
    from deltalake import write_deltalake

    import config.settings as cfg
    from workspace import catalog, notebook_helpers, sql_kernel

    path = shared_tmp_dir / "t"
    write_deltalake(str(path), pd.DataFrame({"x": [1, 2, 3]}))
    monkeypatch.setattr(cfg, "TABLE_PATHS", {"bronze_t": str(path)})
    monkeypatch.setattr(catalog, "_REGISTERED", {})
    monkeypatch.setattr(notebook_helpers, "_SESSION", None)
    out = sql_kernel.run_payload("SHOW TABLES IN bronze; SELECT count(*) AS n FROM bronze.t", 10, "g", True)
    assert out["rows"] == [["3"]] and out["columns"] == ["n"] and out["truncated"] is False


def test_spark_upsert_keeps_columns_missing_from_batch(spark_engine, shared_tmp_dir):
    path = str(shared_tmp_dir / "missing")
    upsert_delta_table(pd.DataFrame({"k": ["a"], "v": [1.0], "delivery_pct": [55.0]}), path, key_cols=["k"])
    upsert_delta_table(pd.DataFrame({"k": ["a", "b"], "v": [2.0, 3.0]}), path, key_cols=["k"])
    out = read_delta_table(path).sort_values("k")
    assert out["v"].tolist() == [2.0, 3.0]
    assert out["delivery_pct"].iloc[0] == 55.0
    assert pd.isna(out["delivery_pct"].iloc[1])


def test_spark_sql_ddl_backup_recreate_and_restore(spark_engine, shared_tmp_dir, monkeypatch):
    import config.settings as cfg
    from etl.create_bronze_tables import BRONZE_DDLS
    from etl.table_ddl import backup_medallion_tables, recreate_medallion_tables, restore_medallion_tables
    from workspace import catalog, notebook_helpers, sql_kernel

    wh = shared_tmp_dir / "wh"
    bak = shared_tmp_dir / "bak"
    table_paths = {s.key: str(wh / "bronze" / s.key.split("_", 1)[1]) for s in BRONZE_DDLS}
    backup_paths = {f"backup_{k}": str(bak / "bronze" / k.split("_", 1)[1]) for k in table_paths}
    monkeypatch.setattr(cfg, "TABLE_PATHS", table_paths)
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", backup_paths)
    monkeypatch.setattr(catalog, "_REGISTERED", {})
    monkeypatch.setattr(catalog, "_LOG_V0_STAMPS", {})
    monkeypatch.setattr(notebook_helpers, "_SESSION", None)

    recreate_medallion_tables("bronze", BRONZE_DDLS, table_paths=table_paths, warehouse_root=wh)
    sample = pd.DataFrame([{
        "ticker": "TCS.NS", "date": "2026-12-08", "open": 4000.0, "high": 4050.0, "low": 3980.0,
        "close": 4020.0, "adj_close": 4020.0, "volume": 100000.0, "dividends": 0.0, "stock_splits": 0.0,
        "market": "IN", "currency": "INR", "source": "yfinance", "_run_id": "r1",
        "_ingested_at": "2026-12-08T10:00:00Z", "symbol": "TCS",
    }])
    upsert_delta_table(sample, table_paths["bronze_prices"], key_cols=["ticker", "date", "source"],
                       partition_by=["ticker"])
    backup_medallion_tables("bronze", BRONZE_DDLS, table_paths=table_paths, backup_paths=backup_paths)

    recreate_medallion_tables("bronze", BRONZE_DDLS, table_paths=table_paths, warehouse_root=wh)
    assert read_delta_table(table_paths["bronze_prices"]).empty
    assert len(read_delta_table(backup_paths["backup_bronze_prices"])) == 1

    restore_medallion_tables("bronze", BRONZE_DDLS, table_paths=table_paths, backup_paths=backup_paths)
    restored = read_delta_table(table_paths["bronze_prices"])
    assert len(restored) == 1 and restored["ticker"].iloc[0] == "TCS.NS"
    out = sql_kernel.run_payload("SELECT ticker FROM bronze.prices UNION ALL SELECT ticker FROM backup.bronze_prices", 10, "g2", True)
    assert out["rows"] == [["TCS.NS"], ["TCS.NS"]]


def test_nse_filing_tables_on_spark(spark_engine, shared_tmp_dir):
    """First write, a later revision and a rebuild; empty columns keep their types and stay empty."""
    paths = {f"{layer}_{name}": str(shared_tmp_dir / "nse" / layer / name)
             for layer in ("bronze", "silver") for name in ("shareholding", "financial_results", "company_profile")}
    result = {"ticker": "A.NS", "filing_id": "7:a", "period_end": "2026-09-30", "period_type": "quarter",
              "consolidated": True, "profit": -5.0, "coverage": "complete"}
    holding = {"ticker": "A.NS", "filing_id": "1:a", "quarter_end": "2026-09-30", "public_pct": 56.65,
               "coverage": "complete"}
    profile = {"ticker": "A.NS", "as_of_date": "2026-12-28", "source": "NSE", "issued_shares": 1e6}
    upsert_filings_batch(shareholding_rows=[holding], result_rows=[result], profile_rows=[profile], table_paths=paths)
    revised = {**result, "filing_id": "7:b", "profit": -6.0, "equity": 10.0, "published_at": "2026-11-01T00:00:00+00:00"}
    upsert_filings_batch(shareholding_rows=[], result_rows=[revised], profile_rows=[profile], table_paths=paths)
    rebuild_silver_from_bronze(paths)

    results = read_delta_table(paths["silver_financial_results"]).sort_values("filing_id")
    assert results["profit"].tolist() == [-5.0, -6.0]
    assert pd.isna(results["equity"].iloc[0]) and pd.isna(results["revenue"]).all()
    assert results["consolidated"].tolist() == [True, True]
    assert len(read_delta_table(paths["silver_company_profile"])) == 1
    assert read_delta_table(paths["silver_shareholding"])["promoters_pct"].isna().all()
    types = {f.name: str(f.type) for f in DeltaTable(paths["silver_company_profile"]).schema().fields}
    assert "string" in types["sector"] and "string" in types["published_at"]
