from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
import pytest

from config import indexes, spark_config, store
from etl import update_stock_list as job
from jobrunner.pages.sql import table_tree
from jobrunner.platform.warehouse import Warehouse
from jobrunner.tables import table_infos
from scripts.delta_maintenance import tables
from workspace.catalog import sql_name, workspace_paths


def test_refresh_and_independent_lists(load_settings, monkeypatch, caplog):
    cfg = load_settings({})
    store.ensure_seeded({})
    assert {"BSE.NS", "ETERNAL.NS", "INDIGO.NS", "JIOFIN.NS", "MAXHEALTH.NS"} <= {
        x.ticker for x in store.load("universe").stocks if x.enabled
    }
    stocks = [store.Stock(ticker="A.NS"), store.Stock(ticker="B.NS", enabled=False)]
    monkeypatch.setattr(store, "load", lambda name: store.Universe(schema_version=1, stocks=stocks))
    spark_config.write_delta_table(pd.DataFrame([
        dict(source="nse_etf", symbol="A", kind="ETF", name="Fund", isin="IN1"),
        dict(source="bse", symbol="A", kind="EQUITY", name="Other", isin="IN2"),
    ]), cfg.TABLE_PATHS["bronze_instruments"])
    spark_config.write_delta_table(pd.DataFrame([
        dict(ticker="A.NS", as_of_date="2025", sector="New", industry="One"),
        dict(ticker="A.NS", as_of_date="2024", sector="Old", industry="Two"),
    ]), cfg.TABLE_PATHS["silver_company_profile"])
    a = replace(indexes.INDEXES[0], minimum=2, maximum=2)
    b = replace(a, id="extra", label="Extra", url="extra")
    monkeypatch.setattr(indexes, "INDEXES", (a, b))
    calls = []
    data = {a.url: "", b.url: ""}

    def fetch(url, headers):
        calls.append(url)
        return "Symbol,Series\n" + "".join(f"{x},EQ\n" for x in data[url])
    monkeypatch.setattr(job, "fetch_text", fetch)
    now = datetime.now(timezone.utc)

    def run(days):
        job.run_update_stock_list("run", now=now + timedelta(days=days))
        return spark_config.read_delta_table(tables()["operations_stocks"]).set_index("ticker")
    caplog.set_level("INFO")
    first = run(0)
    assert first.indexes.isna().all() and first.indexes_checked_at.isna().all()
    assert "WARNING" in caplog.text
    data[a.url] = "AC"
    data[b.url] = "AD"
    rows = run(1)
    assert "Nifty 50 members not tracked: C.NS" in caplog.text and "Extra members not tracked: D.NS" in caplog.text
    assert list(rows.loc["A.NS", "indexes"]) == ["nifty50", "extra"]
    assert rows.loc["A.NS", ["kind", "name", "isin", "exchange", "sector", "industry"]].tolist() == [
        "ETF", "Fund", "IN1", "NSE", "New", "One"]
    assert not rows.at["B.NS", "enabled"] and list(rows.at["B.NS", "indexes"]) == []
    stocks[0] = store.Stock(ticker="C.NS", name="New")
    calls.clear()
    assert list(run(8).at["C.NS", "indexes"]) == ["nifty50"] and not calls
    data[a.url], data[b.url] = "A", "BC"
    rows = run(9)
    assert list(rows.at["C.NS", "indexes"]) == ["nifty50", "extra"] and "A.NS" not in rows.index
    calls.clear()
    run(10)
    assert calls == [a.url]
    assert rows.at["C.NS", "indexes_checked_at"] == (now + timedelta(days=1)).isoformat()
    assert store.load_state("stocks").last_attempt.no_data == ["nifty50"]
    assert store.load_state("stocks").last_success.rows == 2
    stocks.clear()
    assert run(11).empty


@pytest.mark.parametrize("market,prefix", [("IN", ""), ("US", "us_")])
def test_country_and_arrays(load_settings, monkeypatch, market, prefix):
    cfg = load_settings({"MARKET": market})
    store.ensure_seeded({})

    def unavailable(*args):
        raise TimeoutError()
    monkeypatch.setattr(job, "fetch_text", unavailable)
    frame = job.run_update_stock_list("test")
    assert frame.indexes.isna().all()
    assert spark_config.spark_schema_for(frame)["indexes"].dataType.simpleString() == "array<string>"
    path = tables()["operations_stocks"]
    assert path == workspace_paths()[prefix + "operations_stocks"]
    assert sql_name(prefix + "backup_operations_stocks") == prefix + "backup.operations_stocks"
    wh = Warehouse(cfg.DELTA_WAREHOUSE_PATH, cfg.MARKET_PROFILE, recheck_s=0)
    assert wh.table("operations_stocks").indexes.isna().all()
    paths = {prefix + "operations_stocks": path}
    info, = table_infos(paths)
    assert info.exists and info.sql_name == prefix + "operations.stocks"
    table, = [t for layer in table_tree(paths) for t in layer["tables"]]
    assert table["sql_name"] == info.sql_name
    assert {c["name"]: c["type"] for c in table["columns"]}["indexes"] == "ARRAY<STRING>"
    assert pa.types.is_list(frame.indexes.dtype.pyarrow_dtype)
    if market == "US":
        spec = replace(indexes.INDEXES[1], minimum=1, maximum=1)
        monkeypatch.setattr(indexes, "INDEXES", (spec,))
        monkeypatch.setattr(job, "fetch_text", lambda *args: """
            <table id="constituents"><tr><th>Symbol</th></tr><tr><td>BRK.B</td></tr></table>""")
        job.run_update_stock_list("next")
        assert list(wh.table("operations_stocks").set_index("ticker").at["BRK-B", "indexes"]) == ["sp500"]
