import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
import pytest

from config import indexes, settings, spark_config, store
from etl import qa, update_stock_list as job
from jobrunner.pages.sql import table_tree
from jobrunner.platform.warehouse import Warehouse
from jobrunner.tables import table_infos
from models import features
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
        spec = replace(next(i for i in indexes.INDEXES if i.id == "sp500"), minimum=1, maximum=1)
        monkeypatch.setattr(indexes, "INDEXES", (spec,))
        monkeypatch.setattr(job, "fetch_text", lambda *args: """
            <table id="constituents"><tr><th>Symbol</th></tr><tr><td>BRK.B</td></tr></table>""")
        job.run_update_stock_list("next")
        assert list(wh.table("operations_stocks").set_index("ticker").at["BRK-B", "indexes"]) == ["sp500"]


def test_registry_and_default_universe():
    assert [(i.id, i.label, i.country, i.source, i.minimum, i.maximum, i.ticker) for i in indexes.INDEXES] == [
        ("nifty50", "Nifty 50", "IN", "nifty", 50, 50, "^NSEI"),
        ("niftybank", "Bank Nifty", "IN", "nifty", 10, 20, "^NSEBANK"),
        ("sensex", "SENSEX", "IN", "bse", 30, 30, "^BSESN"),
        ("sp500", "S&P 500", "US", "wikipedia", 500, 510, "^GSPC"),
    ]
    assert indexes.INDEXES[1].url == "https://www.niftyindices.com/IndexConstituent/ind_niftybanklist.csv"
    assert indexes.INDEXES[2].url == "https://www.bseindices.com/AsiaIndexAPI/api/Codewise_Indices/w?code=16"


def test_niftybank_bounds_and_single_entry_source(load_settings, monkeypatch):
    load_settings({"MARKET": "IN"})
    store.ensure_seeded({})
    stocks = [store.Stock(ticker=f"B{i}.NS") for i in range(21)]
    monkeypatch.setattr(store, "load", lambda name: store.Universe(schema_version=1, stocks=stocks))
    bank = next(i for i in indexes.INDEXES if i.id == "niftybank")
    extra = replace(bank, id="niftyextra", label="Nifty Extra", url="https://example.test/extra.csv")
    monkeypatch.setattr(indexes, "INDEXES", (bank, extra))
    responses = {
        bank.url: "Symbol,Series\n" + "".join(f"B{i},EQ\n" for i in range(14)),
        extra.url: "Symbol,Series\n" + "".join(f"B{i},EQ\n" for i in range(9)),
    }
    monkeypatch.setattr(job, "fetch_text", lambda url, headers: responses[url])
    rows = job.run_update_stock_list("r1").set_index("ticker")
    assert list(rows.loc["B0.NS", "indexes"]) == ["niftybank"]
    assert list(rows.loc["B14.NS", "indexes"]) == []
    assert store.load_state("stocks").last_attempt.no_data == ["niftyextra"]


def test_bse_sensex_cache_mapping_and_failures(load_settings, monkeypatch, caplog):
    cfg = load_settings({"MARKET": "IN"})
    store.ensure_seeded({})
    stocks = [
        store.Stock(ticker="ALPHA.NS"),
        store.Stock(ticker="BETA.BO"),
        store.Stock(ticker="GAMMA.NS"),
    ]
    monkeypatch.setattr(store, "load", lambda name: store.Universe(schema_version=1, stocks=stocks))
    spark_config.write_delta_table(pd.DataFrame([
        dict(source="bse", code="500001", symbol="ALPHA_B", kind="EQUITY", name="Alpha", isin="INE001A01011"),
        dict(source="nse_equity", code="ALPHA", symbol="ALPHA", kind="EQUITY", name="Alpha", isin="INE001A01011"),
        dict(source="bse", code="500002", symbol="BETA", kind="EQUITY", name="Beta", isin="INE002A01012"),
    ]), cfg.TABLE_PATHS["bronze_instruments"])
    sensex = replace(next(i for i in indexes.INDEXES if i.id == "sensex"), minimum=3, maximum=3)
    monkeypatch.setattr(indexes, "INDEXES", (sensex,))

    calls = []
    payload = {"Table": [
        {"SCRIP_CODE": "500001", "TransDate": "2027-01-01"},
        {"SCRIP_CODE": "500002", "TransDate": "2027-01-01"},
        {"SCRIP_CODE": "500003", "TransDate": "2027-01-01"},
    ]}

    def fetch(url, headers):
        calls.append((url, dict(headers)))
        return json.dumps(payload)

    monkeypatch.setattr(job, "fetch_text", fetch)
    now = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)
    caplog.set_level("WARNING")
    rows = job.run_update_stock_list("r1", now=now).set_index("ticker")
    assert calls and calls[0][0] == sensex.url
    assert calls[0][1].get("Referer") == "https://www.bseindices.com/"
    assert list(rows.loc["ALPHA.NS", "indexes"]) == ["sensex"]
    assert list(rows.loc["BETA.BO", "indexes"]) == ["sensex"]
    assert list(rows.loc["GAMMA.NS", "indexes"]) == []
    assert "500003" in caplog.text

    cache_path = store.root() / "state" / "indexes" / "sensex.json"
    saved = json.loads(cache_path.read_text(encoding="utf-8"))
    assert saved["symbols"] == ["500001", "500002", "500003"]

    # Fresh cache: no refetch, yet newly listed NSE instrument remaps 500003 -> GAMMA.NS.
    spark_config.write_delta_table(pd.DataFrame([
        dict(source="bse", code="500001", symbol="ALPHA_B", kind="EQUITY", name="Alpha", isin="INE001A01011"),
        dict(source="nse_equity", code="ALPHA", symbol="ALPHA", kind="EQUITY", name="Alpha", isin="INE001A01011"),
        dict(source="bse", code="500002", symbol="BETA", kind="EQUITY", name="Beta", isin="INE002A01012"),
        dict(source="bse", code="500003", symbol="GAMMA_B", kind="EQUITY", name="Gamma", isin="INE003A01013"),
        dict(source="nse_equity", code="GAMMA", symbol="GAMMA", kind="EQUITY", name="Gamma", isin="INE003A01013"),
    ]), cfg.TABLE_PATHS["bronze_instruments"])
    calls.clear()
    rows = job.run_update_stock_list("r2", now=now + timedelta(days=1)).set_index("ticker")
    assert calls == []
    assert list(rows.loc["GAMMA.NS", "indexes"]) == ["sensex"]

    # Expired cache + bad responses (wrong count, invalid code, duplicate, bad JSON) keep the cached list.
    for bad in (
        json.dumps({"Table": [{"SCRIP_CODE": "500001"}, {"SCRIP_CODE": "500002"}]}),
        json.dumps({"Table": [{"SCRIP_CODE": "500001"}, {"SCRIP_CODE": "500002"}, {"SCRIP_CODE": "BAD"}]}),
        json.dumps({"Table": [{"SCRIP_CODE": "500001"}, {"SCRIP_CODE": "500001"}, {"SCRIP_CODE": "500002"}]}),
        json.dumps({"Table": [{"SCRIP_CODE": None}, {"SCRIP_CODE": "500001"}, {"SCRIP_CODE": "500002"}]}),
        json.dumps({"Wrong": []}),
    ):
        monkeypatch.setattr(job, "fetch_text", lambda url, headers, body=bad: body)
        rows = job.run_update_stock_list("r3", now=now + timedelta(days=8)).set_index("ticker")
        assert list(rows.loc["ALPHA.NS", "indexes"]) == ["sensex"]
        assert list(rows.loc["BETA.BO", "indexes"]) == ["sensex"]
        assert list(rows.loc["GAMMA.NS", "indexes"]) == ["sensex"]
        assert store.load_state("stocks").last_attempt.no_data == ["sensex"]


def test_extra_indexes_are_not_stocks_inputs_or_calendar(load_settings):
    load_settings({"MARKET": "IN"})
    tickers = ["RELIANCE.NS", "HDFCBANK.NS", "^NSEI", "^NSEBANK", "^BSESN"]
    assert all(settings.is_index_ticker(t) for t in ("^NSEI", "^NSEBANK", "^BSESN"))
    assert settings.equity_tickers(tickers) == ["RELIANCE.NS", "HDFCBANK.NS"]

    df = pd.DataFrame([
        dict(ticker="^NSEI", date="2026-12-08", close=100.0, adj_close=100.0, volume=0.0),
        dict(ticker="^NSEI", date="2026-12-09", close=102.0, adj_close=102.0, volume=0.0),
        # Extra day present only on ^NSEBANK and ^BSESN with positive volume must not widen the calendar.
        dict(ticker="^NSEBANK", date="2026-12-08", close=500.0, adj_close=500.0, volume=1000.0),
        dict(ticker="^NSEBANK", date="2026-12-09", close=505.0, adj_close=505.0, volume=1000.0),
        dict(ticker="^NSEBANK", date="2026-12-10", close=510.0, adj_close=510.0, volume=1000.0),
        dict(ticker="^BSESN", date="2026-12-08", close=800.0, adj_close=800.0, volume=1000.0),
        dict(ticker="^BSESN", date="2026-12-09", close=808.0, adj_close=808.0, volume=1000.0),
        dict(ticker="^BSESN", date="2026-12-10", close=816.0, adj_close=816.0, volume=1000.0),
        dict(ticker="RELIANCE.NS", date="2026-12-08", close=200.0, adj_close=200.0, volume=100.0),
        dict(ticker="RELIANCE.NS", date="2026-12-09", close=206.0, adj_close=206.0, volume=100.0),
        dict(ticker="HDFCBANK.NS", date="2026-12-08", close=100.0, adj_close=100.0, volume=100.0),
        dict(ticker="HDFCBANK.NS", date="2026-12-09", close=101.0, adj_close=101.0, volume=100.0),
    ])
    calendar = features.market_calendar(df)
    assert calendar == ["2026-12-08", "2026-12-09"]

    panel, panel_cal, cal_adj = features.build_feature_panel(df)
    assert panel_cal == ["2026-12-08", "2026-12-09"]
    assert set(panel["ticker"]) == {"RELIANCE.NS", "HDFCBANK.NS"}
    assert set(cal_adj) == {"RELIANCE.NS", "HDFCBANK.NS"}
    rel = panel[(panel["ticker"] == "RELIANCE.NS") & (panel["date"] == "2026-12-09")].iloc[0]
    # Benchmark stays Nifty 50 (+2%), not Bank Nifty (+1%) or SENSEX (+1%).
    assert rel["excess_return"] == pytest.approx(0.03 - 0.02)

    assert qa._issues_session_gaps(df, "silver_prices", "^NSEI") == []
