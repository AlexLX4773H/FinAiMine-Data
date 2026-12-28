"""Tests for etl.nse_filings_store, etl.ingest_nse_filings, and etl.filing_qa (no network)."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
from deltalake import DeltaTable

from config.spark_config import read_delta_table
from etl.filing_qa import filing_issues
from etl import ingest_nse_filings as ingest
from etl.ingest_nse_filings import _normalise_result_meta, run_ingest_nse_filings
from etl.nse_client import NseCircuitOpen, NseMissingDocument
from etl.nse_filings_store import (
    known_filing_ids,
    latest_revisions,
    make_filing_id,
    parse_nse_timestamp_utc,
    rebuild_silver_from_bronze,
    upsert_filings_batch,
)


def _temp_paths(tmp_path):
    return {
        "bronze_shareholding": str(tmp_path / "bronze" / "shareholding"),
        "bronze_financial_results": str(tmp_path / "bronze" / "financial_results"),
        "bronze_company_profile": str(tmp_path / "bronze" / "company_profile"),
        "silver_shareholding": str(tmp_path / "silver" / "shareholding"),
        "silver_financial_results": str(tmp_path / "silver" / "financial_results"),
        "silver_company_profile": str(tmp_path / "silver" / "company_profile"),
    }


def test_timestamp_ist_to_utc_and_deterministic_id():
    assert parse_nse_timestamp_utc("15-Nov-2026 18:30:00") == "2026-11-15T13:00:00+00:00"
    id1 = make_filing_id("nse_shp", "TCS.NS", "2026-09-30", "shp", "2026-10-15T10:00:00+00:00", "https://a/1.xml")
    id2 = make_filing_id("nse_shp", "TCS.NS", "2026-09-30", "shp", "2026-10-15T10:00:00+00:00", "https://a/1.xml")
    id3 = make_filing_id("nse_shp", "TCS.NS", "2026-09-30", "shp", "2026-10-20T10:00:00+00:00", "https://a/2.xml")
    assert id1 == id2 and id1 != id3


def test_known_filing_ids_retries_missing_only_after_30_days():
    now = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)
    recent = (now - timedelta(days=10)).isoformat(timespec="seconds")
    old = (now - timedelta(days=40)).isoformat(timespec="seconds")
    df = pd.DataFrame([
        {"filing_id": "ok", "coverage": "complete", "_ingested_at": old},
        {"filing_id": "miss_recent", "coverage": "missing", "_ingested_at": recent},
        {"filing_id": "miss_old", "coverage": "missing", "_ingested_at": old},
    ])
    skip = known_filing_ids(df, now=now)
    assert skip == {"ok", "miss_recent"}


def test_batch_upsert_preserves_revisions_and_filters_missing_from_silver(tmp_path):
    paths = _temp_paths(tmp_path)
    base = {
        "ticker": "SWIGGY.NS",
        "source": "NSE",
        "source_url": "https://nsearchives.nseindia.com/a.xml",
        "_run_id": "r1",
        "_ingested_at": "2026-12-28T00:00:00+00:00",
        "quarter_end": "2026-09-30",
        "public_reported_pct": 100.0,
        "employee_trusts_pct": 0.0,
        "mutual_funds_pct": None,
        "government_pct": None,
    }
    rows = [
        {**base, "filing_id": "f1", "published_at": "2026-10-15T10:00:00+00:00", "revision": "1",
         "promoters_pct": 0.0, "dii_pct": 34.0, "fii_pct": 9.0, "public_pct": 57.0, "coverage": "complete"},
        {**base, "filing_id": "f2", "published_at": "2026-10-20T10:00:00+00:00", "revision": "2",
         "promoters_pct": 0.0, "dii_pct": 34.49, "fii_pct": 8.86, "public_pct": 56.65, "coverage": "complete"},
        {**base, "filing_id": "f3", "published_at": None, "revision": "1",
         "promoters_pct": None, "dii_pct": None, "fii_pct": None, "public_pct": None, "coverage": "missing"},
    ]
    upsert_filings_batch(shareholding_rows=rows, result_rows=[], profile_rows=[], table_paths=paths)

    bronze = read_delta_table(paths["bronze_shareholding"])
    silver = read_delta_table(paths["silver_shareholding"])
    assert len(bronze) == 3
    assert set(silver["filing_id"]) == {"f1", "f2"}
    assert latest_revisions(silver, ["ticker", "quarter_end"]).iloc[0]["filing_id"] == "f2"
    assert latest_revisions(silver, ["ticker", "quarter_end"], as_of="2026-10-16T00:00:00+00:00").iloc[0]["filing_id"] == "f1"
    assert filing_issues(paths) == []

    # Verify Bronze->Silver rebuild recovers cleanly.
    rebuilt = rebuild_silver_from_bronze(paths)
    assert rebuilt["silver_shareholding"] == 2


class _FakeNseClient:
    def __init__(self):
        self.xml_fetches = 0

    def fetch_profile(self, symbol):
        if symbol == "NIFTYBEES":
            return {"equityResponse": [{"secInfo": {"basicIndustry": "Mutual Fund Scheme", "sector": "Financial Services"}}]}
        return {"equityResponse": [{"secInfo": {"issuedSize": 1000.0, "faceValue": 1.0, "sector": "IT", "basicIndustry": "Software", "pdSectorPe": 20.0}, "metaData": {"closePrice": 100.0}, "tradeInfo": {"totalMarketCap": 100000.0}}]}

    def fetch_shareholding_master(self, symbol):
        return [
            {"date": "13-Dec-2025", "broadcastDate": "13-Dec-2025 10:00:00", "pr_and_prgrp": "10", "public_val": "90", "xbrl": "https://nsearchives.nseindia.com/skip.xml"},
            {"date": "30-Jun-2022", "broadcastDate": "15-Jul-2022 10:00:00", "pr_and_prgrp": "72", "public_val": "28", "xbrl": "https://nsearchives.nseindia.com/old.xml"},
            {"date": "30-Sep-2026", "broadcastDate": "15-Oct-2026 10:00:00", "pr_and_prgrp": "0", "public_val": "100", "xbrl": "https://nsearchives.nseindia.com/missing.xml"},
        ]

    def fetch_integrated_results(self, symbol, page=1, size=40):
        return []

    def fetch_legacy_results(self, symbol, period="Quarterly"):
        return []

    def fetch_xml(self, url):
        self.xml_fetches += 1
        raise NseMissingDocument("HTTP 404")

    def close(self):
        pass


def test_ingest_skips_etf_old_shp_xml_and_non_quarter_end(tmp_path):
    paths = _temp_paths(tmp_path)
    fake = _FakeNseClient()
    run_ingest_nse_filings(
        tickers=["TCS.NS", "NIFTYBEES.NS"],
        run_id="testrun",
        client=fake,
        table_paths=paths,
    )
    assert fake.xml_fetches == 1
    sh_b = read_delta_table(paths["bronze_shareholding"])
    assert set(sh_b["quarter_end"]) == {"2022-06-30", "2026-09-30"}
    assert set(sh_b["ticker"]) == {"TCS.NS"}
    # Re-running skips already-known filing IDs (both old partial and recent missing).
    run_ingest_nse_filings(tickers=["TCS.NS"], run_id="testrun2", client=fake, table_paths=paths)
    assert fake.xml_fetches == 1


def test_non_consolidated_filing_is_standalone():
    meta = {"toDate": "31-Dec-2024", "consolidated": "Non-Consolidated"}
    assert _normalise_result_meta(meta, legacy=True)["consolidated"] is False
    meta["consolidated"] = "Consolidated"
    assert _normalise_result_meta(meta, legacy=True)["consolidated"] is True


def test_unreadable_filing_is_not_fetched_again_every_day():
    now = datetime(2026, 12, 28, tzinfo=timezone.utc)
    row = {"filing_id": "x", "coverage": "invalid", "_ingested_at": (now - timedelta(days=2)).isoformat()}
    assert known_filing_ids(pd.DataFrame([row]), now=now) == {"x"}
    assert known_filing_ids(pd.DataFrame([row]), now=now + timedelta(days=40)) == set()


def _parsed_shareholding(xml, **_kwargs):
    return SimpleNamespace(
        promoters_pct=float(xml), public_reported_pct=50.0, employee_trusts_pct=None, dii_pct=10.0, fii_pct=10.0,
        public_pct=30.0, mutual_funds_pct=None, government_pct=None, coverage="complete",
    )


class _ThreeQuarterClient(_FakeNseClient):
    """Three quarters of shareholding documents; ``on_fetch`` decides what each download does."""

    def __init__(self, on_fetch):
        super().__init__()
        self.on_fetch = on_fetch

    def fetch_shareholding_master(self, symbol):
        return [
            {"date": day, "broadcastDate": "25-Oct-2026 10:00:00", "xbrl": f"https://nsearchives.nseindia.com/{i}.xml"}
            for i, day in enumerate(["30-Sep-2026", "30-Jun-2026", "31-Mar-2026"])
        ]

    def fetch_xml(self, url):
        self.xml_fetches += 1
        return self.on_fetch(self.xml_fetches)


def test_reused_nse_id_still_stores_the_revised_filing(monkeypatch):
    monkeypatch.setattr(ingest, "parse_shareholding_xbrl", _parsed_shareholding)
    client = _FakeNseClient()
    client.fetch_shareholding_master = lambda symbol: [
        {"date": "30-Sep-2026", "broadcastDate": f"{day}-Oct-2026 09:00:00", "recordId": "7",
         "xbrl": f"https://nsearchives.nseindia.com/{day}.xml"}
        for day in (25, 26)
    ]
    client.fetch_xml = lambda url: b"60" if "25.xml" in url else b"65"
    rows = ingest._shareholding_rows_for_ticker(client, "A.NS", "A", set(), run_id="r", ingested_at="2026-10-30")
    assert sorted(row["promoters_pct"] for row in rows) == [60.0, 65.0]
    assert all(row["filing_id"].startswith("7:") for row in rows)


def test_interrupted_ticker_keeps_the_documents_already_read(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "parse_shareholding_xbrl", _parsed_shareholding)

    def on_fetch(count):
        if count == 2:
            raise NseCircuitOpen("blocked")
        return b"50"

    paths = _temp_paths(tmp_path)
    run_ingest_nse_filings(tickers=["A.NS"], client=_ThreeQuarterClient(on_fetch), table_paths=paths)
    assert list(read_delta_table(paths["silver_shareholding"])["quarter_end"]) == ["2026-09-30"]


def test_time_budget_stops_inside_a_ticker(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "parse_shareholding_xbrl", _parsed_shareholding)
    clock = [0.0]
    monkeypatch.setattr(ingest, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    def on_fetch(_count):
        clock[0] += 10
        return b"50"

    client = _ThreeQuarterClient(on_fetch)
    run_ingest_nse_filings(tickers=["A.NS"], client=client, table_paths=_temp_paths(tmp_path), deadline_s=5)
    assert client.xml_fetches == 1


def test_legacy_list_is_read_again_on_mondays_only(tmp_path, monkeypatch):
    paths = _temp_paths(tmp_path)
    old = {"ticker": "A.NS", "filing_id": "f", "period_end": "2024-06-30", "period_type": "quarter",
           "consolidated": True, "coverage": "complete", "profit": 20.0}
    upsert_filings_batch(shareholding_rows=[], result_rows=[old], profile_rows=[], table_paths=paths)
    client = _FakeNseClient()
    calls = []
    client.fetch_legacy_results = lambda symbol, period="Quarterly": calls.append(symbol) or []
    for day, expected in ((28, 1), (29, 1)):  # 28 Dec 2026 is a Monday
        now = datetime(2026, 12, day, 12, tzinfo=timezone.utc)
        monkeypatch.setattr(ingest, "datetime", SimpleNamespace(now=lambda tz, now=now: now.astimezone(tz)))
        run_ingest_nse_filings(tickers=["A.NS"], client=client, table_paths=paths)
        assert len(calls) == expected


def test_columns_without_any_value_are_stored_as_text(tmp_path):
    paths = _temp_paths(tmp_path)
    profile = {"ticker": "A.NS", "as_of_date": "2026-01-01", "source": "NSE", "issued_shares": 1e6}
    upsert_filings_batch(shareholding_rows=[], result_rows=[], profile_rows=[profile], table_paths=paths)
    for layer in ("bronze", "silver"):
        types = {f.name: str(f.type) for f in DeltaTable(paths[f"{layer}_company_profile"]).schema().fields}
        assert "string" in types["published_at"] and "string" in types["sector"], types


def test_correction_listed_without_a_date_uses_the_one_in_its_file_name():
    meta = {"qe_Date": "31-MAR-2026", "consolidated": "Consolidated", "broadcast_Date": None,
            "xbrl": "https://nsearchives.nseindia.in/corporate/xbrl/INTEGRATED_FILING_LI_1700856_24072026044854_WEB.xml"}
    assert _normalise_result_meta(meta, legacy=False)["published_at"] == "2026-07-24T18:29:59+00:00"
    assert _normalise_result_meta({**meta, "xbrl": "https://a/x.xml"}, legacy=False)["published_at"] is None
    dated = {**meta, "broadcast_Date": "16-Apr-2026 19:29:09"}
    assert _normalise_result_meta(dated, legacy=False)["published_at"] == "2026-04-16T13:59:09+00:00"
