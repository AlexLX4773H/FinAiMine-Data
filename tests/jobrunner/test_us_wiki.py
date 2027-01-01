"""Tests for US stocks in the Wiki: market tagging, link isolation, content rules, scanner and filter."""

import dataclasses
import json
import re
import time

import pytest

from config import settings as cfg
from config.markets import US
from jobrunner import us_access, wiki
from jobrunner.db import StepRow
from jobrunner.us_access import UsRules
from jobrunner.wiki_roles import ROLES_ENTRY, US_LINE
from tests.jobrunner.us_world import spaced
from workspace.catalog import workspace_paths

FORBIDDEN_US_WORDS = re.compile(
    r"\b(?:NSE|BSE|Nifty|IST|INR|rupees?|AMFI|Bhavcopy|promoters?|DIIs?|FIIs?)\b|₹",
    re.IGNORECASE,
)
FX_ALLOWED_WORDS = re.compile(r"\b(?:INR|rupees?)\b", re.IGNORECASE)
_WIKI_ENTRY_LINK = re.compile(r"/wiki\?entry=([a-z]+:[A-Za-z0-9_.:/-]+)")


@pytest.fixture
def settings(settings, tmp_path):
    root = tmp_path / "notebooks"
    root.mkdir()
    return dataclasses.replace(settings, notebooks_dir=root)


@pytest.fixture(autouse=True)
def isolated_warehouse(monkeypatch, tmp_path):
    monkeypatch.setattr(cfg, "DELTA_WAREHOUSE_PATH", tmp_path / "warehouse")
    monkeypatch.setattr(cfg, "BACKUP_WAREHOUSE_PATH", tmp_path / "warehouse" / "_backup")
    monkeypatch.setattr(cfg, "TABLE_PATHS", {
        key: str(tmp_path / "warehouse" / key) for key in cfg.TABLE_PATHS
    })
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", {
        key: str(tmp_path / "warehouse" / key) for key in cfg.BACKUP_TABLE_PATHS
    })


def _payload(client):
    response = client.get("/api/wiki")
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "private, no-store"
    return response.json()["entries"], response.content


def _by_id(entries):
    return {e["id"]: e for e in entries}


def _all_us_table_keys():
    return {k for k in workspace_paths() if k.startswith("us_") and not k.startswith("us_backup_")}


def test_every_entry_has_valid_market_and_unknown_fails_closed(client_as):
    entries, _ = _payload(client_as("writer"))
    for entry in entries:
        assert entry["market"] in ("in", "us", "both"), entry["id"]
    by_id = _by_id(entries)
    assert by_id["guide:warehouse"]["market"] == "in"
    assert by_id["guide:us-warehouse"]["market"] == "us"
    assert by_id["job:spark_smoke_test"]["market"] == "both"
    assert by_id["notebook:repo/00_verify_pyspark_delta.ipynb"]["market"] == "both"
    assert by_id["table:us_bronze_prices"]["market"] == "us"
    assert by_id["table:bronze_prices"]["market"] == "in"


def test_all_us_tables_sources_jobs_and_models_have_real_entries(client_as):
    entries, _ = _payload(client_as("writer"))
    by_id = _by_id(entries)

    # All 29 active US tables + their 28 backup mirrors
    us_active = _all_us_table_keys()
    assert len(us_active) == 29
    for key in us_active:
        entry = by_id[f"table:{key}"]
        assert entry["market"] == "us", key
        assert entry["summary"] != "Configured Delta table", key
        assert len(entry["summary"]) > 15, key
        assert len(entry["details"]) > 30, key

    # No entry anywhere says "Configured Delta table"
    for entry in entries:
        assert "Configured Delta table" not in entry["text"], entry["id"]

    # US sources
    for sid in ("source:us_sp500", "source:us_yahoo_finance", "source:us_sec_edgar", "source:us_nasdaq_lists",
                "source:us_news_feeds", "source:us_wikimedia", "source:us_company_websites"):
        assert sid in by_id, sid
        assert by_id[sid]["market"] == "us"

    # SEC_CONTACT_EMAIL documented without any example email address
    sec_text = by_id["source:us_sec_edgar"]["summary"] + " " + by_id["source:us_sec_edgar"]["details"]
    assert "SEC_CONTACT_EMAIL" in sec_text
    assert "@" not in sec_text

    # US model pages exist and stand on their own
    for slug in ("us-overview", "us-models", "us-testing"):
        entry = by_id[f"model:{slug}"]
        assert entry["market"] == "us"
        assert entry["kind"] == "model"
        assert len(entry["text"]) > 200
        md = wiki._read_model_markdown(slug)
        for target in _WIKI_ENTRY_LINK.findall(md):
            assert target in by_id, f"broken link {target} in {slug}.md"
            assert by_id[target]["market"] == "us", f"{slug}.md links to non-US {target}"

    testing_md = wiki._read_model_markdown("us-testing")
    assert "dropped out" in testing_md.lower() or "survivorship" in testing_md.lower()
    assert "always up" in testing_md.lower()
    assert "30 december 2026" in testing_md.lower() or "30 dec 2026" in testing_md.lower()
    for val in ("49.0", "51.4", "55.2", "67.0", "1255", "3"):
        assert val in testing_md

    models_md = wiki._read_model_markdown("us-models")
    assert "0.0%" in models_md
    assert "454" in models_md
    assert "502" in models_md


def test_us_wording_rules_and_no_email_addresses(client_as):
    entries, _ = _payload(client_as("writer"))
    fx_entries = {
        "table:us_bronze_fx_rates", "table:us_silver_fx_rates",
        "table:us_backup_bronze_fx_rates", "table:us_backup_silver_fx_rates",
        "job:us_ingest_fx_rates",
    }
    fx_step_title = "US exchange rate USD/INR (yfinance)"
    for entry in entries:
        if entry["market"] != "us":
            continue
        if entry["id"] in fx_entries:
            text = FX_ALLOWED_WORDS.sub("", entry["text"])
        elif entry["id"] == "guide:us-warehouse":
            # Only the conversion paragraph may mention INR/rupees.
            text = FX_ALLOWED_WORDS.sub("", entry["text"])
        elif fx_step_title in entry["text"]:
            # Entries that link to job:us_ingest_fx_rates include its title in their link text.
            text = entry["text"].replace(fx_step_title, "")
        else:
            text = entry["text"]
        match = FORBIDDEN_US_WORDS.search(text)
        assert match is None, f"{entry['id']} contains forbidden Indian word {match.group(0)!r}"
        assert "@" not in entry["text"], entry["id"]


@pytest.mark.parametrize("entry_id, market", [
    ("table:gold_prices", "us"), ("table:US_GOLD_predictions", "us"), ("table:us_gold_new", "us"),
    ("table:bronze_prices", "in"), ("table:backup_bronze_prices", "in"), ("table:operations_tracking_requests", "in"),
    ("job:ingest_prices", "in"), ("job:us_ingest_prices", "us"), ("job:gone", "us"), ("job:spark_smoke_test", "both"),
    ("pipeline:pipeline_daily", "in"), ("pipeline:99", "us"), ("notebook:gone.ipynb", "us"),
    ("source:yahoo_finance", "in"), ("source:us_yahoo_finance", "us"), ("source:new", "us"),
    ("model:overview", "in"), ("model:us-overview", "us"), ("model:new", "us"),
    ("guide:warehouse", "in"), ("guide:new", "us"), ("weird:something", "us"), ("", "us")])
def test_what_cannot_be_placed_counts_as_the_us(entry_id, market):
    assert wiki.entry_market({"id": entry_id}) == market


def test_indian_and_shared_entries_name_nothing_of_the_us(client_as):
    entries, _ = _payload(client_as("writer"))
    named = re.compile(r"(?<![a-z0-9])us_|\^GSPC|S&P 500|SEC EDGAR|New York|(?-i:\bUS\b(?! dollar))", re.IGNORECASE)
    for entry in entries:
        if entry["market"] != "us":
            text = json.dumps(entry)
            if entry["id"] == ROLES_ENTRY:
                text = text.replace(US_LINE, "")  # the one line that names what Reader+ adds
            found = named.search(spaced(text))
            assert found is None, f"{entry['id']} names {found[0]!r}"


def test_country_links_never_cross_and_us_prices_links_to_us_jobs(client_as, db, settings):
    # Add a mixed custom pipeline and a schedule pointing at it: they become "us", Indian targets don't link back.
    mixed_pid = db.save_pipeline(None, "Mixed report", "", [
        StepRow("job", "ingest_prices", {}, 30),
        StepRow("job", "us_ingest_prices", {}, 30),
    ])
    mixed_sid = db.insert_schedule("Mixed daily", f"pipeline:{mixed_pid}", "0 7 * * *", {})

    entries, _ = _payload(client_as("writer"))
    by_id = _by_id(entries)

    assert by_id[f"pipeline:{mixed_pid}"]["market"] == "us"
    assert by_id[f"schedule:{mixed_sid}"]["market"] == "us"

    for entry in entries:
        origin_market = entry["market"]
        for label, links in entry["links"].items():
            for link in links:
                dest_market = by_id[link["id"]]["market"]
                if origin_market in ("in", "both"):
                    assert dest_market != "us", f"{entry['id']} ({origin_market}) links to {link['id']} (us) via {label}"
                elif origin_market == "us":
                    if entry["id"] in (f"pipeline:{mixed_pid}", f"schedule:{mixed_sid}"):
                        continue
                    assert dest_market == "us", f"{entry['id']} (us) links to {link['id']} ({dest_market}) via {label}"

    us_prices = by_id["table:us_bronze_prices"]
    assert [l["id"] for l in us_prices["links"]["Primary producer"]] == ["job:us_ingest_prices"]
    for label, links in us_prices["links"].items():
        for link in links:
            assert not link["id"].startswith("job:ingest_"), f"us_bronze.prices linked to {link['id']} via {label}"

    assert "us_bronze" not in by_id["guide:warehouse"]["text"]
    assert "Us_Bronze" not in by_id["guide:warehouse"]["text"]


def test_notebook_scanner_recognizes_us_tables_without_confusing_india(settings, client_as):
    rel = "us_check.ipynb"
    (settings.notebooks_dir / rel).write_text(json.dumps({
        "cells": [
            {"cell_type": "code", "source": "%%sql\nSELECT * FROM `US_BRONZE`.`PRICES` JOIN us_operations.tracking_requests ON 1=1"},
            {"cell_type": "code", "source": "read_delta_table(f'us_backup.bronze_prices')\nwrite_delta_table(df, TABLE_PATHS['us_gold_stock_features'])"},
        ],
    }), encoding="utf-8")

    entries, _ = _payload(client_as("writer"))
    nb = _by_id(entries)[f"notebook:{rel}"]
    assert nb["market"] == "us"
    reads = {l["id"] for l in nb["links"].get("Reads tables", [])}
    writes = {l["id"] for l in nb["links"].get("Writes tables", [])}
    assert reads == {"table:us_bronze_prices", "table:us_operations_tracking_requests", "table:us_backup_bronze_prices"}
    assert writes == {"table:us_gold_stock_features"}
    assert "table:bronze_prices" not in reads


def test_wiki_country_filter_works_without_js_and_labels_us(client_as):
    c = client_as("writer")
    all_page = c.get("/wiki")
    assert all_page.status_code == 200
    assert 'name="country"' in all_page.text
    assert "All countries" in all_page.text
    assert "United States" in all_page.text

    us_page = c.get("/wiki", params={"country": "us", "kind": "table", "q": "prices"})
    assert us_page.status_code == 200
    assert "us_bronze.prices" in us_page.text
    assert 'country=us' in us_page.text
    assert ">US<" in us_page.text
    # Indian table excluded
    assert ">bronze.prices<" not in us_page.text

    # Unknown country counts as All
    unknown_page = c.get("/wiki", params={"country": "mars", "kind": "guide"})
    assert unknown_page.status_code == 200
    assert "Warehouse and data flow" in unknown_page.text
    assert "US stocks: warehouse and data flow" in unknown_page.text

    # "both" shows under both India and US
    in_jobs = c.get("/wiki", params={"country": "in", "kind": "job"})
    us_jobs = c.get("/wiki", params={"country": "us", "kind": "job"})
    assert "Spark smoke test" in in_jobs.text
    assert "Spark smoke test" in us_jobs.text


def _market_of_notebook(db, settings, source, **extra):
    path = settings.notebooks_dir / "n.ipynb"
    path.write_text(json.dumps({"cells": [{"cell_type": "code", "source": source, **extra}]}), encoding="utf-8")
    return UsRules(db, settings).notebook("n.ipynb")


@pytest.mark.parametrize("source", [
    'spark.table(f"us_{layer}.prices")', 'name = "us_gold.predictions"\nspark.table(name)',
    'spark.read.table("us_gold.predictions")', 'DeltaTable.forName(spark, "us_gold.predictions")',
    'spark.read.format("delta").load("/data/us_gold/predictions")', 'spark.table(\n    "us_gold.predictions")',
    ["%%sql\n", "us_gold.predictions"], "%%sql\nSELECT * FROM gold.predictions a, us_gold.predictions b",
    "%%sql\nSELECT * FROM `US_GOLD`.`PREDICTIONS`", "%%sql\nUSE us_gold", "SELECT * FROM spark_catalog.us_gold.x",
    'os.environ["MARKET"] = "US"', "requests.get('http://localhost/api/stocks?market=us')", "get(market='us')",
    "# reads us_silver.news", '{"market": "US"}', "if market == 'us':", "!python run_pipeline.py --market US",
    'run(["python", "run_pipeline.py", "--market", "US"])', "%env MARKET US"])
def test_a_notebook_that_names_anything_of_the_us_is_a_us_notebook(db, settings, source):
    assert _market_of_notebook(db, settings, source) == "us"


def test_other_notebooks_keep_their_country(db, settings):
    assert _market_of_notebook(db, settings, "spark.table('gold.predictions')") == "in"
    assert _market_of_notebook(db, settings, "status_us_x = 1\nprint('market used')") == "us"  # rather once too often
    assert _market_of_notebook(db, settings, "status_code = 1  # focus_group, market used") == "both"
    for words in ("Emerging market; US rates rose.", "Focus on market US investors know", "The market. US news"):
        assert _market_of_notebook(db, settings, f"# {words}\nspark.table('gold.predictions')") == "in", words
    assert _market_of_notebook(db, settings, "1 + 1", outputs=[{"data": {"text/plain": ["us_gold.x"]}}]) == "us"


def test_a_notebook_that_cannot_be_read_and_what_runs_it_count_as_the_us(client_as, db, settings, monkeypatch):
    (settings.notebooks_dir / "broken.ipynb").write_text("{", encoding="utf-8")
    monkeypatch.setattr(us_access, "NOTEBOOK_SCAN_LIMIT", 200)
    (settings.notebooks_dir / "large.ipynb").write_text(json.dumps({"cells": [], "x": "y" * 300}), encoding="utf-8")
    broken = db.save_pipeline(None, "Broken", "", [StepRow("notebook", "broken.ipynb", {}, 5)])
    gone = db.save_pipeline(None, "Gone", "", [StepRow("notebook", "gone.ipynb", {}, 5)])
    named = db.save_pipeline(None, "Named", "", [StepRow("job", "ingest_prices", {}, 5),
                                                 StepRow("notebook", "us_gone.ipynb", {}, 5)])
    indian = db.save_pipeline(None, "Indian", "", [StepRow("job", "ingest_prices", {}, 5),
                                                   StepRow("notebook", "gone.ipynb", {}, 5)])
    schedules = {target: db.insert_schedule(f"s {target}", target, "0 7 * * *", {})
                 for target in ("us_gone", "gone", "pipeline:99", "notebook:broken.ipynb", "ingest_prices")}
    by_id = _by_id(_payload(client_as("writer"))[0])
    assert by_id["notebook:broken.ipynb"]["market"] == by_id["notebook:large.ipynb"]["market"] == "us"
    assert [by_id[f"pipeline:{p}"]["market"] for p in (broken, gone, named, indian)] == ["us", "us", "us", "in"]
    assert {t: by_id[f"schedule:{s}"]["market"] for t, s in schedules.items()} == {
        "us_gone": "us", "gone": "us", "pipeline:99": "us", "notebook:broken.ipynb": "us", "ingest_prices": "in"}


def test_wiki_api_size_and_speed(client_as):
    client, times = client_as("writer"), []
    for _ in range(3):  # the fastest of three: another program may take the processor for a moment
        started = time.perf_counter()
        entries, raw = _payload(client)
        times.append(time.perf_counter() - started)
    assert len(raw) < 2 * 1024 * 1024, f"/api/wiki is {len(raw)} bytes (limit 2 MB)"
    assert min(times) < 1.0, f"/api/wiki took {min(times):.3f}s"
    assert len(entries) > 200
