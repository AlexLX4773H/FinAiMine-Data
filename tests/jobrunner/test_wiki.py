import dataclasses
import json
import re

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from config import settings as cfg
from jobrunner.db import StepRow
from jobrunner.ui_session import SESSION_SCOPE_HEADER
from workspace.catalog import workspace_paths


@pytest.fixture
def settings(settings, tmp_path):
    root = tmp_path / "notebooks"
    root.mkdir()
    return dataclasses.replace(settings, notebooks_dir=root)


@pytest.fixture(autouse=True)
def isolated_warehouse(monkeypatch, tmp_path):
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
    return {entry["id"]: entry for entry in response.json()["entries"]}


def _ids(entry, label):
    return [link["id"] for link in entry["links"][label]]


def test_wiki_requires_reader_sessions(client, client_as):
    assert client.get("/wiki", follow_redirects=False).status_code == 303
    assert client.get("/api/wiki", headers={"Authorization": "Bearer invalid"}).status_code == 401
    reader = client_as("reader")
    assert reader.get("/api/wiki", headers={SESSION_SCOPE_HEADER: "ui"}).status_code == 401
    assert reader.get("/api/wiki", headers={SESSION_SCOPE_HEADER: "workspace"}).status_code == 200
    assert "guide:warehouse" in _payload(reader)


def test_ui_session_can_load_wiki_metadata_without_workspace_cookie(client, settings):
    ui = {SESSION_SCOPE_HEADER: "ui"}
    form = client.get("/ui/login")
    csrf = re.search(r'name="csrf-token" content="([^"]+)"', form.text).group(1)
    response = client.post("/ui/login", data={
        "username": settings.username, "password": settings.password, "csrf_token": csrf,
    }, follow_redirects=False)
    assert response.status_code == 303
    assert client.get("/api/wiki", headers=ui).status_code == 200
    assert client.get("/api/wiki", headers={SESSION_SCOPE_HEADER: "workspace"}).status_code == 401


def test_wiki_has_explicit_flow_and_uses_live_schema(client_as):
    write_deltalake(cfg.TABLE_PATHS["gold_stock_features"], pa.table({"custom_beta": [1.0]}))
    client = client_as("writer")
    entries = _payload(client)
    assert {entry["key"] for entry in entries.values() if entry["kind"] == "table"} == set(workspace_paths())
    assert {entry["key"] for entry in _payload(client_as("reader")).values() if entry["kind"] == "table"} == {
        key for key in workspace_paths() if not key.startswith("us_")}
    for prefix in ("", "us_"):
        stocks = entries[f"table:{prefix}operations_stocks"]
        assert "config/indexes.py" in stocks["details"]
        assert f"job:{prefix}update_stock_list" in _ids(stocks, "Written by")
        assert f"job:{prefix}backup_operations_tables" in _ids(stocks, "Read by")
    features = entries["table:gold_stock_features"]
    assert features["schema_status"] == "Live Delta schema"
    assert [(c["name"], c["type"]) for c in features["columns"]] == [("custom_beta", "DOUBLE")]
    assert "table:silver_prices" in _ids(features, "Upstream tables")
    assert "table:gold_predictions" in _ids(features, "Downstream tables")
    assert "job:train_models" in _ids(features, "Read by")
    assert "job:train_models" in _ids(entries["table:bronze_prices"], "Indirect downstream workflows")
    assert "pipeline:pipeline_daily" not in _ids(entries["table:gold_predictions"], "Written by")
    assert "pipeline:pipeline_train" in _ids(entries["table:gold_predictions"], "Written by")
    page = client.get(features["href"])
    assert page.status_code == 200
    assert 'id="wiki-title">gold.stock_features' in page.text
    assert "custom_beta" in page.text
    assert "gold_predictions" in client.get("/wiki", params={"q": "implied_close", "kind": "table"}).text
    assert "No entries found" in client.get("/wiki", params={"q": "fictitious-column"}).text


def test_wiki_derives_current_workflows_without_exposing_notebook_content(settings, db, client_as):
    rel = "Market map.ipynb"
    (settings.notebooks_dir / rel).write_text(json.dumps({
        "cells": [
            {"cell_type": "markdown", "source": "PRIVATE_MARKDOWN"},
            {"cell_type": "code", "source": ["%%sql\n", "SELECT * FROM gold.stock_features\n", "-- PRIVATE_CODE"],
             "outputs": [{"text": "PRIVATE_OUTPUT"}]},
            {"cell_type": "code", "source": "frame.write.saveAsTable('gold.portfolio_summary')"},
        ],
        "metadata": {"secret": "PRIVATE_METADATA"},
    }), encoding="utf-8")
    pid = db.save_pipeline(None, "Custom market report", "PRIVATE_DESCRIPTION", [
        StepRow("job", "transform_gold", {"unpublished": "PRIVATE_PARAM"}, 30),
        StepRow("notebook", rel, {}, 60),
        StepRow("notebook", rel, {}, 60),
        StepRow("notebook", "Deleted.ipynb", {}, 60),
    ])
    sid = db.insert_schedule("Weekend report", f"pipeline:{pid}", "0 9 * * sat", {"secret": "PRIVATE_SCHEDULE"})

    client = client_as("reader")
    entries = _payload(client)
    notebook = entries[f"notebook:{rel}"]
    assert _ids(notebook, "Reads tables") == ["table:gold_stock_features"]
    assert _ids(notebook, "Writes tables") == ["table:gold_portfolio_summary"]
    assert _ids(notebook, "Used by pipelines") == [f"pipeline:{pid}"]
    pipeline = entries[f"pipeline:{pid}"]
    assert [step["title"] for step in pipeline["steps"]][1:] == [notebook["title"], notebook["title"], "Unavailable target"]
    schedule = entries[f"schedule:{sid}"]
    assert "table:gold_stock_features" in _ids(schedule, "Reads tables")
    assert f"schedule:{sid}" in _ids(entries["table:gold_portfolio_summary"], "Written by")
    assert "PRIVATE_" not in json.dumps(entries)
    assert "PRIVATE_" not in client.get(notebook["href"]).text
    db.update_schedule(sid, enabled=False)
    assert not _payload(client)[f"schedule:{sid}"]["enabled"]


def test_wiki_documents_daily_and_intraday_finality_rules(client_as):
    entries = _payload(client_as("reader"))
    daily = entries["table:bronze_prices"]["details"]
    assert "15:45 IST" in daily
    intraday = entries["table:bronze_prices_intraday"]["details"]
    assert "loaded once and not fetched again" in intraday
    assert "cut short" in intraday
    assert "share split" in intraday
    assert "when the market is closed" in intraday.lower()
    assert "lacks" in intraday


def test_wiki_documents_dashboard_controls_and_portfolio_figures(client_as):
    entries = _payload(client_as("reader"))
    guide = entries["guide:warehouse"]["details"]
    assert "Markets and My Portfolio" in guide
    assert "minimised" in guide
    assert "arrow at a tile's top right" in guide
    assert "remembered" in guide
    assert "Price change" in guide
    assert "My profit or loss" in guide
    assert "buy price" in guide
    assert "Invested" in guide
    assert "both a price and a known cost" in guide
    assert "90%" in guide
    assert "20" in guide
    assert "same way" in guide
    # Guide stays generic and free of personal figures.
    assert "₹" not in guide

    # Warehouse snapshot table stays separate from personal portfolio valuation.
    snapshot = entries["table:gold_portfolio_summary"]["details"]
    assert "My profit or loss" not in snapshot
    assert "buy price" not in snapshot
    assert "Invested" not in snapshot


def test_wiki_documents_prediction_concentration_and_limits(client_as):
    entries = _payload(client_as("reader"))
    guesses = entries["table:gold_prediction_guesses"]["details"]
    assert "pooled-gb" in guesses
    assert "measures shared by the whole market" in guesses
    assert "nearly every stock the same direction" in guesses
    assert "does not guarantee a mix of up and down guesses" in guesses

    backtests = entries["table:gold_prediction_backtests"]["details"]
    assert "measures shared by the whole market" in backtests
    assert "does not guarantee a mix of up and down guesses" in backtests
    assert "Direction accuracy measures how often the sign was right" in backtests
    assert "pick which stocks will perform best" in backtests
