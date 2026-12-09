"""Storage location pages (/storage/warehouse and /storage/notebooks) and table sorting attributes."""

import dataclasses
import json
from pathlib import Path

import pandas as pd
import pytest
from deltalake import write_deltalake

from jobrunner import notebooks as nbs
from jobrunner.config import load_settings
from jobrunner.sql_engine import QueryResult
from jobrunner.storage import StorageError, list_directory, resolve_storage_path


def test_resolve_storage_path_blocks_traversal_and_symlinks(tmp_path):
    root = tmp_path / "wh"
    (root / "bronze" / "prices" / "_delta_log").mkdir(parents=True)
    (root / ".hidden").mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()

    assert resolve_storage_path(root, "") == root.resolve()
    assert resolve_storage_path(root, "bronze/prices/_delta_log") == (root / "bronze" / "prices" / "_delta_log").resolve()

    for bad in ("..", "bronze/../outside", ".hidden", "a\\b", "C:x", "missing"):
        with pytest.raises(StorageError):
            resolve_storage_path(root, bad)


def test_list_directory_shows_delta_log_and_parquet_files(tmp_path):
    root = tmp_path / "wh"
    tbl = root / "bronze" / "prices"
    (tbl / "_delta_log").mkdir(parents=True)
    (tbl / "_delta_log" / "00000000000000000000.json").write_text("{}", encoding="utf-8")
    (tbl / "part-000.parquet").write_bytes(b"PAR1")
    (tbl / ".tmp").write_text("ignore", encoding="utf-8")

    listing = list_directory(root, "bronze/prices", root_label="delta_warehouse",
                             table_paths={"bronze_prices": str(tbl)})
    names = [e.name for e in listing.entries]
    assert names == ["_delta_log", "part-000.parquet"]
    assert listing.entries[0].kind == "Delta log"
    assert listing.entries[1].kind == "Parquet"
    assert [b.label for b in listing.breadcrumbs] == ["delta_warehouse", "bronze", "prices"]


def test_storage_warehouse_and_notebooks_pages(logged_in, settings, monkeypatch, tmp_path):
    import config.settings as cfg

    wh = tmp_path / "wh"
    nb = tmp_path / "nb"
    prices = wh / "bronze" / "prices"
    write_deltalake(str(prices), pd.DataFrame({"ticker": ["TCS.NS"], "close": [4000.0]}))
    (nb / "Research").mkdir(parents=True)
    (nb / "Research" / "alpha.ipynb").write_text(json.dumps(nbs.new_notebook_json("alpha")), encoding="utf-8")

    monkeypatch.setattr(cfg, "DELTA_WAREHOUSE_PATH", wh)
    monkeypatch.setattr(cfg, "TABLE_PATHS", {"bronze_prices": str(prices)})
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", {})

    custom = dataclasses.replace(
        settings,
        notebooks_dir=nb,
        host_warehouse_dir="/DATA/FinAiMine/delta_warehouse",
        host_notebooks_dir="/DATA/FinAiMine/notebooks",
        warehouse_files_url="http://192.168.1.50/files/wh",
        notebooks_files_url="http://192.168.1.50/files/nb",
        server_host="192.168.1.50",
    )
    from jobrunner.main import create_app
    from fastapi.testclient import TestClient

    app = create_app(custom, db=logged_in.app.state.users._db if hasattr(logged_in.app.state.users, "_db") else None,
                     start_background=False)
    # Reuse logged_in's settings replacement via monkeypatch on settings isn't needed if we inspect default page:
    page = logged_in.get("/storage/warehouse?path=bronze").text
    assert 'data-copy="#storage-host-path"' in page
    assert "prices/" in page and "SELECT%20%2A%20FROM%20bronze.prices" in page
    assert "data-sortable" in page

    assert logged_in.get("/storage/warehouse?path=../etc").status_code == 404
    assert logged_in.get("/storage/notebooks?path=../etc").status_code == 404


def test_storage_notebooks_lists_and_links_export(client_as, settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    (nb / "demo.ipynb").write_text(json.dumps(nbs.new_notebook_json("demo")), encoding="utf-8")
    # Point existing app settings notebooks_dir directly via test fixture override isn't possible after app creation,
    # so build an app with custom settings:
    from fastapi.testclient import TestClient
    from jobrunner.db import Db
    from jobrunner.main import create_app
    from tests.jobrunner.conftest import FakeQueue, FakeScheduler, FakeSqlEngine, _login

    custom = dataclasses.replace(
        settings,
        notebooks_dir=nb,
        host_notebooks_dir="C:/FinAiMine/notebooks",
        notebooks_files_url="http://localhost:8080/files",
    )
    db = Db(tmp_path / "s.db")
    db.init()
    app = create_app(custom, queue=FakeQueue(), scheduler=FakeScheduler(), db=db, sql_engine=FakeSqlEngine(),
                     start_background=False)
    c = TestClient(app)
    _login(c)
    page = c.get("/storage/notebooks").text
    assert "C:/FinAiMine/notebooks" in page
    assert "http://localhost:8080/files" in page
    assert "demo.ipynb" in page and "/notebooks/export?path=demo.ipynb" in page


def test_load_settings_validates_external_file_urls():
    base = {
        "JOBRUNNER_PASSWORD": "test-password-123",
        "JOBRUNNER_SECRET_KEY": "s" * 40,
        "FINAIMINE_WAREHOUSE_DIR": "/DATA/wh",
        "FINAIMINE_NOTEBOOKS_DIR": "/DATA/nb",
        "FINAIMINE_CONFIG_DIR": " /DATA/cfg ",
        "JOBRUNNER_WAREHOUSE_FILES_URL": "https://files.example.com/wh",
    }
    s = load_settings(base)
    assert (s.host_warehouse_dir, s.host_notebooks_dir, s.host_config_dir) == ("/DATA/wh", "/DATA/nb", "/DATA/cfg")
    assert s.warehouse_files_url == "https://files.example.com/wh"

    with pytest.raises(ValueError, match="JOBRUNNER_WAREHOUSE_FILES_URL"):
        load_settings({**base, "JOBRUNNER_WAREHOUSE_FILES_URL": "javascript:alert(1)"})


def test_tables_and_sql_results_have_sort_attributes(logged_in, fake_sql, monkeypatch, tmp_path):
    import config.settings as cfg

    p = tmp_path / "prices"
    write_deltalake(str(p), pd.DataFrame({"ticker": ["TCS.NS"], "close": [4000.0]}))
    monkeypatch.setattr(cfg, "TABLE_PATHS", {"bronze_prices": str(p)})
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", {})

    assert "data-sortable" in logged_in.get("/tables").text
    assert "data-sortable" in logged_in.get("/tables/bronze_prices/preview").text
    assert "data-sortable" in logged_in.get("/tables/bronze_prices/schema").text
    assert "data-sortable" in logged_in.get("/tables/bronze_prices/history").text
    assert "data-sortable" in logged_in.get("/runs").text
    assert "data-sortable" in logged_in.get("/schedules").text
    assert "data-sortable" in logged_in.get("/pipelines").text
    assert "data-sortable" in logged_in.get("/users").text

    fake_sql.results["q1"] = QueryResult(
        id="q1", sql="SELECT 1", status="done", started_at="2026-12-06T10:00:00+00:00",
        duration_ms=100, columns=["n"], types=["bigint"], rows=[["42"], [None]],
    )
    res_html = logged_in.get("/sql/results/q1").text
    assert "data-sortable" in res_html
    assert 'data-col-type="bigint"' in res_html
    assert 'data-sort-null="1"' in res_html


def test_tables_page_contains_preview_and_action_buttons(logged_in, monkeypatch, tmp_path):
    import config.settings as cfg

    p = tmp_path / "prices"
    write_deltalake(str(p), pd.DataFrame({"ticker": ["TCS.NS"], "close": [4000.0]}))
    monkeypatch.setattr(cfg, "TABLE_PATHS", {"bronze_prices": str(p)})
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", {})

    page = logged_in.get("/tables").text
    assert 'class="table-scroll"' in page
    assert 'class="table tables-table"' in page
    assert "<colgroup>" in page
    assert 'class="tables-actions"' in page
    assert 'class="actions-col nowrap"' not in page

    css = Path("jobrunner/static/theme.css").read_text(encoding="utf-8")
    assert ".tables-table { table-layout: fixed;" in css
    assert ".preview-scroll { overflow: auto;" in css
    assert ".preview-scroll th { position: sticky;" in css
