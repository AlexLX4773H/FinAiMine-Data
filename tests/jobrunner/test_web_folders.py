"""Sidebar sections, collapsible job and table folders, and the Pipelines tab (NEW_PLAN_04 Task 1)."""

import pandas as pd
from deltalake import write_deltalake

from jobrunner import workspace_view
from jobrunner.db import RunRow
from jobrunner.tables import fmt_size, table_infos


def _last_run(db, settings, run_id, job_id, status):
    db.insert_run(RunRow(id=run_id, job_id=job_id, params={}, status=status, trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / f"{run_id}.log")))


def test_jobs_page_has_no_pipelines_group(logged_in):
    page = logged_in.get("/").text
    assert "Prices (yfinance)" in page and "Full pipeline (incremental)" not in page


def test_pipelines_page_lists_builtin_pipelines(logged_in):
    page = logged_in.get("/pipelines").text
    for title in ("Full pipeline (incremental)", "Full pipeline + train models", "Backfill (configured years)"):
        assert title in page


def test_job_groups_render_as_closed_folders(logged_in):
    page = logged_in.get("/").text
    for slug in ("ingest", "transform", "model", "checks", "maintenance", "schema", "backup"):
        assert f'data-folder="jobs:{slug}"' in page
    assert page.count('class="folder-toggle" aria-expanded="false"') == 14  # India's seven, then the US ones


def test_folder_summary_counts_running_and_failed(logged_in, db, settings):
    _last_run(db, settings, "r1", "ingest_prices", "RUNNING")
    _last_run(db, settings, "r2", "ingest_news", "FAILED")
    assert "11 jobs · ⟳ 1 running · ✗ 1 failed" in logged_in.get("/").text


def test_jobs_partial_renders_whole_table_for_polling(logged_in):
    body = logged_in.get("/partials/jobs").text
    assert body.lstrip().startswith("<thead") and 'data-folder="jobs:checks"' in body


def test_run_from_pipelines_page_returns_pipeline_table(logged_in):
    r = logged_in.post("/jobs/pipeline_daily/run?view=pipelines",
                       headers={"X-CSRF-Token": logged_in.csrf, "HX-Request": "true", "HX-Target": "job-table"})
    assert r.status_code == 200 and "Backfill (configured years)" in r.text and "Prices (yfinance)" not in r.text


def test_tables_page_groups_tables_by_layer(logged_in):
    page = logged_in.get("/tables").text
    for layer, count in (("bronze", 11), ("silver", 10), ("gold", 7), ("backup", 29)):
        assert f'data-folder="tables:{layer}"' in page and f"{count} tables" in page


def test_tables_page_shows_the_size_of_each_layer(logged_in, tmp_path, monkeypatch):
    path = str(tmp_path / "t")
    write_deltalake(path, pd.DataFrame({"a": range(50_000)}))
    monkeypatch.setattr(workspace_view, "workspace_paths",
                        lambda: {"bronze_prices": path, "bronze_news": path, "silver_prices": str(tmp_path / "no")})
    size = table_infos({"t": path})[0].size_mb
    page = logged_in.get("/tables").text
    assert size > 0 and f"2 tables · {fmt_size(size * 2)} · newest change" in page
    assert "1 table · none created yet</span>" in page
    assert f"All tables together: {fmt_size(size * 2)}" in page


def test_sidebar_has_sections(logged_in):
    page = logged_in.get("/").text
    for label in ("Workspace", "Data", "Workflows", "Compute"):
        assert f'<div class="nav-label">{label}</div>' in page
    assert 'href="/pipelines"' in page
    assert 'href="/storage/warehouse"' in page and 'href="/storage/notebooks"' in page


def test_reset_state_options_offer_the_windowed_sources(logged_in):
    page = logged_in.get("/").text
    assert '<select name="source"' in page
    for source in ("prices", "bhavcopy", "mutual_funds"):
        assert f'<option value="{source}">' in page
    assert 'name="keys"' in page
