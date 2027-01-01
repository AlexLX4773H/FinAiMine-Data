"""Tests for built-in pipeline job markers, run detail pages, step streaming, runs search and search bars."""

import html
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from config.markets import IN
from jobrunner.db import HiddenRuns, RunRow, StepRow, utc_now_iso
from jobrunner.jobs import JOBS, pipeline_steps
from jobrunner.run_steps import format_duration_s, parse_run_steps, read_log_lines, slice_log_lines

TS = "2026-12-31"


def _log_line(time_str: str, level: str, msg: str) -> str:
    return f"{TS} {time_str},100 [{level}] {msg}"


def _write_run(db, settings, run_id: str, job_id: str, status: str = "RUNNING", log_text: str = "", **extra) -> RunRow:
    log_path = settings.logs_dir / f"{run_id}.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(log_text, encoding="utf-8")
    row = RunRow(
        id=run_id,
        job_id=job_id,
        params={},
        status=status,
        trigger=extra.pop("trigger", "manual"),
        queued_at=extra.pop("queued_at", "2026-12-31T08:00:00+00:00"),
        started_at=extra.pop("started_at", "2026-12-31T08:00:05+00:00"),
        finished_at=extra.pop("finished_at", None),
        log_path=str(log_path),
        **extra,
    )
    db.insert_run(row)
    return row


def _step_specs(*ids: str):
    return [JOBS[i] for i in ids]


@pytest.mark.parametrize("prefix", ["", "us_"])
def test_stock_list_step(prefix):
    job = prefix + "update_stock_list"
    steps = pipeline_steps(prefix + "pipeline_daily")
    lines = [_log_line("13:30:00", "INFO", f">>> JOB {job}"),
             _log_line("13:30:01", "INFO", f"<<< JOB {job} done")]
    assert parse_run_steps(lines, steps, "SUCCEEDED").by_id(job).status == "SUCCEEDED"


def test_parse_run_steps_all_states_and_skip_news():
    specs = _step_specs("us_ingest_prices", "us_ingest_intraday", "us_ingest_news", "us_ingest_fundamentals", "us_qa_checks")
    lines = [
        "# run=abc started",
        _log_line("13:30:00", "INFO", ">>> STEP 1: BRONZE"),
        _log_line("13:30:01", "INFO", ">>> JOB us_ingest_prices"),
        _log_line("13:30:02", "INFO", "downloaded 500 tickers"),
        _log_line("13:30:31", "INFO", "<<< JOB us_ingest_prices done"),
        _log_line("13:30:32", "INFO", ">>> JOB us_ingest_intraday"),
        _log_line("13:30:33", "WARNING", "Intraday ingest failed; continuing pipeline."),
        "Traceback (most recent call last): fake line",
        _log_line("13:30:42", "INFO", "<<< JOB us_ingest_intraday failed"),
        _log_line("13:30:43", "INFO", ">>> JOB us_ingest_fundamentals"),
        _log_line("13:30:50", "INFO", "fetching AAPL"),
    ]
    # First log line is 13:30:00 IST (= 08:00:00 UTC); now is 08:01:05 UTC -> 13:31:05 in log clock.
    parsed = parse_run_steps(
        lines,
        specs,
        "RUNNING",
        run_started_at="2026-12-31T08:00:00+00:00",
        now=datetime(2026, 12, 31, 8, 1, 5, tzinfo=timezone.utc),
    )
    assert parsed.has_markers is True
    by_id = {s.id: s for s in parsed.steps}
    assert by_id["us_ingest_prices"].status == "SUCCEEDED"
    assert by_id["us_ingest_prices"].duration_s == 30
    assert slice_log_lines(lines, by_id["us_ingest_prices"]) == lines[2:5]

    assert by_id["us_ingest_intraday"].status == "FAILED"
    assert by_id["us_ingest_intraday"].duration_s == 10
    assert "Intraday ingest failed" in "\n".join(slice_log_lines(lines, by_id["us_ingest_intraday"]))
    assert by_id["us_ingest_intraday"].line_end == 9

    assert by_id["us_ingest_news"].status == "SKIPPED"
    assert by_id["us_ingest_news"].started is False
    assert slice_log_lines(lines, by_id["us_ingest_news"]) == []

    assert by_id["us_ingest_fundamentals"].status == "RUNNING"
    assert by_id["us_ingest_fundamentals"].duration_s == 22  # 13:31:05 - 13:30:43
    assert slice_log_lines(lines, by_id["us_ingest_fundamentals"]) == lines[9:]

    assert by_id["us_qa_checks"].status == "WAITING"
    assert by_id["us_qa_checks"].started is False
    assert by_id["us_qa_checks"].duration_text == "—"


def test_parse_run_steps_last_failure_keeps_trailing_traceback():
    specs = _step_specs("ingest_prices", "transform_silver", "qa_checks")
    lines = [
        _log_line("13:30:01", "INFO", ">>> JOB ingest_prices"),
        _log_line("13:30:05", "INFO", "<<< JOB ingest_prices done"),
        _log_line("13:30:06", "INFO", ">>> JOB transform_silver"),
        _log_line("13:30:09", "INFO", "<<< JOB transform_silver failed"),
        "Traceback (most recent call last):",
        "RuntimeError: boom",
    ]
    parsed = parse_run_steps(lines, specs, "FAILED")
    silver = parsed.by_id("transform_silver")
    assert silver.status == "FAILED"
    assert slice_log_lines(lines, silver) == lines[2:]
    assert parsed.by_id("qa_checks").status == "SKIPPED"


@pytest.mark.parametrize("end_status", ["FAILED", "CANCELLED", "TIMED_OUT"])
def test_parse_run_steps_unclosed_job_takes_run_status(end_status):
    specs = _step_specs("ingest_prices", "transform_silver", "qa_checks")
    lines = [
        _log_line("13:30:00", "INFO", ">>> JOB ingest_prices"),
        _log_line("13:30:10", "INFO", "<<< JOB ingest_prices done"),
        _log_line("13:30:11", "INFO", ">>> JOB transform_silver"),
        _log_line("13:30:20", "INFO", "halfway through"),
    ]
    parsed = parse_run_steps(
        lines,
        specs,
        end_status,
        run_started_at="2026-12-31T08:00:00+00:00",
        run_finished_at="2026-12-31T08:00:41+00:00",
    )
    silver = parsed.by_id("transform_silver")
    assert silver.status == end_status
    assert silver.duration_s == 30
    assert slice_log_lines(lines, silver) == lines[2:]
    assert parsed.by_id("qa_checks").status == "SKIPPED"


def test_parse_run_steps_ignores_fake_markers_and_other_pipeline_ids():
    specs = _step_specs("ingest_prices", "qa_checks")
    lines = [
        _log_line("13:30:00", "INFO", "headline: >>> JOB qa_checks"),
        _log_line("13:30:01", "INFO", ">>> JOB qa_checks extra"),
        _log_line("13:30:02", "INFO", ">>> JOB us_ingest_prices"),
        _log_line("13:30:03", "INFO", "<<< JOB us_ingest_prices done"),
        ">>> JOB qa_checks",
        _log_line("13:30:04", "INFO", ">>> JOB ingest_prices"),
        _log_line("13:30:05", "WARNING", ">>> JOB qa_checks"),
        _log_line("13:30:06", "INFO", "<<< JOB ingest_prices done"),
        _log_line("13:30:07", "INFO", "after last job"),
    ]
    parsed = parse_run_steps(lines, specs, "SUCCEEDED")
    assert parsed.has_markers is True
    assert parsed.by_id("ingest_prices").status == "SUCCEEDED"
    assert slice_log_lines(lines, parsed.by_id("ingest_prices")) == lines[5:8]
    assert parsed.by_id("qa_checks").status == "SKIPPED"


def test_parse_run_steps_no_markers_empty_and_missing(tmp_path):
    specs = _step_specs("ingest_prices", "qa_checks")
    empty = parse_run_steps(b"", specs, "QUEUED")
    assert empty.has_markers is False
    assert [s.status for s in empty.steps] == ["WAITING", "WAITING"]

    old = parse_run_steps([_log_line("13:30:00", "INFO", "old run without markers")], specs, "SUCCEEDED")
    assert old.has_markers is False
    assert [s.status for s in old.steps] == ["SKIPPED", "SKIPPED"]

    assert read_log_lines(tmp_path / "missing.log") == []
    assert format_duration_s(3665) == "1h 01m"
    assert format_duration_s(125) == "2m 05s"
    assert format_duration_s(9) == "9s"
    assert format_duration_s(None) == "—"


def test_builtin_pipeline_run_pages_and_step_views(logged_in, db, settings):
    log = "\n".join([
        _log_line("13:30:00", "INFO", ">>> STEP 1: BRONZE"),
        _log_line("13:30:01", "INFO", ">>> JOB us_ingest_prices"),
        _log_line("13:30:02", "INFO", "prices ok"),
        _log_line("13:30:11", "INFO", "<<< JOB us_ingest_prices done"),
        _log_line("13:30:12", "INFO", ">>> JOB us_ingest_intraday"),
        _log_line("13:30:13", "WARNING", "Intraday ingest failed; continuing pipeline."),
        _log_line("13:30:15", "INFO", "<<< JOB us_ingest_intraday failed"),
        _log_line("13:30:16", "INFO", ">>> JOB us_ingest_news"),
        _log_line("13:30:18", "INFO", "fetching headlines"),
    ]) + "\n"
    _write_run(db, settings, "run_us_live", "us_pipeline_daily", "RUNNING", log)

    page = logged_in.get("/runs/run_us_live")
    assert page.status_code == 200
    body = page.text
    assert '<th>Job</th><th class="step-about">What it does</th><th>Status</th>' in body
    assert 'class="is-running" aria-current="true"' in body
    assert 'id="step-link-us_ingest_prices" href="/runs/run_us_live?step=us_ingest_prices"' in body
    assert 'id="step-link-us_ingest_news" href="/runs/run_us_live?step=us_ingest_news"' in body
    assert 'href="/runs/run_us_live?step=us_qa_checks"' not in body
    assert 'hx-get="/runs/run_us_live/partials/steps"' in body
    assert 'hx-get="/runs/run_us_live/partials/header"' in body

    full_tab = logged_in.get("/runs/run_us_live?tab=log").text
    assert 'data-stream="/runs/run_us_live/stream"' in full_tab

    # Finished step of an active run: full lines, no streaming.
    done_step = logged_in.get("/runs/run_us_live?step=us_ingest_prices").text
    assert "← US full pipeline (incremental)" in done_step
    assert "Job 1 of 13" in done_step
    assert "Full log" in done_step
    assert "prices ok" in done_step
    assert "data-stream=" not in done_step

    # Running step of an active run: streams its own log and refreshes its own header.
    live_step = logged_in.get("/runs/run_us_live?step=us_ingest_news").text
    assert "Job 3 of 13" in live_step
    assert 'data-stream="/runs/run_us_live/stream?step=us_ingest_news"' in live_step
    assert 'data-header="/runs/run_us_live/partials/header?step=us_ingest_news"' in live_step

    # Partials endpoint works for built-in pipelines.
    partial = logged_in.get("/runs/run_us_live/partials/steps")
    assert partial.status_code == 200
    assert "us_ingest_news" in partial.text

    # Queued run: all jobs waiting, no links.
    _write_run(db, settings, "run_us_q", "us_pipeline_daily", "QUEUED", "", started_at=None)
    queued = logged_in.get("/runs/run_us_q").text
    assert "Waiting" in queued
    assert 'href="/runs/run_us_q?step=' not in queued

    # Old finished run without markers: shows muted note + full log.
    _write_run(db, settings, "run_in_old", "pipeline_daily", "SUCCEEDED", "legacy log line\n")
    old_page = logged_in.get("/runs/run_in_old").text
    assert "The jobs inside this run weren't recorded." in html.unescape(old_page)
    assert "legacy log line" in old_page

    # 404 cases for invalid step parameters.
    _write_run(db, settings, "run_single", "qa_checks", "SUCCEEDED", "ok\n")
    for url in (
        "/runs/run_us_live?step=unknown_job",
        "/runs/run_us_live/partials/header?step=unknown_job",
        "/runs/run_us_live/stream?step=unknown_job",
        "/runs/run_single?step=qa_checks",
        "/runs/run_single/partials/header?step=qa_checks",
        "/runs/run_single/stream?step=qa_checks",
        "/runs/run_single/partials/steps",
    ):
        assert logged_in.get(url).status_code == 404, url

    # Pipeline view page copy matches the new behavior.
    pv = logged_in.get("/pipelines/builtin/pipeline_daily").text
    assert "All steps share one run and one log" not in pv


def test_step_stream_stops_at_end_of_job(logged_in, fake_queue, db, settings):
    _write_run(db, settings, "run_stream_p", "us_pipeline_daily", "RUNNING", "")
    fake_queue.lines = [
        _log_line("13:30:01", "INFO", ">>> JOB us_ingest_prices"),
        _log_line("13:30:02", "INFO", "price line"),
        _log_line("13:30:05", "INFO", "<<< JOB us_ingest_prices done"),
        _log_line("13:30:06", "INFO", ">>> JOB us_ingest_intraday"),
        _log_line("13:30:07", "INFO", "intraday line"),
    ]
    body = logged_in.get("/runs/run_stream_p/stream?step=us_ingest_prices").text
    assert "price line" in body
    assert "<<< JOB us_ingest_prices done" in body
    assert "intraday line" not in body
    assert "event: done" in body


def test_step_stream_of_a_failed_job_goes_on_to_its_traceback(logged_in, fake_queue, db, settings):
    _write_run(db, settings, "run_stream_f", "us_pipeline_daily", "RUNNING", "")
    failed = [
        _log_line("13:30:01", "INFO", ">>> JOB us_transform_gold"),
        _log_line("13:30:05", "INFO", "<<< JOB us_transform_gold failed"),
        "RuntimeError: no prices",
    ]
    fake_queue.lines = failed  # the job stopped the pipeline
    assert "RuntimeError: no prices" in logged_in.get("/runs/run_stream_f/stream?step=us_transform_gold").text
    fake_queue.lines = failed[:2] + [_log_line("13:30:06", "INFO", ">>> JOB us_score_predictions"), "next job"]
    body = logged_in.get("/runs/run_stream_f/stream?step=us_transform_gold").text
    assert "us_transform_gold failed" in body and "us_score_predictions" not in body and "next job" not in body


def test_custom_pipeline_run_has_jobs_and_full_log_tabs(logged_in, db, settings):
    spec = {"pipeline_id": 1, "name": "Daily mine", "steps": [
        {"kind": "job", "target": "ingest_prices", "params": {}, "timeout_min": 30, "title": "Prices (yfinance)"},
        {"kind": "job", "target": "qa_checks", "params": {}, "timeout_min": 10, "title": "Data quality checks"},
    ]}
    _write_run(db, settings, "p_custom", "pipeline:1", "SUCCEEDED", "parent log line\n", spec=spec)
    _write_run(db, settings, "p_child_1", "ingest_prices", "SUCCEEDED", "child 1\n",
               parent_run_id="p_custom", step_index=0)
    page = logged_in.get("/runs/p_custom").text
    assert ">Jobs<" in page and ">Full log<" in page
    assert '<th>Job</th><th class="step-about">What it does</th><th>Status</th>' in page
    assert 'href="/runs/p_child_1"' in page
    log_tab = logged_in.get("/runs/p_custom?tab=log").text
    assert "parent log line" in log_tab
    assert logged_in.get("/runs/p_custom?step=ingest_prices").status_code == 404


def test_list_runs_search_escaping_titles_and_pagination(db, settings):
    pid = db.save_pipeline(None, "Renamed Alpha", "", [StepRow("job", "qa_checks", {}, 10.0)])
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    _write_run(db, settings, "r_job", "ingest_prices", "SUCCEEDED", "",
               queued_at=(base + timedelta(minutes=1)).isoformat(), started_by="alice")
    _write_run(db, settings, "r_pipe", f"pipeline:{pid}", "SUCCEEDED", "",
               queued_at=(base + timedelta(minutes=2)).isoformat(), started_by="bob",
               spec={"pipeline_id": pid, "name": "Original 100%_Name", "steps": []})
    _write_run(db, settings, "r_nb", "notebook:Research/wild_100%_check.ipynb", "FAILED", "",
               queued_at=(base + timedelta(minutes=3)).isoformat(), trigger="schedule")
    _write_run(db, settings, "r_us", "us_ingest_prices", "SUCCEEDED", "",
               queued_at=(base + timedelta(minutes=4)).isoformat(), started_by="alice")

    titles = {spec.id: spec.title for spec in JOBS.values()}
    assert [r.id for r in db.list_runs(q="yfinance alice", job_titles=titles)] == ["r_us", "r_job"]
    assert [r.id for r in db.list_runs(q="renamed", job_titles=titles)] == ["r_pipe"]
    assert [r.id for r in db.list_runs(q="original", job_titles=titles)] == ["r_pipe"]
    assert [r.id for r in db.list_runs(q="100%_", job_titles=titles)] == ["r_nb", "r_pipe"]
    # Escaped % and _ must not act as wildcards.
    assert db.list_runs(q="original 100_x", job_titles=titles) == []
    assert [r.id for r in db.list_runs(q="schedule wild", job_titles=titles)] == ["r_nb"]

    # Combined with hidden runs: US run excluded before offset/limit.
    hidden = HiddenRuns(["us_ingest_prices"], lambda r: False)
    page1 = db.list_runs(q="alice", hidden=hidden, limit=1, offset=0, job_titles=titles)
    assert [r.id for r in page1] == ["r_job"]
    assert db.list_runs(q="alice", hidden=hidden, limit=1, offset=1, job_titles=titles) == []

    # Query length capped at 200 characters.
    assert db.list_runs(q="x" * 250, job_titles=titles) == []


def test_runs_page_search_ui_and_pager_links(logged_in, db, settings):
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    for idx in range(55):
        _write_run(db, settings, f"run_pg_{idx:02d}", "qa_checks", "SUCCEEDED", "",
                   queued_at=(base + timedelta(minutes=idx)).isoformat(), started_by="alice")
    page1 = logged_in.get("/runs", params={"q": "alice", "status": "SUCCEEDED"})
    assert page1.status_code == 200
    assert 'name="q"' in page1.text
    assert 'placeholder="Job, run id or person"' in page1.text
    assert "q=alice" in page1.text and "page=2" in page1.text

    empty = html.unescape(logged_in.get("/runs", params={"q": "no_such_xyz"}).text)
    assert "No runs match “no_such_xyz”." in empty
    assert "No runs yet." not in empty


def test_every_client_search_page_has_search_field(logged_in, db, settings):
    settings.notebooks_dir.mkdir(parents=True, exist_ok=True)
    now_iso = utc_now_iso()
    db.tracking(IN).upsert_tracking_request(
        "admin", "TCS.NS", "Tata Consultancy Services", "NSE", "EQUITY",
        now_iso, False, None, now_iso, from_env=True,
    )
    pages = [
        ("/", "jobs"),
        ("/pipelines", "pipelines"),
        ("/schedules", "schedules"),
        ("/users", "users"),
        ("/tracking-requests", "tracking"),
        ("/notebooks", "notebooks"),
        ("/storage/notebooks", "storage"),
        ("/tables", "tables"),
        ("/config?tab=state", "config-state"),
    ]
    for url, group in pages:
        body = logged_in.get(url).text
        assert f'data-search-for="{group}"' in body, url
        assert f'id="search-{group}" type="search"' in body, url
        assert f'data-filter-list="{group}"' in body, url

    # Warehouse files and SQL editor no longer have a search bar.
    for url in ("/storage/warehouse", "/sql"):
        body = logged_in.get(url).text
        assert "data-search-for=" not in body, url
        assert "data-filter-list=" not in body, url

    # Users search must not cover the API tokens table.
    users_html = logged_in.get("/users").text
    assert users_html.count('data-filter-list="users"') >= 1
    api_idx = users_html.index('id="api-tokens"')
    assert 'data-filter-list="users"' not in users_html[api_idx:]

    # Notebook files search placeholder mentions the open folder.
    assert "in this folder" in logged_in.get("/storage/notebooks").text
