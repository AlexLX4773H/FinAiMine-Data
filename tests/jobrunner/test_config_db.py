from pathlib import Path

import pytest

from jobrunner.config import load_settings
from jobrunner.db import RunRow


def _run(rid, status="QUEUED", queued_at="2026-12-02T13:30:00+00:00", job_id="qa_checks"):
    return RunRow(id=rid, job_id=job_id, params={}, status=status, trigger="manual",
                  queued_at=queued_at, log_path=f"/x/{rid}.log")


def test_load_settings_requires_long_password():
    with pytest.raises(ValueError, match="JOBRUNNER_PASSWORD") as err:
        load_settings({"JOBRUNNER_PASSWORD": "short", "JOBRUNNER_SECRET_KEY": "k" * 40})
    assert "short" not in str(err.value)


def test_load_settings_requires_long_secret():
    with pytest.raises(ValueError, match="JOBRUNNER_SECRET_KEY"):
        load_settings({"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 31})


def test_load_settings_defaults_and_paths():
    s = load_settings({"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 32})
    assert s.db_path == Path("/data/state/jobrunner.db")
    assert s.lock_path == Path("/data/state/locks/writer.lock")
    assert (s.log_retention_days, s.lock_wait_s, s.link_history) == (90, 600, "http://localhost:9180")
    assert s.notebooks_dir == Path("/data/notebooks")
    assert s.notebook_runs_dir == Path("/data/state/notebook_runs")
    assert s.jupyter_url == "http://localhost:8888"


def test_load_settings_notebooks_dir_and_jupyter_host():
    s = load_settings({"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 32,
                       "JOBRUNNER_NOTEBOOKS_DIR": "/srv/nb", "SERVER_HOST": "192.168.1.50"})
    assert (s.notebooks_dir, s.jupyter_url) == (Path("/srv/nb"), "http://192.168.1.50:8888")


def test_run_roundtrip(db):
    db.insert_run(RunRow(id="r1", job_id="qa_checks", params={"a": "1"}, status="QUEUED",
                         trigger="manual", queued_at="2026-12-02T13:30:00+00:00", log_path="/x/r1.log"))
    db.update_run("r1", status="SUCCEEDED", exit_code=0)
    r = db.get_run("r1")
    assert (r.status, r.exit_code, r.params) == ("SUCCEEDED", 0, {"a": "1"})


def test_mark_interrupted_fails_active_runs(db):
    for rid, status in [("r1", "RUNNING"), ("r2", "QUEUED"), ("r3", "SUCCEEDED")]:
        db.insert_run(_run(rid, status))
    assert db.mark_interrupted() == 2
    assert (db.get_run("r1").status, db.get_run("r1").message) == ("FAILED", "interrupted by restart")
    assert db.get_run("r3").status == "SUCCEEDED"


def test_last_run_per_job_is_newest(db):
    db.insert_run(_run("old", queued_at="2026-12-01T13:30:00+00:00"))
    db.insert_run(_run("new", queued_at="2026-12-02T13:30:00+00:00"))
    db.insert_run(_run("other", job_id="ingest_prices"))
    latest = db.last_run_per_job()
    assert (latest["qa_checks"].id, latest["ingest_prices"].id) == ("new", "other")


def test_delete_runs_before_returns_log_paths(db):
    db.insert_run(_run("old", queued_at="2026-08-01T00:00:00+00:00"))
    db.insert_run(_run("new", queued_at="2026-12-01T00:00:00+00:00"))
    assert db.delete_runs_before("2026-09-03T00:00:00+00:00") == ["/x/old.log"]
    assert db.get_run("old") is None and db.get_run("new") is not None


def test_schedule_roundtrip(db):
    sid = db.insert_schedule("Daily refresh", "pipeline_daily", "0 19 * * mon-fri", {"skip_news": "on"})
    db.update_schedule(sid, enabled=False)
    s = db.get_schedule(sid)
    assert (s.name, s.cron, s.params, s.enabled) == ("Daily refresh", "0 19 * * mon-fri", {"skip_news": "on"}, False)
    assert [x.id for x in db.list_schedules()] == [sid]
