import sqlite3
from pathlib import Path

import pytest

from jobrunner import db as db_module
from jobrunner.config import load_settings
from jobrunner.db import MIGRATIONS, SCHEMA, Db, HiddenRuns, RunRow, StepRow, UserRecord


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


def test_load_settings_portfolio_key_optional_and_validated():
    default = load_settings(BASE)
    assert default.portfolio_key == ""
    assert default.effective_portfolio_key == default.secret_key
    assert default.portfolio_key_env == "JOBRUNNER_SECRET_KEY"

    separate = load_settings({**BASE, "JOBRUNNER_PORTFOLIO_KEY": "q" * 32})
    assert separate.portfolio_key == "q" * 32
    assert separate.effective_portfolio_key == "q" * 32
    assert separate.portfolio_key_env == "JOBRUNNER_PORTFOLIO_KEY"

    with pytest.raises(ValueError, match="JOBRUNNER_PORTFOLIO_KEY") as err:
        load_settings({**BASE, "JOBRUNNER_PORTFOLIO_KEY": "too-short-secret-value"})
    assert "too-short-secret-value" not in str(err.value)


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


def test_load_settings_sql_editor_limits():
    base = {"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 32}
    s = load_settings(base)
    assert (s.sql_idle_min, s.sql_timeout_s, s.sql_max_rows) == (20, 300, 1000)
    s = load_settings({**base, "JOBRUNNER_SQL_IDLE_MIN": "5", "JOBRUNNER_SQL_TIMEOUT_S": "60",
                       "JOBRUNNER_SQL_MAX_ROWS": "50"})
    assert (s.sql_idle_min, s.sql_timeout_s, s.sql_max_rows) == (5, 60, 50)
    with pytest.raises(ValueError, match="JOBRUNNER_SQL_MAX_ROWS"):
        load_settings({**base, "JOBRUNNER_SQL_MAX_ROWS": "0"})


BASE = {"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 32}


def test_username_defaults_to_admin():
    assert load_settings(BASE).username == "admin"


def test_username_is_trimmed_and_lowercased():
    assert load_settings({**BASE, "JOBRUNNER_USERNAME": "  Admin.LX "}).username == "admin.lx"


@pytest.mark.parametrize("bad", ["ab", "a" * 33, "has space", "émile", "x/y"])
def test_bad_username_is_refused(bad):
    with pytest.raises(ValueError, match="JOBRUNNER_USERNAME") as err:
        load_settings({**BASE, "JOBRUNNER_USERNAME": bad})
    assert bad not in str(err.value)  # the message names the variable, never the value


def test_password_with_hash_sign_is_kept_whole():
    assert load_settings({**BASE, "JOBRUNNER_PASSWORD": "not-a-real-pw#123"}).password == "not-a-real-pw#123"


def test_run_roundtrip(db):
    db.insert_run(RunRow(id="r1", job_id="qa_checks", params={"a": "1"}, status="QUEUED",
                         trigger="manual", queued_at="2026-12-02T13:30:00+00:00", log_path="/x/r1.log",
                         started_by="writer1"))
    db.update_run("r1", status="SUCCEEDED", exit_code=0)
    r = db.get_run("r1")
    assert (r.status, r.exit_code, r.params, r.started_by) == ("SUCCEEDED", 0, {"a": "1"}, "writer1")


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


# --------------------------------------------------------------------------- NEW_PLAN_04: schema v1

V0_SCHEMA = """
CREATE TABLE runs (
  id          TEXT PRIMARY KEY,
  job_id      TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}',
  status      TEXT NOT NULL CHECK (status IN ('QUEUED','RUNNING','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')),
  "trigger"   TEXT NOT NULL CHECK ("trigger" IN ('manual','schedule')),
  queued_at   TEXT NOT NULL,
  started_at  TEXT,
  finished_at TEXT,
  exit_code   INTEGER,
  message     TEXT,
  log_path    TEXT NOT NULL
);
CREATE INDEX idx_runs_job_queued ON runs(job_id, queued_at DESC);
CREATE TABLE schedules (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  name        TEXT NOT NULL,
  job_id      TEXT NOT NULL,
  cron        TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}',
  enabled     INTEGER NOT NULL DEFAULT 1
);
INSERT INTO runs (id, job_id, params_json, status, "trigger", queued_at, started_at, finished_at, exit_code,
                  message, log_path)
VALUES ('r1', 'qa_checks', '{"a": "1"}', 'SUCCEEDED', 'schedule', '2026-12-01T13:30:00+00:00',
        '2026-12-01T13:30:01+00:00', '2026-12-01T13:31:00+00:00', 0, NULL, '/x/r1.log');
INSERT INTO schedules (name, job_id, cron, params_json, enabled) VALUES ('s', 'qa_checks', '0 7 * * *', '{}', 1);
"""


def test_migrates_v0_database_without_losing_rows(tmp_path):
    with sqlite3.connect(tmp_path / "old.db") as conn:
        conn.executescript(V0_SCHEMA)
    db = Db(tmp_path / "old.db")
    db.init()
    run = db.get_run("r1")
    assert (run.status, run.params, run.trigger, run.exit_code, run.finished_at) == \
        ("SUCCEEDED", {"a": "1"}, "schedule", 0, "2026-12-01T13:31:00+00:00")
    assert (run.parent_run_id, run.step_index, run.output_path, run.spec) == (None, None, None, None)
    assert db.get_schedule(1).name == "s"
    with sqlite3.connect(tmp_path / "old.db") as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db_module.SCHEMA_VERSION
        indexes = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")}
    assert {"idx_runs_job_queued", "idx_runs_parent"} <= indexes
    db.update_run("r1", status="SKIPPED")  # the new CHECK accepts it
    db.init()  # running init again changes nothing
    assert db.get_run("r1").status == "SKIPPED"


def test_v1_database_migrates_to_v2_and_keeps_runs(tmp_path):
    path = tmp_path / "v1.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA + MIGRATIONS[1])
        conn.execute("PRAGMA user_version = 1")
        conn.execute("INSERT INTO runs (id, job_id, status, \"trigger\", queued_at, log_path) "
                     "VALUES ('r1', 'qa_checks', 'SUCCEEDED', 'manual', '2026-12-01T13:30:00+00:00', '/x/r1.log')")
        conn.execute("INSERT INTO query_history (sql, started_at, duration_ms) VALUES ('select 1', 'now', 5)")
    db = Db(path)
    db.init()
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db_module.SCHEMA_VERSION
        assert conn.execute("SELECT started_by FROM runs").fetchone() == (None,)
        assert conn.execute("SELECT username FROM query_history").fetchone() == (None,)
    assert db.get_run("r1").job_id == "qa_checks"
    assert db.list_users() == []
    db.init()  # running init again changes nothing
    assert db.get_run("r1").job_id == "qa_checks"


def test_v2_database_migrates_to_v3_and_keeps_users_runs_and_pipelines(tmp_path):
    path = tmp_path / "v2.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA + MIGRATIONS[1] + MIGRATIONS[2])
        conn.execute("PRAGMA user_version = 2")
        conn.execute("INSERT INTO runs (id, job_id, status, \"trigger\", queued_at, log_path, started_by) "
                     "VALUES ('r1', 'qa_checks', 'SUCCEEDED', 'manual', '2026-12-01T13:30:00+00:00', '/x/r1.log', 'ann')")
        conn.execute("INSERT INTO users (username, role, password_hash, session_epoch, created_at, updated_at) "
                     "VALUES ('ann', 'writer', 'h', 1, '2026-12-07T00:00:00+00:00', '2026-12-07T00:00:00+00:00')")
        conn.execute("INSERT INTO pipelines (name, description, created_at, updated_at) "
                     "VALUES ('Nightly', '', '2026-12-07T00:00:00+00:00', '2026-12-07T00:00:00+00:00')")
    db = Db(path)
    db.init()
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db_module.SCHEMA_VERSION
        assert conn.execute("SELECT COUNT(*) FROM api_tokens").fetchone() == (0,)
    assert db.get_run("r1").started_by == "ann"
    assert [u.username for u in db.list_users()] == ["ann"]
    assert [p.name for p in db.list_pipelines()] == ["Nightly"]
    db.init()  # running init again changes nothing
    assert db.list_tokens() == []


def test_viewer_predictions_and_client_ip_header_settings():
    assert load_settings(BASE).viewer_predictions is False
    assert load_settings(BASE).client_ip_header == ""
    for truthy in ("1", "true", "TRUE", "yes", " Yes "):
        assert load_settings({**BASE, "JOBRUNNER_VIEWER_PREDICTIONS": truthy}).viewer_predictions is True
    for falsy in ("", "0", "false", "FALSE", "no", " No "):
        assert load_settings({**BASE, "JOBRUNNER_VIEWER_PREDICTIONS": falsy}).viewer_predictions is False
    with pytest.raises(ValueError, match="JOBRUNNER_VIEWER_PREDICTIONS"):
        load_settings({**BASE, "JOBRUNNER_VIEWER_PREDICTIONS": "maybe"})
    assert load_settings({**BASE, "JOBRUNNER_CLIENT_IP_HEADER": " CF-Connecting-IP "}).client_ip_header == "CF-Connecting-IP"
    for bad in ("bad header", "X-Bad: 1", "X\r\nEvil"):
        with pytest.raises(ValueError, match="JOBRUNNER_CLIENT_IP_HEADER"):
            load_settings({**BASE, "JOBRUNNER_CLIENT_IP_HEADER": bad})


def test_v5_database_migrates_to_v6_preserving_users_and_api_token_rules(tmp_path):
    path = tmp_path / "v5.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 6)))
        conn.execute("PRAGMA user_version = 5")
        expected_users = [
            ("c_user", "contributor", "hc", 0, 30, "2026-12-01T00:00:00+00:00", "2026-12-02T00:00:00+00:00", "2026-12-03T00:00:00+00:00"),
            ("r_user", "reader", "hr", 0, 10, "2026-12-01T00:00:00+00:00", "2026-12-01T00:00:00+00:00", None),
            ("w_user", "writer", "hw", 1, 20, "2026-12-01T00:00:00+00:00", "2026-12-04T00:00:00+00:00", "2026-12-05T00:00:00+00:00"),
        ]
        conn.executemany(
            "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            expected_users,
        )
        conn.execute(
            "INSERT INTO api_tokens (name, role, token_hash, created_at) "
            "VALUES ('tok1', 'reader', 'h1', '2026-12-09T00:00:00+00:00')"
        )
    db = Db(path)
    db.init()
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db_module.SCHEMA_VERSION == 13
        actual_users = conn.execute(
            "SELECT username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at "
            "FROM users ORDER BY username"
        ).fetchall()
        assert actual_users == expected_users
        assert conn.execute("SELECT name, role, token_hash FROM api_tokens").fetchall() == [("tok1", "reader", "h1")]
        # Invalid role still rejected on users, and viewer still rejected on api_tokens.
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO users (username, role, password_hash, session_epoch, created_at, updated_at) "
                "VALUES ('bad', 'admin', 'h', 1, 't', 't')"
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO api_tokens (name, role, token_hash, created_at) "
                "VALUES ('tok_viewer', 'viewer', 'h2', '2026-12-09T00:00:00+00:00')"
            )
    db.insert_user(_user("v_user", role="viewer"))
    assert db.get_user("v_user").role == "viewer"
    db.init()  # running init twice is harmless
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 13
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 4


def test_api_token_table_rules(db):
    db.insert_token("finaimine-ai", "reader", "a" * 64, "2026-12-09T00:00:00+00:00")
    with pytest.raises(sqlite3.IntegrityError):
        db.insert_token("finaimine-ai", "reader", "b" * 64, "2026-12-09T00:00:00+00:00")  # the name is unique
    with pytest.raises(sqlite3.IntegrityError):
        db.insert_token("other", "admin", "c" * 64, "2026-12-09T00:00:00+00:00")  # never admin
    with pytest.raises(sqlite3.IntegrityError):
        db.insert_token("other_v", "viewer", "d" * 64, "2026-12-09T00:00:00+00:00")  # never viewer
    with pytest.raises(sqlite3.IntegrityError):
        db.insert_token("other_plus", "reader_plus", "e" * 64, "2026-12-09T00:00:00+00:00")
    row = db.get_token_by_hash("a" * 64)
    assert (row.name, row.role, row.revoked, row.last_used_at) == ("finaimine-ai", "reader", False, None)
    assert db.revoke_token("finaimine-ai") is True and db.get_token_by_hash("a" * 64).revoked is True
    assert db.revoke_token("missing") is False


def _user(name, **over):
    fields = dict(username=name, role="reader", password_hash="h", disabled=False, session_epoch=1,
                  created_at="2026-12-07T00:00:00+00:00", updated_at="2026-12-07T00:00:00+00:00")
    return UserRecord(**{**fields, **over})


def test_user_roundtrip_and_ordering(db):
    db.insert_user(_user("zed", role="writer", disabled=True))
    db.insert_user(_user("amy"))
    assert [u.username for u in db.list_users()] == ["amy", "zed"]
    zed = db.get_user("zed")
    assert (zed.role, zed.disabled, zed.last_login_at) == ("writer", True, None)
    assert db.get_user("nobody") is None
    db.update_user("zed", role="contributor", disabled=False, session_epoch=9, last_login_at="2026-12-07T01:00:00+00:00")
    zed = db.get_user("zed")
    assert (zed.role, zed.disabled, zed.session_epoch, zed.last_login_at) == \
        ("contributor", False, 9, "2026-12-07T01:00:00+00:00")
    db.delete_user("zed")
    assert db.get_user("zed") is None


def test_user_table_rules(db):
    db.insert_user(_user("amy"))
    with pytest.raises(sqlite3.IntegrityError):
        db.insert_user(_user("amy"))
    with pytest.raises(sqlite3.IntegrityError):
        db.insert_user(_user("root", role="admin"))
    with pytest.raises(ValueError, match="unknown fields"):
        db.update_user("amy", created_at="x")


def test_run_keeps_pipeline_fields(db):
    spec = {"pipeline_id": 1, "name": "P", "steps": [{"kind": "job", "target": "qa_checks"}]}
    db.insert_run(RunRow(id="p1", job_id="pipeline:1", params={}, status="QUEUED", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path="/x/p1.log", spec=spec))
    db.insert_run(RunRow(id="c1", job_id="notebook:a.ipynb", params={}, status="QUEUED", trigger="manual",
                         queued_at="2026-12-02T13:30:01+00:00", log_path="/x/c1.log", parent_run_id="p1",
                         step_index=0, output_path="/x/c1.ipynb"))
    assert db.get_run("p1").spec == spec
    child = db.get_run("c1")
    assert (child.parent_run_id, child.step_index, child.output_path) == ("p1", 0, "/x/c1.ipynb")


def test_list_runs_hides_steps_unless_asked(db):
    db.insert_run(_run("p1", job_id="pipeline:1"))
    for index, rid in [(1, "c2"), (0, "c1")]:
        db.insert_run(RunRow(id=rid, job_id="qa_checks", params={}, status="SUCCEEDED", trigger="manual",
                             queued_at="2026-12-02T13:31:00+00:00", log_path=f"/x/{rid}.log",
                             parent_run_id="p1", step_index=index))
    assert [r.id for r in db.list_runs()] == ["p1"]
    assert {r.id for r in db.list_runs(include_steps=True)} == {"p1", "c1", "c2"}
    assert [r.id for r in db.list_steps("p1")] == ["c1", "c2"]


def test_last_run_per_job_ignores_steps(db):
    db.insert_run(_run("own", status="SUCCEEDED", queued_at="2026-12-01T13:30:00+00:00", job_id="ingest_prices"))
    db.insert_run(RunRow(id="step", job_id="ingest_prices", params={}, status="FAILED", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path="/x/step.log", parent_run_id="p1",
                         step_index=0))
    assert db.last_run_per_job()["ingest_prices"].id == "own"


def test_delete_runs_before_returns_output_files_too(db):
    db.insert_run(RunRow(id="old", job_id="notebook:a.ipynb", params={}, status="SUCCEEDED", trigger="manual",
                         queued_at="2026-08-01T00:00:00+00:00", log_path="/x/old.log", output_path="/x/old.ipynb"))
    db.insert_run(_run("older", queued_at="2026-08-01T00:00:00+00:00"))
    db.insert_run(_run("new", queued_at="2026-12-01T00:00:00+00:00"))
    assert sorted(db.delete_runs_before("2026-09-01T00:00:00+00:00")) == ["/x/old.ipynb", "/x/old.log", "/x/older.log"]
    assert db.get_run("new") is not None and db.get_run("old") is None


def test_mark_interrupted_fails_pipeline_and_step(db):
    db.insert_run(_run("p1", status="RUNNING", job_id="pipeline:1"))
    db.insert_run(RunRow(id="c1", job_id="qa_checks", params={}, status="RUNNING", trigger="manual",
                         queued_at="2026-12-02T13:31:00+00:00", log_path="/x/c1.log", parent_run_id="p1",
                         step_index=0))
    assert db.mark_interrupted() == 2
    for rid in ("p1", "c1"):
        assert (db.get_run(rid).status, db.get_run(rid).message) == ("FAILED", "interrupted by restart")


def test_save_pipeline_replaces_steps(db):
    steps = [StepRow("job", "ingest_prices", {"period": "5d"}, 30.0), StepRow("notebook", "a b/c.ipynb", {"x": "1"}, 60.0),
             StepRow("job", "build_silver", {}, 45.0)]
    pid = db.save_pipeline(None, "Daily mine", "My steps", steps)
    assert db.get_steps(pid) == steps
    assert db.save_pipeline(pid, "Daily mine 2", "", steps[1:2]) == pid
    assert db.get_steps(pid) == steps[1:2]
    p = db.get_pipeline(pid)
    assert (p.name, p.description) == ("Daily mine 2", "")
    assert [x.name for x in db.list_pipelines()] == ["Daily mine 2"]


def test_save_pipeline_rejects_a_taken_name_and_keeps_the_old_steps(db):
    first = db.save_pipeline(None, "A", "", [StepRow("job", "qa_checks", {}, 30.0)])
    second = db.save_pipeline(None, "B", "", [StepRow("job", "qa_checks", {}, 30.0)])
    with pytest.raises(ValueError, match="already"):
        db.save_pipeline(second, "A", "", [])
    assert db.get_pipeline(second).name == "B" and len(db.get_steps(second)) == 1
    with pytest.raises(ValueError, match="unknown pipeline"):
        db.save_pipeline(999, "C", "", [])
    assert db.get_pipeline(first).name == "A"


def test_delete_pipeline_removes_its_steps(db):
    pid = db.save_pipeline(None, "A", "", [StepRow("job", "qa_checks", {}, 30.0)])
    db.delete_pipeline(pid)
    assert db.get_pipeline(pid) is None and db.get_steps(pid) == [] and db.list_pipelines() == []


def test_schedules_for_a_target(db):
    db.insert_schedule("a", "pipeline:3", "0 7 * * *", {})
    db.insert_schedule("b", "qa_checks", "0 7 * * *", {})
    assert [s.name for s in db.schedules_for("pipeline:3")] == ["a"]


def test_query_history_keeps_the_newest(db, monkeypatch):
    monkeypatch.setattr(db_module, "QUERY_HISTORY_KEEP", 3)
    for i in range(5):
        db.add_query(f"SELECT {i}", f"2026-12-02T13:3{i}:00+00:00", 10 * i, i, None, uses_us=False)
    db.add_query("SELEC", "2026-12-02T13:40:00+00:00", 5, None, "syntax error", uses_us=False)
    rows = db.list_queries(50, include_us=True)
    assert [q.sql for q in rows] == ["SELEC", "SELECT 4", "SELECT 3"]
    assert (rows[0].row_count, rows[0].error, rows[1].duration_ms) == (None, "syntax error", 40)


def test_v12_marks_old_queries_that_name_the_us(tmp_path):
    path = tmp_path / "old.db"
    Db(path).init()
    with sqlite3.connect(path) as conn:
        conn.execute("ALTER TABLE query_history DROP COLUMN uses_us")
        conn.execute("DROP INDEX idx_runs_queued")
        conn.execute("PRAGMA user_version = 11")
        rows = [("SELECT * FROM us_gold.x", None), ("select * from `US_GOLD`.x", None), ("SELECT previous_close, status_us", None),
                ("SELECT * FROM gold.x", "Did you mean [us_gold.x]?"), ("SELECT 1", "syntax error"), ("SELECT 1 -- us_a", None)]
        conn.executemany("INSERT INTO query_history (sql, error, started_at, duration_ms) VALUES (?, ?, '2026-12-01', 1)", rows)
    db = Db(path)
    db.init()
    db.init()  # a second start changes nothing
    assert [q.uses_us for q in reversed(db.list_queries(50, include_us=True))] == [True, True, False, True, False, True]
    assert [q.sql for q in db.list_queries(50, include_us=False)] == ["SELECT 1", "SELECT previous_close, status_us"]


def test_runs_can_be_listed_without_some_of_them(db):
    for number in range(20):
        job = ("us_ingest_news", "ingest_news", "notebook:a.ipynb", "notebook:b.ipynb")[number % 4]
        db.insert_run(_run(f"r{number:02d}", job_id=job, queued_at=f"2026-12-01T00:{number:02d}:00+00:00"))
    hidden = HiddenRuns(jobs=("us_ingest_news",), run=lambda run: run.job_id == "notebook:b.ipynb")
    kept = [r.id for r in db.list_runs(limit=100) if r.job_id in ("ingest_news", "notebook:a.ipynb")]
    assert [r.id for r in db.list_runs(limit=100, hidden=hidden)] == kept
    assert [r.id for r in db.list_runs(limit=3, offset=4, hidden=hidden)] == kept[4:7]
    assert [r.id for r in db.list_runs(limit=3, offset=9, hidden=hidden)] == kept[9:]
    assert db.list_runs(job_id="us_ingest_news", hidden=hidden) == []
    assert db.last_run_per_job(hidden) == {j: r for j, r in db.last_run_per_job().items()
                                           if j in ("ingest_news", "notebook:a.ipynb")}
    assert db.run_targets() == {"us_ingest_news", "ingest_news", "notebook:a.ipynb", "notebook:b.ipynb"}


def test_the_newest_runs_are_read_from_an_index(db):
    with db._conn() as conn:
        plan = " ".join(row[3] for row in conn.execute(
            "EXPLAIN QUERY PLAN SELECT * FROM runs WHERE parent_run_id IS NULL AND job_id NOT IN ('a') "
            "ORDER BY queued_at DESC, id DESC LIMIT 51"))
    assert "idx_runs_queued" in plan and "TEMP B-TREE" not in plan
