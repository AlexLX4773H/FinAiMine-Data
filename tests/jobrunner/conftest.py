"""Fixtures for the job runner tests."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from config import settings as cfg
from jobrunner import readiness
from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.main import create_app
from jobrunner.runner import RunQueue
from jobrunner.sql_engine import EngineBusy, QueryResult, check_query
from tests.jobrunner.web_helpers import CSRF_RE, TEST_PASSWORD

REPO_ROOT = Path(__file__).resolve().parents[2]


_not_ready_reason = readiness.not_ready_reason


@pytest.fixture(autouse=True)
def not_ready(monkeypatch):
    """Scheduled runs find the internet and Spark ready, without looking. Put a reason in the list to change that."""
    reasons = []
    monkeypatch.setattr(readiness, "not_ready_reason", lambda settings: reasons[0] if reasons else None)
    return reasons


@pytest.fixture
def real_readiness(monkeypatch, not_ready):
    monkeypatch.setattr(readiness, "not_ready_reason", _not_ready_reason)


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def settings(tmp_path):
    return Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path,
        notebooks_dir=tmp_path / "notebooks",  # not the real default, which starting the app fills
        repo_dir=REPO_ROOT,
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="localhost",
        username="admin",
        return_origins=("http://casaos.local:5173",),
    )


@pytest.fixture
def notebooks_dir(settings):
    """The settings' notebooks folder, made and empty: otherwise only starting the app makes it."""
    settings.notebooks_dir.mkdir()
    return settings.notebooks_dir


@pytest.fixture
def isolated_warehouse(monkeypatch, tmp_path):
    """Every table path points into the test's own folder, where no table exists yet."""
    monkeypatch.setattr(cfg, "DELTA_WAREHOUSE_PATH", tmp_path / "warehouse")
    monkeypatch.setattr(cfg, "BACKUP_WAREHOUSE_PATH", tmp_path / "warehouse" / "_backup")
    monkeypatch.setattr(cfg, "TABLE_PATHS", {
        key: str(tmp_path / "warehouse" / key) for key in cfg.TABLE_PATHS
    })
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", {
        key: str(tmp_path / "warehouse" / key) for key in cfg.BACKUP_TABLE_PATHS
    })


@pytest.fixture
def db(tmp_path):
    database = Db(tmp_path / "t.db")
    database.init()
    return database


class FakeQueue:
    """Stands in for RunQueue in scheduler and web tests."""

    def __init__(self):
        self.enqueued = []
        self.started_by = []
        self.cancelled = []
        self.lines = []
        self.current_run_id = None
        self.queue_length = 0

    def enqueue(self, job_id, params, trigger, started_by=None):
        self.enqueued.append((job_id, dict(params), trigger))
        self.started_by.append(started_by)
        return "run000000001"

    async def cancel(self, run_id):
        self.cancelled.append(run_id)
        return True

    async def follow_log(self, run_id, poll_s=0.5, keep_going=None):
        for line in self.lines:
            if keep_going is not None and not keep_going():
                return
            yield line

    follow_step_log = RunQueue.follow_step_log  # the real one, reading the lines above


@pytest.fixture
def fake_queue():
    return FakeQueue()


class FakeScheduler:
    """Stands in for JobScheduler in web tests."""

    def __init__(self):
        self.upserts = []
        self.run_now_calls = []
        self.run_now_users = []
        self.waits = (None, frozenset())  # why schedules wait, and the ids of those that do

    def waiting(self):
        return self.waits

    def start(self):
        pass

    def shutdown(self):
        pass

    def next_run(self, schedule_id):
        return None

    def upsert(self, schedule_id, name, job_id, cron, params, enabled):
        self.upserts.append((schedule_id, name, job_id, cron, dict(params), enabled))
        return schedule_id or 1

    def run_now(self, schedule_id, started_by=None):
        self.run_now_calls.append(schedule_id)
        self.run_now_users.append(started_by)
        return "run000000002"


@pytest.fixture
def fake_scheduler():
    return FakeScheduler()


class FakeSqlEngine:
    """Stands in for SqlEngine in web tests: the real guard, no kernel; tests put results in .results."""

    def __init__(self):
        self.state = "stopped"
        self.results = {}
        self.submitted = []
        self.allowed = []  # allow_us of each submitted query
        self.cancelled = []
        self.busy = False

    async def submit(self, sql, limit, username, allow_us):
        check_query(sql, allow_us)
        if self.busy:
            raise EngineBusy("A query is already running.")
        self.submitted.append((sql, limit))
        self.allowed.append(allow_us)
        qid = f"q{len(self.submitted)}"
        self.results[qid] = QueryResult(id=qid, sql=sql, status="running", started_at="2026-12-06T10:00:00+00:00",
                                        username=username)
        return qid

    def get(self, qid):
        return self.results.get(qid)

    async def cancel(self, qid):
        self.cancelled.append(qid)
        return qid in self.results

    async def start(self):
        pass

    async def stop(self):
        pass


@pytest.fixture
def fake_sql():
    return FakeSqlEngine()


def _login(client, password=TEST_PASSWORD, username="admin"):
    page = client.get("/login")
    token = CSRF_RE.search(page.text).group(1)
    return client.post("/login", data={"username": username, "password": password, "csrf_token": token},
                       follow_redirects=False)


def _post_with_csrf(client, url, data=None):
    return client.post(url, data=data or {}, headers={"X-CSRF-Token": client.csrf}, follow_redirects=False)


@pytest.fixture
def login():
    return _login


@pytest.fixture
def post_with_csrf():
    return _post_with_csrf


@pytest.fixture
def app(settings, fake_queue, fake_scheduler, db, fake_sql):
    return create_app(settings, queue=fake_queue, scheduler=fake_scheduler, db=db, sql_engine=fake_sql,
                      start_background=False)


@pytest.fixture
def client(app):
    return TestClient(app)


@pytest.fixture
def logged_in(client):
    response = _login(client)
    assert response.status_code == 303
    client.csrf = CSRF_RE.search(client.get("/").text).group(1)
    return client


@pytest.fixture
def client_as(app, settings):
    """client_as(role): a new client logged in as the admin, or as "<role>1" (created here), with .csrf set."""

    def make(role):
        if role == "admin":
            username, password = settings.username, settings.password
        else:
            username, password = f"{role}1", f"{role}-password-1"
            app.state.users.create(username, role, password)
        c = TestClient(app)
        assert _login(c, password=password, username=username).status_code == 303
        c.csrf = CSRF_RE.search(c.get("/").text).group(1)
        return c

    return make
