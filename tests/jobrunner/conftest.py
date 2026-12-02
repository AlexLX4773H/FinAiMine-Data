"""Fixtures for the job runner tests."""

from pathlib import Path

import pytest

from jobrunner.config import Settings
from jobrunner.db import Db

REPO_ROOT = Path(__file__).resolve().parents[2]
TEST_PASSWORD = "test-password-123"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def settings(tmp_path):
    return Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path,
        repo_dir=REPO_ROOT,
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="localhost",
    )


@pytest.fixture
def db(tmp_path):
    database = Db(tmp_path / "t.db")
    database.init()
    return database


class FakeQueue:
    """Stands in for RunQueue in scheduler and web tests."""

    def __init__(self):
        self.enqueued = []
        self.cancelled = []
        self.lines = []
        self.current_run_id = None
        self.queue_length = 0

    def enqueue(self, job_id, params, trigger):
        self.enqueued.append((job_id, dict(params), trigger))
        return "run000000001"

    async def cancel(self, run_id):
        self.cancelled.append(run_id)
        return True

    async def follow_log(self, run_id, poll_s=0.5):
        for line in self.lines:
            yield line


@pytest.fixture
def fake_queue():
    return FakeQueue()
