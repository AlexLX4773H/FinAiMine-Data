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
