"""Shared pytest fixtures for FinAiMine-Data."""

import importlib
import os
import shutil
import uuid
from pathlib import Path

import pytest

import config.settings

# Every env var config.settings reads for the Spark / Delta engine.
SETTINGS_ENV_VARS = [
    "MARKET", "DELTA_ENGINE", "DELTA_JARS_BAKED", "DELTA_WAREHOUSE_PATH", "BACKUP_WAREHOUSE_PATH", "ARTIFACTS_DIR",
    "SPARK_MASTER", "SPARK_MASTER_UI_URL", "SPARK_DRIVER_MEMORY", "SPARK_DRIVER_HOST",
    "SPARK_DRIVER_BIND_ADDRESS", "SPARK_UI_PORT", "SPARK_EXECUTOR_MEMORY", "SPARK_CORES_MAX",
    "SPARK_SHUFFLE_PARTITIONS", "SPARK_EVENT_LOG_DIR", "SERVER_HOST",
    "FINAIMINE_WAREHOUSE_DIR", "FINAIMINE_STATE_DIR", "SPARK_DAEMON_MEMORY",
    "SPARK_WORKER_CORES", "SPARK_WORKER_MEMORY",
    "NEWSAPI_KEY", "FMP_KEY", "SEC_CONTACT_EMAIL", "GOOGLE_NEWS_RSS_ENABLED",
    "FINAIMINE_SPARK_ROLE", "INTERACTIVE_SPARK_CORES", "INTERACTIVE_SPARK_MEMORY", "INTERACTIVE_SPARK_UI_PORT",
    "SPARK_SQL_WAREHOUSE_DIR",
    "CONFIG_STORE_PATH", "FINAIMINE_CONFIG_DIR", "TRACKED_TICKERS", "TRACKED_MF_SCHEMES",
]


@pytest.fixture
def load_settings(monkeypatch, tmp_path):
    """Reload config.settings under a controlled environment.

    The developer's own .env is never read (dotenv.load_dotenv is a no-op here), and the warehouse and the
    config store point at temp folders. A value of None in `env` leaves that variable unset.
    """
    import dotenv

    import config.settings as settings_module

    def _load(env: dict):
        for name in SETTINGS_ENV_VARS:
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("DELTA_WAREHOUSE_PATH", str(tmp_path / "wh"))
        monkeypatch.setenv("CONFIG_STORE_PATH", str(tmp_path / "config_store"))
        for key, value in env.items():
            if value is None:
                monkeypatch.delenv(key, raising=False)
            else:
                monkeypatch.setenv(key, value)
        monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **k: False)
        return importlib.reload(settings_module)

    yield _load

    monkeypatch.undo()
    importlib.reload(settings_module)


@pytest.fixture(autouse=True)
def _isolated_config_store(monkeypatch, tmp_path):
    """Every test gets its own empty config store (NEW_PLAN_06), so no test seeds the repo's config_store/."""
    monkeypatch.setattr(config.settings, "TRACKING_REQUESTS_PATH", tmp_path / "wh/operations/tracking_requests")
    monkeypatch.setattr(config.settings, "tracking_requests_path",
                        lambda market: tmp_path / "wh" / f"{market.db_prefix}operations" / "tracking_requests")
    monkeypatch.setattr(config.settings, "CONFIG_STORE_PATH", tmp_path / "config_store")


@pytest.fixture
def spark_engine(monkeypatch):
    """Route the Delta helpers through Spark; only meaningful against the compose cluster."""
    if not os.environ.get("SPARK_MASTER", "").startswith("spark://"):
        pytest.skip("needs the compose Spark cluster (SPARK_MASTER=spark://...)")
    from config import spark_config

    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "spark")


@pytest.fixture
def shared_tmp_dir():
    """A folder under the shared warehouse mount, so the Spark worker sees it too (plan D13)."""
    import config.settings as settings

    path = Path(settings.DELTA_WAREHOUSE_PATH) / "_pytest" / uuid.uuid4().hex
    path.mkdir(parents=True)
    yield path
    shutil.rmtree(path, ignore_errors=True)
