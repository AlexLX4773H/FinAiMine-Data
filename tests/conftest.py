"""Shared pytest fixtures for FinAiMine-Data."""

import importlib

import pytest

# Every env var config.settings reads for the Spark / Delta engine.
SETTINGS_ENV_VARS = [
    "DELTA_ENGINE", "DELTA_JARS_BAKED", "DELTA_WAREHOUSE_PATH", "ARTIFACTS_DIR",
    "SPARK_MASTER", "SPARK_MASTER_UI_URL", "SPARK_DRIVER_MEMORY", "SPARK_DRIVER_HOST",
    "SPARK_DRIVER_BIND_ADDRESS", "SPARK_UI_PORT", "SPARK_EXECUTOR_MEMORY", "SPARK_CORES_MAX",
    "SPARK_SHUFFLE_PARTITIONS", "SPARK_EVENT_LOG_DIR", "SERVER_HOST",
    "FINAIMINE_WAREHOUSE_DIR", "FINAIMINE_STATE_DIR", "SPARK_DAEMON_MEMORY",
    "SPARK_WORKER_CORES", "SPARK_WORKER_MEMORY",
]


@pytest.fixture
def load_settings(monkeypatch, tmp_path):
    """Reload config.settings under a controlled environment.

    The developer's own .env is never read (dotenv.load_dotenv is a no-op here),
    and the warehouse points at a temp folder.
    """
    import dotenv

    import config.settings as settings_module

    def _load(env: dict):
        for name in SETTINGS_ENV_VARS:
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("DELTA_WAREHOUSE_PATH", str(tmp_path / "wh"))
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **k: False)
        return importlib.reload(settings_module)

    yield _load

    monkeypatch.undo()
    importlib.reload(settings_module)
