"""Children of the job app never see the login secrets; the app's own environment stays unreadable."""

import logging
import os
import subprocess
import sys
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from jobrunner.hardening import SECRET_ENV, child_env, make_non_dumpable, pid1_owned_by_root
from jobrunner.main import create_app
from jobrunner.sql_engine import JupyterKernel


def test_child_env_drops_the_login_secrets():
    env = {"JOBRUNNER_PASSWORD": "x", "JOBRUNNER_SECRET_KEY": "y", "JOBRUNNER_USERNAME": "z", "PATH": "/bin"}
    assert child_env(env) == {"PATH": "/bin"}


def test_child_env_reads_the_process_environment_by_default(monkeypatch):
    monkeypatch.setenv("JOBRUNNER_SECRET_KEY", "hunter2")
    monkeypatch.setenv("FINAIMINE_TEST_KEEP", "1")
    env = child_env()
    assert "JOBRUNNER_SECRET_KEY" not in env and env["FINAIMINE_TEST_KEEP"] == "1"


def test_child_env_returns_a_copy():
    base = {"PATH": "/bin"}
    child_env(base)["EXTRA"] = "1"
    assert base == {"PATH": "/bin"}


class FakeKernelClient:
    def start_channels(self):
        pass

    async def wait_for_ready(self, timeout):
        pass


class FakeKernelManager:
    started = []

    def __init__(self, kernel_name):
        self.kernel_name = kernel_name

    async def start_kernel(self, env, cwd):
        FakeKernelManager.started.append(env)

    def client(self):
        return FakeKernelClient()


@pytest.mark.anyio
async def test_sql_kernel_starts_without_secrets(monkeypatch, settings):
    FakeKernelManager.started = []
    monkeypatch.setattr("jupyter_client.manager.AsyncKernelManager", FakeKernelManager)
    for name in SECRET_ENV:
        monkeypatch.setenv(name, "secret-value")
    await JupyterKernel(settings).start()
    (env,) = FakeKernelManager.started
    assert not set(SECRET_ENV) & set(env)
    assert env["FINAIMINE_SPARK_ROLE"] == "interactive"


def test_make_non_dumpable_is_a_no_op_off_linux(monkeypatch):
    monkeypatch.setattr(sys, "platform", "win32")
    assert make_non_dumpable() is False


@pytest.mark.skipif(sys.platform != "linux", reason="needs /proc")
def test_non_dumpable_hides_the_process_environment():
    code = ("from jobrunner.hardening import make_non_dumpable; import os; "
            "make_non_dumpable(); print(os.stat('/proc/self/environ').st_uid)")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
    assert out.strip() == "0"


@pytest.mark.skipif(sys.platform != "linux" or os.geteuid() == 0, reason="needs /proc and a non-root user")
def test_a_non_dumpable_parent_hides_its_environment_from_its_children_only():
    child = "\n".join([
        "import os",
        "open('/proc/self/environ', 'rb').read()",
        "try:",
        "    open(f'/proc/{os.getppid()}/environ', 'rb').read()",
        "    print('readable')",
        "except PermissionError:",
        "    print('denied')",
    ])
    parent = "\n".join([
        "from jobrunner.hardening import make_non_dumpable; import subprocess, sys",
        "assert make_non_dumpable()",
        f"run = subprocess.run([sys.executable, '-c', {child!r}], capture_output=True, text=True, check=True)",
        "print(run.stdout.strip())",
    ])
    out = subprocess.run([sys.executable, "-c", parent], capture_output=True, text=True, check=True).stdout
    assert out.strip() == "denied"


def test_pid1_owned_by_root_is_unknown_off_linux(monkeypatch):
    monkeypatch.setattr(sys, "platform", "win32")
    assert pid1_owned_by_root() is None


@pytest.mark.parametrize("uid, expected", [(0, True), (1000, False)])
def test_pid1_owned_by_root_reads_the_owner_of_proc_1(monkeypatch, uid, expected):
    seen = []
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(os, "stat", lambda path: seen.append(path) or SimpleNamespace(st_uid=uid))
    assert pid1_owned_by_root() is expected
    assert seen == ["/proc/1"]


def test_pid1_owned_by_root_is_unknown_when_proc_cannot_be_read(monkeypatch):
    def refuse(path):
        raise OSError("no /proc")

    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(os, "stat", refuse)
    assert pid1_owned_by_root() is None


class IdleBackground:
    """A queue, scheduler and SQL engine that start and stop without doing anything."""

    async def start(self):
        pass

    async def stop(self):
        pass

    def shutdown(self):
        pass


class IdleScheduler(IdleBackground):
    def start(self):
        pass


def start_app_in_the_background(settings, db):
    idle = IdleBackground()
    app = create_app(settings, queue=idle, scheduler=IdleScheduler(), db=db, sql_engine=idle, start_background=True)
    with TestClient(app):
        pass


def test_startup_warns_when_pid_1_is_not_root(monkeypatch, caplog, settings, db):
    monkeypatch.setattr("jobrunner.main.pid1_owned_by_root", lambda: False)
    with caplog.at_level(logging.WARNING, logger="jobrunner.main"):
        start_app_in_the_background(settings, db)
    (warning,) = [r.getMessage() for r in caplog.records if "PID 1" in r.getMessage()]
    assert "/proc/1/environ" in warning and "casaos-app.yml" in warning and 'user: "0:0"' in warning


@pytest.mark.parametrize("owned_by_root", [True, None])
def test_startup_is_quiet_when_pid_1_is_root_or_unknown(monkeypatch, caplog, settings, db, owned_by_root):
    monkeypatch.setattr("jobrunner.main.pid1_owned_by_root", lambda: owned_by_root)
    with caplog.at_level(logging.WARNING, logger="jobrunner.main"):
        start_app_in_the_background(settings, db)
    assert not [r for r in caplog.records if "PID 1" in r.getMessage()]
