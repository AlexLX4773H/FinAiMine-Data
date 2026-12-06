"""Children of the job app never see the login secrets; the app's own environment stays unreadable."""

import os
import subprocess
import sys

import pytest


from jobrunner.hardening import SECRET_ENV, child_env, make_non_dumpable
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
