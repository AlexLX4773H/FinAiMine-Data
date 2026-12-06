import runpy
from pathlib import Path

from traitlets.config import Config

from workspace.jupyter_auth import AppLoginIdentityProvider
from workspace.jupyter_config import server_settings

CONFIG_FILE = Path(__file__).resolve().parents[2] / "docker" / "jupyter_server_config.py"


def test_settings_from_env():
    s = server_settings({"SERVER_HOST": "192.168.1.50"})
    assert s["csp"] == "frame-ancestors 'self' http://192.168.1.50:8090"
    assert s["forbidden_url"] == "http://192.168.1.50:8090/notebooks?jupyter=forbidden"
    assert (s["root_dir"], s["cull_idle_timeout"], s["cull_interval"], s["cull_connected"]) == \
        ("/data/notebooks", 1200, 60, True)
    assert s["use_atomic_writing"] is False


def test_server_host_defaults_to_localhost():
    s = server_settings({})
    assert s["csp"] == "frame-ancestors 'self' http://localhost:8090"
    assert s["login_url"] == "http://localhost:8090/login"


def test_server_settings_need_no_password():
    s = server_settings({"SERVER_HOST": "192.168.1.50"})
    assert "hashed_password" not in s
    assert s["login_url"] == "http://192.168.1.50:8090/login"
    assert s["app_url"] == "http://finaimine-jobs:8090"


def test_internal_url_overrides_the_app_url():
    assert server_settings({"JOBRUNNER_INTERNAL_URL": "http://127.0.0.1:8090"})["app_url"] == "http://127.0.0.1:8090"


def test_config_file_signs_in_through_the_app(monkeypatch):
    monkeypatch.setenv("SERVER_HOST", "192.168.1.50")
    monkeypatch.delenv("JOBRUNNER_INTERNAL_URL", raising=False)
    c = Config()
    runpy.run_path(str(CONFIG_FILE), init_globals={"get_config": lambda: c})
    assert c.ServerApp.identity_provider_class is AppLoginIdentityProvider
    assert c.AppLoginIdentityProvider.app_url == "http://finaimine-jobs:8090"
    assert c.AppLoginIdentityProvider.login_url == "http://192.168.1.50:8090/login"
    assert c.AppLoginIdentityProvider.forbidden_url == "http://192.168.1.50:8090/notebooks?jupyter=forbidden"
    assert c.IdentityProvider.token == ""
    assert "PasswordIdentityProvider" not in c
    assert c.ServerApp.allow_unauthenticated_access is False
