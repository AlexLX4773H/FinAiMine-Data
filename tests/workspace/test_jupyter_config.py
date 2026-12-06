import pytest
from jupyter_server.auth import passwd_check

from workspace.jupyter_config import server_settings


def test_settings_from_env():
    s = server_settings({"JOBRUNNER_PASSWORD": "a-long-password", "SERVER_HOST": "192.168.1.50"})
    assert s["csp"] == "frame-ancestors 'self' http://192.168.1.50:8090"
    assert passwd_check(s["hashed_password"], "a-long-password")
    assert not passwd_check(s["hashed_password"], "another-password")
    assert (s["root_dir"], s["cull_idle_timeout"], s["cull_interval"], s["cull_connected"]) == \
        ("/data/notebooks", 1200, 60, True)
    assert s["use_atomic_writing"] is False


def test_server_host_defaults_to_localhost():
    s = server_settings({"JOBRUNNER_PASSWORD": "a-long-password"})
    assert s["csp"] == "frame-ancestors 'self' http://localhost:8090"


@pytest.mark.parametrize("env", [{}, {"JOBRUNNER_PASSWORD": ""}, {"JOBRUNNER_PASSWORD": "short"}])
def test_short_or_missing_password_is_refused(env):
    with pytest.raises(ValueError, match="JOBRUNNER_PASSWORD"):
        server_settings(env)
