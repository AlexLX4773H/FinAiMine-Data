"""
JupyterLab server settings for the finaimine-workspace container, built from its environment.

docker/jupyter_server_config.py applies these to the server. Kept here, as plain values, so they can be
tested without starting Jupyter.
"""

from typing import Any, Dict, Mapping

NOTEBOOKS_ROOT = "/data/notebooks"
APP_PORT = 8090


def server_settings(env: Mapping[str, str]) -> Dict[str, Any]:
    """
    Values for the Jupyter server. The password is the job app's (JOBRUNNER_PASSWORD), stored only as
    a hash. Only the job app's pages may frame JupyterLab. Kernels idle for 20 minutes are stopped,
    which also stops their Spark session and frees its memory.
    """
    from jupyter_server.auth import passwd

    password = env.get("JOBRUNNER_PASSWORD") or ""
    if len(password) < 12:
        raise ValueError("JOBRUNNER_PASSWORD must be set and at least 12 characters")
    host = (env.get("SERVER_HOST") or "").strip() or "localhost"
    return {
        "root_dir": NOTEBOOKS_ROOT,
        "hashed_password": passwd(password),
        "csp": f"frame-ancestors 'self' http://{host}:{APP_PORT}",
        "cull_idle_timeout": 1200,
        "cull_interval": 60,
        "cull_connected": True,
        # Docker Desktop bind mounts can refuse the rename an atomic save uses.
        "use_atomic_writing": False,
    }
