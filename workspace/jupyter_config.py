"""
JupyterLab server settings for the finaimine-workspace container, built from its environment.

docker/jupyter_server_config.py applies these to the server. Kept here, as plain values, so they can be
tested without starting Jupyter.
"""

from typing import Any, Dict, Mapping

NOTEBOOKS_ROOT = "/data/notebooks"
APP_PORT = 8090
DEFAULT_APP_URL = "http://finaimine-jobs:8090"


def server_settings(env: Mapping[str, str]) -> Dict[str, Any]:
    """
    Values for the Jupyter server. Sign-in is the job app's (workspace/jupyter_auth.py): JupyterLab asks
    app_url (JOBRUNNER_INTERNAL_URL, else the job app's container) who the browser is, and sends it to the
    app's login page, or to its Notebooks page with a notice for a reader or writer. Only the job app's
    pages may frame JupyterLab. Kernels idle for 20 minutes are stopped, which also stops their Spark
    session and frees its memory.
    """
    host = (env.get("SERVER_HOST") or "").strip() or "localhost"
    app = f"http://{host}:{APP_PORT}"
    return {
        "root_dir": NOTEBOOKS_ROOT,
        "app_url": (env.get("JOBRUNNER_INTERNAL_URL") or "").strip() or DEFAULT_APP_URL,
        "login_url": f"{app}/login",
        "forbidden_url": f"{app}/notebooks?jupyter=forbidden",
        "csp": f"frame-ancestors 'self' {app}",
        "cull_idle_timeout": 1200,
        "cull_interval": 60,
        "cull_connected": True,
        # Docker Desktop bind mounts can refuse the rename an atomic save uses.
        "use_atomic_writing": False,
    }
