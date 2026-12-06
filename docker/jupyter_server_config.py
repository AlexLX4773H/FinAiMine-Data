# JupyterLab in the finaimine-workspace container: `jupyter lab --config=/app/docker/jupyter_server_config.py`.
# The values come from workspace/jupyter_config.py (tested there); this file only applies them.
import os

from workspace.jupyter_config import server_settings

c = get_config()  # noqa: F821  (provided by Jupyter when it loads this file)
s = server_settings(os.environ)

c.ServerApp.ip = "0.0.0.0"
c.ServerApp.port = 8888
c.ServerApp.open_browser = False
c.ServerApp.root_dir = s["root_dir"]
c.ServerApp.allow_remote_access = True
# Sign in with the job app's password; no token links.
c.IdentityProvider.token = ""
c.PasswordIdentityProvider.hashed_password = s["hashed_password"]
c.PasswordIdentityProvider.password_required = True
# Only the job app (port 8090) may show JupyterLab in a frame.
c.ServerApp.tornado_settings = {"headers": {"Content-Security-Policy": s["csp"]}}
# Stop kernels idle for 20 minutes, even with the tab still open: that also frees their Spark memory.
c.MappingKernelManager.cull_idle_timeout = s["cull_idle_timeout"]
c.MappingKernelManager.cull_interval = s["cull_interval"]
c.MappingKernelManager.cull_connected = s["cull_connected"]
c.FileContentsManager.use_atomic_writing = s["use_atomic_writing"]
