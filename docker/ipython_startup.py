# Copied into the image as /home/app/.ipython/profile_default/startup/00-finaimine.py, so every IPython
# kernel (JupyterLab and notebook runs) gets a lazy `spark` with bronze/silver/gold tables and `%%sql`.
try:
    from workspace.notebook_helpers import load_ipython_extension

    load_ipython_extension(get_ipython())  # noqa: F821  (defined inside IPython)
except Exception as exc:  # never stop a kernel from starting
    print(f"FinAiMine notebook helpers not loaded: {exc}")
