"""The Pipelines tab: the built-in run_pipeline.py pipelines (and, from Task 7, your own)."""

from fastapi import Depends, FastAPI, Request

from jobrunner.auth import require_login
from jobrunner.jobs import groups_for_view
from jobrunner.pages import Web


def register(app: FastAPI, web: Web) -> None:
    logged_in = [Depends(require_login)]

    @app.get("/pipelines", dependencies=logged_in)
    def pipelines_page(request: Request):
        groups = groups_for_view("pipelines", web.settings.repo_dir, web.db.last_run_per_job())
        return web.render(request, "pipelines.html", active="/pipelines", groups=groups, view="pipelines",
                          collapsible=False)
