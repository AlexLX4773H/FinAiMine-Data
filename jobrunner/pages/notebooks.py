"""
The Notebooks page: the shared notebook folder as a tree, new notebooks and folders, JupyterLab in a
frame, "Run as job" (papermill through the run queue) and the executed notebook of a run.
"""

import json
from typing import Optional
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import PlainTextResponse, RedirectResponse, Response

from jobrunner import notebooks as nbs
from jobrunner import targets
from jobrunner.db import ACTIVE_STATUSES
from jobrunner.nbrender import render_notebook
from jobrunner.pages import Web


def _open_url(rel: str) -> str:
    return "/notebooks/open?path=" + quote(rel, safe="/")


def register(app: FastAPI, web: Web) -> None:
    root = web.settings.notebooks_dir

    def page(request: Request, status_code: int = 200, error: Optional[str] = None):
        last = {job_id[len("notebook:"):]: run for job_id, run in web.db.last_run_per_job().items()
                if job_id.startswith("notebook:")}
        # JupyterLab sends a reader or writer here (workspace/jupyter_auth.py); only this fixed value shows the notice.
        return web.render(request, "notebooks.html", status_code, active="/notebooks", tree=nbs.tree(root),
                          folders=nbs.all_folders(root), last=last, error=error, jupyter_url=web.settings.jupyter_url,
                          pipelines=web.db.list_pipelines(),
                          jupyter_forbidden=request.query_params.get("jupyter") == "forbidden")

    @app.get("/notebooks", dependencies=web.need("reader"))
    def notebooks_page(request: Request):
        return page(request)

    @app.post("/notebooks/new", dependencies=web.need("contributor", csrf=True))
    async def new_notebook(request: Request):
        form = await request.form()
        try:
            rel = nbs.create_notebook(root, str(form.get("folder", "")), str(form.get("name", "")))
        except ValueError as e:
            return page(request, 400, error=str(e))
        return RedirectResponse(_open_url(rel), status_code=303)

    @app.post("/notebooks/folders", dependencies=web.need("contributor", csrf=True))
    async def new_folder(request: Request):
        form = await request.form()
        try:
            nbs.create_folder(root, str(form.get("parent", "")), str(form.get("name", "")))
        except ValueError as e:
            return page(request, 400, error=str(e))
        return RedirectResponse("/notebooks", status_code=303)

    @app.get("/notebooks/open", dependencies=web.need("contributor"))
    def open_notebook(request: Request, path: str = ""):
        try:
            nbs.resolve_notebook(root, path)
        except ValueError:
            raise HTTPException(status_code=404, detail="No such notebook") from None
        return web.render(request, "notebook_open.html", active="/notebooks", rel=path,
                          jupyter_url=web.settings.jupyter_url)

    @app.post("/notebooks/run", dependencies=web.need("writer", csrf=True))
    async def run_notebook(request: Request):
        form = await request.form()
        rel = str(form.get("path", ""))
        try:
            nbs.resolve_notebook(root, rel)
            params = targets.validate_notebook_params(targets.parse_params_text(str(form.get("params", ""))))
            run_id = web.queue.enqueue(f"notebook:{rel}", params, "manual", started_by=request.state.user.name)
        except ValueError as e:
            return PlainTextResponse(str(e), status_code=400)
        if request.headers.get("HX-Request"):
            title = targets.title_of(f"notebook:{rel}", web.db, web.settings)
            return Response(status_code=204, headers={"HX-Trigger": json.dumps({"showToast": f"Queued: {title}"})})
        return RedirectResponse(f"/runs/{run_id}", status_code=303)

    @app.get("/runs/{run_id}/output", dependencies=web.need("reader"))
    def run_output(request: Request, run_id: str):
        run = web.db.get_run(run_id)
        if run is None or not run.output_path:
            raise HTTPException(status_code=404, detail="No notebook output for this run")
        cells, note = [], None
        try:
            import nbformat

            cells = render_notebook(nbformat.read(run.output_path, as_version=4))
        except FileNotFoundError:
            note = "The notebook hasn't started writing its output yet." if run.status in ACTIVE_STATUSES \
                else "No output was saved for this run."
        except Exception:  # papermill rewrites the file after each cell; a read can catch it half-written
            note = "The output is being written; it will show in a moment."
        return web.render(request, "partials/notebook_output.html", run=run, cells=cells, note=note,
                          run_active=run.status in ACTIVE_STATUSES)
