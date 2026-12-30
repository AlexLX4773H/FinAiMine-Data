"""
The Notebooks page: the shared notebook folder as a tree, new notebooks and folders, JupyterLab in a
frame, "Run as job" (papermill through the run queue) and the executed notebook of a run.
"""

import json
from pathlib import PurePosixPath
from typing import List, Optional
from urllib.parse import quote

import nbformat
from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import PlainTextResponse, RedirectResponse, Response

from jobrunner import notebooks as nbs
from jobrunner import targets
from jobrunner.db import ACTIVE_STATUSES
from jobrunner.nbrender import render_notebook
from jobrunner.pages import Web


def _open_url(rel: str) -> str:
    return "/notebooks/open?path=" + quote(rel, safe="/")


def _attachment_headers(filename: str) -> dict:
    ascii_name = filename.encode("ascii", "ignore").decode("ascii").replace('"', "_") or "download"
    return {"Content-Disposition": f'attachment; filename="{ascii_name}"; filename*=UTF-8\'\'{quote(filename)}'}


def register(app: FastAPI, web: Web) -> None:
    root = web.settings.notebooks_dir

    def page(request: Request, status_code: int = 200, error: Optional[str] = None):
        view = web.view(request)
        tree = view.notebook_tree()
        last = {job_id[len("notebook:"):]: run for job_id, run in view.last_runs().items()
                if job_id.startswith("notebook:")}
        raw_imported = request.query_params.get("imported", "")
        imported_count = int(raw_imported) if raw_imported.isdigit() and int(raw_imported) > 0 else 0
        # JupyterLab sends a reader or writer here (workspace/jupyter_auth.py); only this fixed value shows the notice.
        return web.render(request, "notebooks.html", status_code, active="/notebooks", tree=tree,
                          folders=nbs.folder_names(tree), last=last, error=error, jupyter_url=web.settings.jupyter_url,
                          pipelines=view.pipelines(),
                          jupyter_forbidden=request.query_params.get("jupyter") == "forbidden",
                          imported_count=imported_count)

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

    @app.get("/notebooks/export", dependencies=web.need("reader"))
    def export_notebook(request: Request, path: str = ""):
        try:
            real = web.view(request).notebook_path(path)
        except ValueError:
            raise HTTPException(status_code=404, detail="No such notebook") from None
        return Response(real.read_bytes(), media_type="application/x-ipynb+json",
                        headers=_attachment_headers(real.name))

    @app.get("/notebooks/export.zip", dependencies=web.need("reader"))
    def export_notebooks_zip(request: Request, folder: str = ""):
        try:
            data = web.view(request).notebooks_zip(folder)
        except ValueError:
            raise HTTPException(status_code=404, detail="No such folder") from None
        clean = folder.strip("/")
        zip_name = f"{PurePosixPath(clean).name}.zip" if clean else "notebooks.zip"
        return Response(data, media_type="application/zip", headers=_attachment_headers(zip_name))

    @app.post("/notebooks/import", dependencies=web.need("contributor", csrf=True))
    async def import_notebooks(request: Request):
        form = await request.form()
        folder = str(form.get("folder", ""))
        overwrite = str(form.get("overwrite", "")).lower() in ("on", "true", "1")
        uploads = [item for item in form.getlist("files") if hasattr(item, "read") and getattr(item, "filename", "")]
        if not uploads:
            return page(request, 400, error="Choose at least one .ipynb or .zip file to import.")
        saved: List[str] = []
        try:
            for item in uploads:
                filename = str(item.filename)
                raw = await item.read()
                if filename.lower().endswith(".zip"):
                    saved.extend(nbs.import_zip_bytes(root, folder, raw, overwrite=overwrite))
                elif filename.lower().endswith(".ipynb"):
                    nb = nbs.validate_notebook_bytes(raw, filename)
                    saved.append(nbs.save_imported_notebook(root, folder, filename, nb, overwrite=overwrite))
                else:
                    raise ValueError(f"unsupported file type: {filename!r} (use .ipynb or .zip)")
        except (ValueError, OSError) as e:
            return page(request, 400, error=str(e))
        return RedirectResponse(f"/notebooks?imported={len(saved)}", status_code=303)

    @app.get("/notebooks/open", dependencies=web.need("contributor"))
    def open_notebook(request: Request, path: str = ""):
        try:
            web.view(request).notebook_path(path)
        except ValueError:
            raise HTTPException(status_code=404, detail="No such notebook") from None
        return web.render(request, "notebook_open.html", active="/notebooks", rel=path,
                          jupyter_url=web.settings.jupyter_url)

    @app.post("/notebooks/run", dependencies=web.need("writer", csrf=True))
    async def run_notebook(request: Request):
        form = await request.form()
        rel = str(form.get("path", ""))
        view = await run_in_threadpool(web.view, request)
        try:
            view.notebook_path(rel)
            params = targets.validate_notebook_params(targets.parse_params_text(str(form.get("params", ""))))
            run_id = web.queue.enqueue(f"notebook:{rel}", params, "manual", started_by=request.state.user.name)
        except ValueError as e:
            return PlainTextResponse(str(e), status_code=400)
        if request.headers.get("HX-Request"):
            title = view.title(f"notebook:{rel}")
            return Response(status_code=204, headers={"HX-Trigger": json.dumps({"showToast": f"Queued: {title}"})})
        return RedirectResponse(f"/runs/{run_id}", status_code=303)

    @app.get("/runs/{run_id}/output", dependencies=web.need("reader"))
    def run_output(request: Request, run_id: str):
        run = web.view(request).run(run_id)
        if run is None or not run.output_path:
            raise HTTPException(status_code=404, detail="No notebook output for this run")
        cells, note = [], None
        try:
            cells = render_notebook(nbformat.read(run.output_path, as_version=4))
        except FileNotFoundError:
            note = "The notebook hasn't started writing its output yet." if run.status in ACTIVE_STATUSES \
                else "No output was saved for this run."
        except Exception:  # papermill rewrites the file after each cell; a read can catch it half-written
            note = "The output is being written; it will show in a moment."
        return web.render(request, "partials/notebook_output.html", run=run, cells=cells, note=note,
                          run_active=run.status in ACTIVE_STATUSES)
