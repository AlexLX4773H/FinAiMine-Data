"""Jobs as read-only notebooks: view, download as .ipynb, copy into the shared notebook folder (NEW_PLAN_04 W1)."""

import nbformat
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import PlainTextResponse, RedirectResponse, Response

from jobrunner import notebooks as nbs
from jobrunner.jobs import JobSpec
from jobrunner.nbrender import render_notebook
from jobrunner.notebook_view import inspect_job, job_to_notebook
from jobrunner.pages import Web
from jobrunner.pages.notebooks import _open_url

COPIES_FOLDER = "Jobs (copies)"


def register(app: FastAPI, web: Web) -> None:
    repo = web.settings.repo_dir

    def spec_or_404(request: Request, job_id: str) -> JobSpec:
        spec = web.view(request).job(job_id)
        if spec is None:
            raise HTTPException(status_code=404, detail="No such job")
        return spec

    @app.get("/jobs/{job_id}/notebook", dependencies=web.need("reader"))
    def job_notebook_page(request: Request, job_id: str):
        spec = spec_or_404(request, job_id)
        info = inspect_job(spec, repo)
        cells, source_text = None, None
        if info.convertible:
            cells = render_notebook(job_to_notebook(spec, repo), with_outputs=False)
        elif info.source is not None and info.source.is_file():
            source_text = info.source.read_text(encoding="utf-8", errors="replace")
        rel = info.source.relative_to(repo).as_posix() if info.source is not None else ""
        back = "/pipelines" if spec.is_pipeline else "/"
        return web.render(request, "job_notebook.html", active=back, spec=spec, info=info, cells=cells,
                          source_text=source_text, rel=rel, back=back,
                          back_label="Pipelines" if back == "/pipelines" else "Jobs")

    @app.get("/jobs/{job_id}/notebook.ipynb", dependencies=web.need("reader"))
    def job_notebook_download(request: Request, job_id: str):
        spec = spec_or_404(request, job_id)
        try:
            nb = job_to_notebook(spec, repo)
        except ValueError as e:
            return PlainTextResponse(str(e), status_code=404)
        return Response(nbformat.writes(nb), media_type="application/x-ipynb+json",
                        headers={"Content-Disposition": f'attachment; filename="{spec.id}.ipynb"'})

    @app.post("/jobs/{job_id}/notebook/copy", dependencies=web.need("contributor", csrf=True))
    def job_notebook_copy(request: Request, job_id: str):
        spec = spec_or_404(request, job_id)
        try:
            rel = nbs.copy_into(web.settings.notebooks_dir, COPIES_FOLDER, f"{spec.id}.ipynb",
                                job_to_notebook(spec, repo))
        except (ValueError, OSError) as e:
            return PlainTextResponse(f"Could not copy the notebook: {e}", status_code=400)
        return RedirectResponse(_open_url(rel), status_code=303)
