"""
The Pipelines tab: the built-in run_pipeline.py pipelines, and your own pipelines of jobs and notebooks
(create, edit, run, delete; a pipeline run's steps).
"""

import json
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import PlainTextResponse, RedirectResponse, Response

from jobrunner import pipelines as pl
from jobrunner import targets
from jobrunner.db import ACTIVE_STATUSES, PipelineRow, StepRow
from jobrunner.jobs import JOBS
from jobrunner.pages import Web
from jobrunner.workspace_view import WorkspaceView


def register(app: FastAPI, web: Web) -> None:
    db, settings = web.db, web.settings

    def pipeline_or_404(view: WorkspaceView, pipeline_id: int) -> PipelineRow:
        pipeline = view.pipeline(pipeline_id)
        if pipeline is None:
            raise HTTPException(status_code=404, detail="No such pipeline")
        return pipeline

    def list_page(request: Request, status_code: int = 200, error: Optional[str] = None):
        view = web.view(request)
        last = view.last_runs()
        yours = [{"row": p, "chips": pl.definition_chips(view.steps(p), db, settings),
                  "last": last.get(f"pipeline:{p.id}")} for p in view.pipelines()]
        return web.render(request, "pipelines.html", status_code, active="/pipelines",
                          groups=view.job_groups("pipelines"),
                          view="pipelines", collapsible=False, yours=yours, error=error)

    def editor(request: Request, pipeline_id: Optional[int], name: str, description: str,
               rows: List[Dict[str, str]], status_code: int = 200, error: Optional[str] = None):
        view = web.view(request)
        job_groups = [(group, items) for group, items in view.target_groups()
                      if group in {name for name, _, _ in targets.BUILT_IN_GROUPS}]
        known_jobs = {value for _, items in job_groups for value, _ in items}
        return web.render(request, "pipeline_edit.html", status_code, active="/pipelines", pipeline_id=pipeline_id,
                          pipeline_name=name, description=description, rows=rows, error=error, job_groups=job_groups,
                          known_jobs=known_jobs, notebooks=view.notebook_names(),
                          titles={r["target"]: view.title(r["target"]) for r in rows})

    @app.get("/pipelines", dependencies=web.need("reader"))
    def pipelines_page(request: Request):
        return list_page(request)

    @app.get("/pipelines/new", dependencies=web.need("contributor"))
    def new_pipeline(request: Request, notebook: str = ""):
        first = pl.DEFAULT_STEP
        if notebook:
            try:
                web.view(request).notebook_path(notebook)
                first = StepRow("notebook", notebook, {}, targets.NOTEBOOK_TIMEOUT_MIN)
            except ValueError:
                pass
        return editor(request, None, "", "", [pl.row_of(first)])

    def steps_page(request: Request, target: str, title: str, description: str, steps: List[Dict[str, Any]],
                   builtin: bool, edit_url: Optional[str] = None):
        return web.render(request, "pipeline_view.html", active="/pipelines", target=target, title=title,
                          description=description, steps=steps, builtin=builtin, edit_url=edit_url,
                          run_url=f"/jobs/{target}/run" if builtin else f"{edit_url}/run",
                          last=web.view(request).last_runs().get(target))

    @app.get("/pipelines/builtin/{job_id}", dependencies=web.need("reader"))
    def builtin_steps(request: Request, job_id: str):
        try:
            steps = web.view(request).builtin_steps(job_id)
        except ValueError:
            raise HTTPException(status_code=404, detail="No such pipeline") from None
        spec = JOBS[job_id]
        return steps_page(request, job_id, spec.title, spec.description, [pl.job_step(step) for step in steps], True)

    @app.get("/pipelines/{pipeline_id}/steps", dependencies=web.need("reader"))
    def pipeline_steps_page(request: Request, pipeline_id: int):
        view = web.view(request)
        pipeline = pipeline_or_404(view, pipeline_id)
        return steps_page(request, f"pipeline:{pipeline.id}", pipeline.name, pipeline.description,
                          pl.definition_steps(view.steps(pipeline), db, settings), False,
                          f"/pipelines/{pipeline.id}")

    @app.get("/pipelines/{pipeline_id}", dependencies=web.need("reader"))
    def edit_pipeline(request: Request, pipeline_id: int):
        view = web.view(request)
        pipeline = pipeline_or_404(view, pipeline_id)
        return editor(request, pipeline.id, pipeline.name, pipeline.description,
                      [pl.row_of(step) for step in view.steps(pipeline)])

    async def save(request: Request, pipeline_id: Optional[int]):
        form = await request.form()
        fields = {k: str(v) for k, v in form.items()}
        name, description = fields.get("name", ""), fields.get("description", "").strip()[:300]
        action = fields.get("action", "save")
        if action != "save":
            rows = pl.apply_action(pl.form_rows(fields), action, new_item=pl.row_of(pl.DEFAULT_STEP))
            return editor(request, pipeline_id, name, description, rows)
        try:
            steps = pl.steps_from_form(fields)
            (await run_in_threadpool(web.view, request)).check_steps(steps)
            steps = pl.validate_pipeline(name, steps, db, settings, pipeline_id)
            db.save_pipeline(pipeline_id, name.strip(), description, steps)
        except ValueError as e:
            return editor(request, pipeline_id, name, description, pl.form_rows(fields), 400, error=str(e))
        return RedirectResponse("/pipelines", status_code=303)

    @app.post("/pipelines", dependencies=web.need("contributor", csrf=True))
    async def create_pipeline(request: Request):
        return await save(request, None)

    @app.post("/pipelines/{pipeline_id}", dependencies=web.need("contributor", csrf=True))
    async def update_pipeline(request: Request, pipeline_id: int):
        pipeline_or_404(await run_in_threadpool(web.view, request), pipeline_id)
        return await save(request, pipeline_id)

    @app.post("/pipelines/{pipeline_id}/delete", dependencies=web.need("contributor", csrf=True))
    def delete_pipeline(request: Request, pipeline_id: int):
        pipeline = pipeline_or_404(web.view(request), pipeline_id)
        used = db.schedules_for(f"pipeline:{pipeline.id}")
        if used:
            message = f"{pipeline.name} is used by schedule {used[0].name}: delete or change that schedule first"
            if request.headers.get("HX-Request"):
                return PlainTextResponse(message, status_code=400)
            return list_page(request, 400, error=message)
        db.delete_pipeline(pipeline.id)
        if request.headers.get("HX-Request"):
            return Response(status_code=204, headers={"HX-Redirect": "/pipelines"})
        return RedirectResponse("/pipelines", status_code=303)

    @app.post("/pipelines/{pipeline_id}/run", dependencies=web.need("writer", csrf=True))
    def run_pipeline(request: Request, pipeline_id: int):
        pipeline = pipeline_or_404(web.view(request), pipeline_id)
        try:
            run_id = web.queue.enqueue(f"pipeline:{pipeline.id}", {}, "manual", started_by=request.state.user.name)
        except ValueError as e:
            return PlainTextResponse(str(e), status_code=400)
        if request.headers.get("HX-Request"):
            return Response(status_code=204, headers={"HX-Trigger": json.dumps({"showToast": f"Queued: {pipeline.name}"})})
        return RedirectResponse(f"/runs/{run_id}", status_code=303)

    @app.post("/pipelines/{pipeline_id}/steps", dependencies=web.need("contributor", csrf=True))
    async def add_notebook_step(request: Request, pipeline_id: int):
        rel = str((await request.form()).get("path", ""))
        view = await run_in_threadpool(web.view, request)
        pipeline = pipeline_or_404(view, pipeline_id)
        try:
            view.notebook_path(rel)
            steps = view.steps(pipeline) + [StepRow("notebook", rel, {}, targets.NOTEBOOK_TIMEOUT_MIN)]
            db.save_pipeline(pipeline.id, pipeline.name, pipeline.description, steps)
        except ValueError as e:
            return PlainTextResponse(str(e), status_code=400)
        return RedirectResponse(f"/pipelines/{pipeline.id}", status_code=303)

    @app.get("/runs/{run_id}/partials/steps", dependencies=web.need("reader"))
    def run_steps_partial(request: Request, run_id: str):
        view = web.view(request)
        run = view.run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Not a pipeline run")
        if run.spec is not None:
            steps = view.run_steps(run)
        elif view.is_builtin_pipeline(run.job_id):
            _, parsed = view.builtin_run_steps(run)
            steps = pl.builtin_step_rows(run.id, parsed)
        else:
            raise HTTPException(status_code=404, detail="Not a pipeline run")
        return web.render(request, "partials/pipeline_steps.html", run=run, run_active=run.status in ACTIVE_STATUSES,
                          steps=steps)

