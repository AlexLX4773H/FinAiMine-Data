"""
Your pipelines: ordered steps (a job or a notebook each). This module turns the editor's form into
steps, applies the ↑ ↓ ✕ + buttons, validates a pipeline before it is saved, and lays out the steps
of a pipeline run.

Form fields of step i: steps-{i}-kind, steps-{i}-target-job, steps-{i}-target-notebook (both are
rendered; the kind decides which is used, so the editor needs no JavaScript), steps-{i}-params
(key=value lines) and steps-{i}-timeout (minutes).
"""

import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, TypeVar

from config import store
from config.markets import MARKETS
from jobrunner import jobs, targets
from jobrunner.config import Settings
from jobrunner.db import Db, RunRow, StepRow
from jobrunner.labels import NOT_STARTED, STATUS_LABELS
from jobrunner.notebooks import resolve_notebook
from jobrunner.run_steps import ParsedRunSteps

DEFAULT_STEP = StepRow("job", "ingest_prices", {}, 30)
KINDS = ("job", "notebook")
MAX_NAME = 80
MIN_TIMEOUT, MAX_TIMEOUT = 1, 600

T = TypeVar("T")
_KIND_FIELD = re.compile(r"^steps-(\d+)-kind$")


def _indexes(form: Mapping[str, Any]) -> List[int]:
    return sorted({int(m.group(1)) for key in form for m in [_KIND_FIELD.match(key)] if m})


def form_rows(form: Mapping[str, Any]) -> List[Dict[str, str]]:
    """The steps exactly as typed (for re-showing the editor), ordered by index."""
    rows = []
    for i in _indexes(form):
        kind = str(form.get(f"steps-{i}-kind", "job"))
        rows.append({
            "kind": kind,
            "target": str(form.get(f"steps-{i}-target-{kind}", "") or form.get(f"steps-{i}-target", "")),
            "params": str(form.get(f"steps-{i}-params", "")),
            "timeout": str(form.get(f"steps-{i}-timeout", "")).strip(),
        })
    return rows


def row_of(step: StepRow) -> Dict[str, str]:
    return {"kind": step.kind, "target": step.target,
            "params": "\n".join(f"{k}={v}" for k, v in step.params.items()), "timeout": f"{step.timeout_min:g}"}


def steps_from_form(form: Mapping[str, Any]) -> List[StepRow]:
    """The steps of the editor form. ValueError for params that aren't key=value or a timeout that isn't a number."""
    steps = []
    for number, row in enumerate(form_rows(form), start=1):
        try:
            params = targets.parse_params_text(row["params"])
        except ValueError as e:
            raise ValueError(f"step {number}: {e}") from None
        try:
            timeout = float(row["timeout"])
        except ValueError:
            raise ValueError(f"step {number}: timeout must be a number of minutes "
                             f"({MIN_TIMEOUT}–{MAX_TIMEOUT})") from None
        steps.append(StepRow(row["kind"], row["target"], params, timeout))
    return steps


def apply_action(steps: Sequence[T], action: str, new_item: Optional[T] = None) -> List[T]:
    """add / up:i / down:i / remove:i on a copy of the list. Anything else, or a move past an end, does nothing."""
    items = list(steps)
    if action == "add":
        items.append(new_item if new_item is not None else DEFAULT_STEP)
        return items
    verb, _, raw = action.partition(":")
    if not raw.isdigit() or int(raw) >= len(items):
        return items
    i = int(raw)
    if verb == "remove":
        del items[i]
    elif verb == "up" and i > 0:
        items[i - 1], items[i] = items[i], items[i - 1]
    elif verb == "down" and i < len(items) - 1:
        items[i + 1], items[i] = items[i], items[i + 1]
    return items


def validate_pipeline(name: str, steps: Sequence[StepRow], db: Db, settings: Settings,
                      pipeline_id: Optional[int] = None) -> List[StepRow]:
    """The steps with their parameters cleaned. ValueError (shown to the user) for anything that can't run."""
    name = (name or "").strip()
    if not name:
        raise ValueError("the pipeline needs a name")
    if len(name) > MAX_NAME:
        raise ValueError(f"the name is too long ({MAX_NAME} characters at most)")
    if any(p.name == name and p.id != pipeline_id for p in db.list_pipelines()):
        raise ValueError(f"a pipeline called {name} already exists")
    if not steps:
        raise ValueError("add at least one step")
    clean = []
    for number, step in enumerate(steps, start=1):
        try:
            if step.kind not in KINDS:
                raise ValueError(f"unknown step kind: {step.kind!r}")
            if not MIN_TIMEOUT <= step.timeout_min <= MAX_TIMEOUT:
                raise ValueError(f"timeout must be {MIN_TIMEOUT}–{MAX_TIMEOUT} minutes")
            resolved = targets.resolve(targets.step_target(step), db, settings)
            params = targets.validate_target_params(resolved, step.params)
        except ValueError as e:
            raise ValueError(f"step {number}: {e}") from None
        clean.append(StepRow(step.kind, step.target, params, float(step.timeout_min)))
    return clean


def step_state(step: StepRow, settings: Settings) -> str:
    """"ok", or "missing" when the step's notebook (or job) no longer exists."""
    if step.kind == "notebook":
        try:
            resolve_notebook(settings.notebooks_dir, step.target)
        except ValueError:
            return "missing"
        return "ok"
    return "ok" if step.target in jobs.JOBS else "missing"


def definition_chips(steps: Sequence[StepRow], db: Db, settings: Settings) -> List[Dict[str, Any]]:
    """A saved pipeline's steps as chips (title, and whether its target is missing)."""
    return [{"icon": "", "title": targets.title_of(targets.step_target(step), db, settings), "css": "",
             "href": None, "missing": step_state(step, settings) == "missing"} for step in steps]


# Jobs that follow another source's switch.
_SWITCH_OF = {"profile": "fundamentals"}


def _switched_off(spec: jobs.JobSpec) -> bool:
    """Is this ingest job's source switched off on its country's Config page? (The job then does nothing.)"""
    job_id = spec.id.removeprefix(jobs.US_PREFIX)
    if not job_id.startswith("ingest_"):
        return False
    name = job_id.removeprefix("ingest_")
    try:
        source = getattr(store.load("ingestion", market=MARKETS[spec.market]).sources, _SWITCH_OF.get(name, name), None)
    except (store.ConfigError, OSError):
        return False
    return source is not None and not source.enabled


def job_step(spec: jobs.JobSpec) -> Dict[str, Any]:
    return {"title": spec.title, "description": spec.description, "params": {}, "missing": False,
            "href": f"/jobs/{spec.id}/notebook", "off": _switched_off(spec)}


def definition_steps(steps: Sequence[StepRow], db: Db, settings: Settings) -> List[Dict[str, Any]]:
    """A saved pipeline's steps in order, with what each one does."""
    rows = []
    for step in steps:
        missing = step_state(step, settings) == "missing"
        if step.kind == "job" and not missing:
            row = job_step(jobs.JOBS[step.target])
        else:
            row = {"title": targets.title_of(targets.step_target(step), db, settings), "href": None, "off": False,
                   "description": f"Notebook {step.target}" if step.kind == "notebook" else "", "missing": missing}
        rows.append({**row, "params": step.params})
    return rows


def run_steps(parent: RunRow, children: Sequence[RunRow]) -> List[Dict[str, Any]]:
    """A pipeline run's steps from its snapshot, each with its run (None until it starts)."""
    by_index = {c.step_index: c for c in children}
    rows = []
    for index, step in enumerate((parent.spec or {}).get("steps", [])):
        run = by_index.get(index)
        kind = step.get("kind", "job")
        target = step.get("target", "")
        if kind == "job" and target in jobs.JOBS:
            description = jobs.JOBS[target].description
        elif kind == "notebook":
            description = f"Notebook {target}"
        else:
            description = ""
        icon, text, css = STATUS_LABELS.get(run.status, NOT_STARTED) if run else NOT_STARTED
        rows.append({
            "number": index + 1,
            "id": str(index + 1),
            "title": step.get("title") or target,
            "description": description,
            "status": run.status if run else "WAITING",
            "duration_s": "",
            "duration_text": "—",
            "run": run,
            "icon": icon,
            "text": text,
            "css": css,
            "started": bool(run and run.status != "SKIPPED"),
            "href": f"/runs/{run.id}" if run and run.status != "SKIPPED" else None,
            "message": run.message if run else None,
            "missing": False,
        })
    return rows


def builtin_step_rows(run_id: str, parsed: ParsedRunSteps) -> List[Dict[str, Any]]:
    """Rows for a built-in pipeline run's jobs table, shaped like `run_steps`."""
    return [
        {
            "number": s.number,
            "id": s.id,
            "title": s.title,
            "description": s.description,
            "status": s.status,
            "duration_s": "" if s.duration_s is None else str(s.duration_s),
            "duration_text": s.duration_text,
            "run": None,
            "icon": s.icon,
            "text": s.label,
            "css": s.css,
            "started": s.started,
            "href": f"/runs/{run_id}?step={s.id}" if s.started else None,
            "message": None,
            "missing": False,
        }
        for s in parsed.steps
    ]
