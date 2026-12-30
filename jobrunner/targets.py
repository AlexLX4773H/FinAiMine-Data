"""
Run targets: one string names what a run or a schedule starts, so runs.job_id and schedules.job_id
keep their columns.

    <job_id>                   a job from jobrunner/jobs.py (as before)
    pipeline:<id>              one of your pipelines (ordered steps)
    notebook:<relative path>   a notebook in the shared folder, run with papermill
"""

import re
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Dict, List, Mapping, Tuple

from config.markets import MarketId
from jobrunner import jobs
from jobrunner.config import Settings
from jobrunner.db import Db, StepRow
from jobrunner.notebooks import list_notebooks, resolve_notebook

NOTEBOOK_TIMEOUT_MIN = 60.0
MAX_NOTEBOOK_PARAMS = 20
MAX_PARAM_VALUE = 500

_JOB_ID_RE = re.compile(r"^[A-Za-z0-9_]+$")
_PARAM_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,40}$")


@dataclass(frozen=True)
class Target:
    kind: str  # "job", "pipeline" or "notebook"
    ref: str  # the job id, the pipeline id, or the notebook's relative path
    title: str
    timeout_min: float


def parse(target: str) -> Tuple[str, str]:
    """('job', id) / ('pipeline', '3') / ('notebook', 'a/b.ipynb'). ValueError for anything else."""
    target = target or ""
    if target.startswith("pipeline:"):
        ref = target[len("pipeline:"):]
        if not ref.isdigit() or int(ref) < 1:
            raise ValueError(f"invalid pipeline target: {target!r}")
        return "pipeline", ref
    if target.startswith("notebook:"):
        ref = target[len("notebook:"):]
        if not ref:
            raise ValueError("invalid notebook target: no path")
        return "notebook", ref
    if not _JOB_ID_RE.match(target):
        raise ValueError(f"invalid target: {target!r}")
    return "job", target


def step_target(step: StepRow) -> str:
    """The run target of a pipeline step."""
    return step.target if step.kind == "job" else f"notebook:{step.target}"


def market_of(target: str) -> MarketId:
    """The country a run works for: its job's. Notebooks and pipelines are India's; a pipeline's steps have their own."""
    kind, ref = parse(target)
    spec = jobs.JOBS.get(ref) if kind == "job" else None
    return spec.market if spec else "IN"


def _notebook_title(ref: str) -> str:
    return PurePosixPath(ref).name or ref


def resolve(target: str, db: Db, settings: Settings) -> Target:
    """What the target runs, its title and timeout. ValueError if it doesn't exist (any more)."""
    kind, ref = parse(target)
    if kind == "job":
        if ref not in {j.id for j in jobs.available_jobs(settings.repo_dir)}:
            raise ValueError(f"unknown job: {ref}")
        spec = jobs.JOBS[ref]
        return Target("job", ref, spec.title, spec.timeout_min)
    if kind == "pipeline":
        pipeline = db.get_pipeline(int(ref))
        if pipeline is None:
            raise ValueError(f"unknown pipeline: {ref}")
        total = sum(step.timeout_min for step in db.get_steps(pipeline.id))
        return Target("pipeline", ref, pipeline.name, total)
    resolve_notebook(settings.notebooks_dir, ref)  # NotebookPathError (a ValueError): bad path or missing
    return Target("notebook", ref, _notebook_title(ref), NOTEBOOK_TIMEOUT_MIN)


def validate_notebook_params(params: Mapping[str, str]) -> Dict[str, str]:
    """Papermill parameters: names like Python variables, values up to 500 characters, at most 20."""
    if len(params) > MAX_NOTEBOOK_PARAMS:
        raise ValueError(f"at most {MAX_NOTEBOOK_PARAMS} parameters")
    clean: Dict[str, str] = {}
    for key, raw in params.items():
        key = str(key)
        if not _PARAM_KEY_RE.match(key):
            raise ValueError(f"invalid parameter name: {key!r} (letters, digits and _; not starting with a digit)")
        value = "" if raw is None else str(raw)
        if "\x00" in value or len(value) > MAX_PARAM_VALUE:
            raise ValueError(f"invalid value for {key}: at most {MAX_PARAM_VALUE} characters")
        clean[key] = value
    return clean


def validate_target_params(target: Target, params: Mapping[str, str]) -> Dict[str, str]:
    if target.kind == "job":
        return jobs.validate_params(target.ref, params)
    if target.kind == "notebook":
        return validate_notebook_params(params)
    if any(str(v or "").strip() for v in params.values()):
        raise ValueError("a pipeline takes no parameters (set them on its steps)")
    return {}


def parse_params_text(text: str) -> Dict[str, str]:
    """`key=value` lines (blank lines skipped) into a dict; the value keeps any further '='."""
    params: Dict[str, str] = {}
    for number, line in enumerate((text or "").splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        if "=" not in line:
            raise ValueError(f"line {number}: use key=value")
        key, value = line.split("=", 1)
        params[key.strip()] = value.strip()
    return params


def child_argv(target: Target, params: Mapping[str, str], run_id: str, settings: Settings) -> List[str]:
    """The exact command for a job or notebook run (no shell). A pipeline has none: its steps do."""
    if target.kind == "job":
        return jobs.build_argv(target.ref, params, settings.lock_path, settings.lock_wait_s)
    if target.kind == "notebook":
        path = resolve_notebook(settings.notebooks_dir, target.ref)
        output = settings.notebook_runs_dir / f"{run_id}.ipynb"
        argv = [*jobs.flock_prefix(settings.lock_path, settings.lock_wait_s),
                "python", "-m", "papermill", str(path), str(output), "--cwd", str(path.parent),
                "--log-output", "--no-progress-bar"]
        for key, value in validate_notebook_params(params).items():
            argv += ["-r", key, value]
        return argv
    raise ValueError("a pipeline has no single command")


# Name, country, and whether it holds the built-in pipelines or the other jobs.
BUILT_IN_GROUPS: Tuple[Tuple[str, MarketId, bool], ...] = (
    ("Jobs", "IN", False), ("Built-in pipelines", "IN", True),
    ("US jobs", "US", False), ("US built-in pipelines", "US", True),
)


def all_targets(db: Db, settings: Settings) -> List[Tuple[str, List[Tuple[str, str]]]]:
    """Everything a schedule or a pipeline step can start, as (group, [(target, label)]); empty groups left out."""
    available = jobs.available_jobs(settings.repo_dir)

    def of(market: MarketId, pipelines: bool) -> List[Tuple[str, str]]:
        return [(j.id, j.title) for j in available if j.market == market and j.is_pipeline == pipelines]

    groups = [
        *((name, of(market, pipelines)) for name, market, pipelines in BUILT_IN_GROUPS),
        ("Your pipelines", [(f"pipeline:{p.id}", p.name) for p in db.list_pipelines()]),
        ("Notebooks", [(f"notebook:{rel}", rel) for rel in list_notebooks(settings.notebooks_dir)]),
    ]
    return [(name, items) for name, items in groups if items]


def title_when_gone(target: str) -> str:
    """The name of a target that no longer exists, from the target alone. Never raises."""
    try:
        kind, ref = parse(target)
    except ValueError:
        return target
    if kind == "pipeline":
        return f"Pipeline {ref} (deleted)"
    return _notebook_title(ref) if kind == "notebook" else ref


def title_of(target: str, db: Db, settings: Settings) -> str:
    """A readable name for any target string, including ones that no longer exist. Never raises."""
    try:
        kind, ref = parse(target)
        if kind == "job":
            spec = jobs.JOBS.get(ref)
            return spec.title if spec else title_when_gone(target)
        if kind == "pipeline":
            pipeline = db.get_pipeline(int(ref))
            return pipeline.name if pipeline else title_when_gone(target)
        return _notebook_title(ref)
    except Exception:
        return target
