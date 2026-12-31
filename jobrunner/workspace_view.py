"""What one account may see of the Data workspace: every page gets its lists and items from here.

For an account that may see US stocks each method returns what there is. For any other, items of the US are left out
of lists, counts and totals, and asking for one answers exactly like asking for something that doesn't exist. The
decisions themselves are in jobrunner.us_access. Take a view from ``web.view(request)`` and keep it for one request.
"""

from collections.abc import Callable, Sequence
from dataclasses import replace
from functools import cached_property
from pathlib import Path
from typing import Any, Optional

from config import settings as cfg
from jobrunner import notebooks as nbs
from jobrunner import pipelines as pl
from jobrunner import targets
from jobrunner.config import Settings
from jobrunner.db import ACTIVE_STATUSES, Db, HiddenRuns, PipelineRow, QueryRow, RunRow, ScheduleRow, StepRow
from jobrunner.jobs import JOBS, JobGroup, JobSpec, available_jobs, group_jobs, pipeline_steps
from jobrunner.run_steps import ParsedRunSteps, parse_run_steps, read_log_lines
from jobrunner.sql_engine import QueryResult
from jobrunner.storage import DirectoryListing, list_directory
from jobrunner.us_access import NAMES_US, UsRules, allowed, job_side, table_is_us
from jobrunner.users import CurrentUser
from jobrunner.wiki import build_catalog
from workspace.catalog import workspace_paths

ANOTHER_JOB = "Another job is running"


class WorkspaceView:
    def __init__(self, user: Optional[CurrentUser], db: Db, settings: Settings, queue: Any, sql_engine: Any) -> None:
        self.sees_us = allowed(user)
        self._db = db
        self._settings = settings
        self._queue = queue
        self._sql = sql_engine

    @cached_property
    def _rules(self) -> UsRules:
        return UsRules(self._db, self._settings)

    # ------------------------------------------------------------ tables and files
    def tables(self) -> dict[str, str]:
        """Table key -> folder."""
        return {key: path for key, path in workspace_paths().items() if self.sees_us or not table_is_us(key)}

    def warehouse_folder(self, rel: str) -> DirectoryListing:
        return list_directory(Path(cfg.DELTA_WAREHOUSE_PATH), rel, root_label="delta_warehouse",
                              table_paths=self.tables(), hidden=self._if_filtering(self._named_us))

    def notebooks_folder(self, rel: str) -> DirectoryListing:
        return list_directory(self._settings.notebooks_dir, rel, root_label="notebooks",
                              hidden=self._if_filtering(self._notebook_file_hidden))

    def _if_filtering(self, hidden: Callable[[Path, str], bool]) -> Optional[Callable[[Path, str], bool]]:
        return None if self.sees_us else hidden

    @staticmethod
    def _named_us(path: Path, rel: str) -> bool:
        return bool(NAMES_US.search(rel))

    def _notebook_file_hidden(self, path: Path, rel: str) -> bool:
        if path.is_dir():
            return self._notebook_folder_hidden(rel)
        return self._named_us(path, rel) or (path.suffix == ".ipynb" and self._rules.notebook(rel) == "us")

    def _notebook_folder_hidden(self, rel: str) -> bool:
        """A folder with a US name, or with notebooks that are all about the US. An empty folder stays."""
        if not rel:
            return False
        inside = nbs.list_notebooks(Path(self._settings.notebooks_dir) / rel)
        return bool(NAMES_US.search(rel) or inside and all(self._rules.notebook(f"{rel}/{n}") == "us" for n in inside))

    # ------------------------------------------------------------ notebooks
    def notebook_tree(self) -> nbs.Folder:
        tree = nbs.tree(self._settings.notebooks_dir)
        return tree if self.sees_us else self._without_us(tree)

    def _without_us(self, folder: nbs.Folder) -> nbs.Folder:
        return replace(folder,
                       folders=[self._without_us(f) for f in folder.folders if not self._notebook_folder_hidden(f.rel)],
                       notebooks=[n for n in folder.notebooks if self._rules.notebook(n.rel) != "us"])

    def notebook_names(self) -> list[str]:
        names = nbs.list_notebooks(self._settings.notebooks_dir)
        return names if self.sees_us else [name for name in names if self._rules.notebook(name) != "us"]

    def notebook_path(self, rel: str) -> Path:
        """The file of a notebook. NotebookPathError when there is none this account can see."""
        path = nbs.resolve_notebook(self._settings.notebooks_dir, rel)
        if not self.sees_us and self._rules.notebook(rel) == "us":
            raise nbs.NotebookPathError(f"notebook not found: {rel}")
        return path

    def notebooks_zip(self, folder: str) -> bytes:
        root = self._settings.notebooks_dir
        if self.sees_us:
            return nbs.export_zip_bytes(root, folder)
        path, top = nbs.resolve_folder(root, folder), Path(root).resolve()
        if path != top and self._notebook_folder_hidden(path.relative_to(top).as_posix()):
            raise nbs.NotebookPathError(f"folder not found: {folder}")
        return nbs.export_zip_bytes(root, folder, keep=lambda file: self._rules.notebook_at(file) != "us")

    # ------------------------------------------------------------ jobs and pipelines
    def jobs(self) -> list[JobSpec]:
        return [spec for spec in available_jobs(self._settings.repo_dir) if self._job_visible(spec.id)]

    def job(self, job_id: str) -> Optional[JobSpec]:
        return next((spec for spec in self.jobs() if spec.id == job_id), None)

    def _job_visible(self, job_id: str) -> bool:
        return self.sees_us or job_side(job_id) != "us"

    def job_groups(self, view: str) -> list[JobGroup]:
        """The Jobs page shows every group but the two of pipelines; the Pipelines tab shows only those."""
        return group_jobs([spec for spec in self.jobs() if spec.is_pipeline == (view == "pipelines")], self.last_runs())

    def builtin_steps(self, job_id: str) -> list[JobSpec]:
        """The jobs of a built-in pipeline. ValueError when there is none this account can see."""
        if not self._job_visible(job_id):
            raise ValueError(f"not a built-in pipeline: {job_id}")
        return pipeline_steps(job_id)

    def pipelines(self) -> list[PipelineRow]:
        return [row for row in self._db.list_pipelines() if self._target_visible(f"pipeline:{row.id}")]

    def pipeline(self, pipeline_id: int) -> Optional[PipelineRow]:
        row = self._db.get_pipeline(pipeline_id)
        return row if row is not None and self._target_visible(f"pipeline:{row.id}") else None

    def steps(self, pipeline: PipelineRow) -> list[StepRow]:
        return self._db.get_steps(pipeline.id)

    # ------------------------------------------------------------ targets and schedules
    def _target_visible(self, target: str) -> bool:
        return self.sees_us or self._rules.target(target) != "us"

    def check_target(self, target: str) -> None:
        """Before a target from a form is saved or started: ValueError as for one that doesn't exist."""
        if self._target_visible(target):
            return
        kind, ref = targets.parse(target)
        raise ValueError(f"notebook not found: {ref}" if kind == "notebook" else f"unknown {kind}: {ref}")

    def check_steps(self, steps: Sequence[StepRow]) -> None:
        for number, step in enumerate(steps, start=1):
            try:
                self.check_target(targets.step_target(step))
            except ValueError as e:
                raise ValueError(f"step {number}: {e}") from None

    def target_groups(self) -> list[tuple[str, list[tuple[str, str]]]]:
        """Everything a schedule or a pipeline step can start, as (group, [(target, label)])."""
        groups = [(name, [item for item in items if self._target_visible(item[0])])
                  for name, items in targets.all_targets(self._db, self._settings)]
        return [(name, items) for name, items in groups if items]

    def title(self, target: str) -> str:
        """A readable name for a target. A hidden one reads like one that is gone."""
        if self._target_visible(target):
            return targets.title_of(target, self._db, self._settings)
        return targets.title_when_gone(target)

    def schedules(self) -> list[ScheduleRow]:
        return [row for row in self._db.list_schedules() if self._schedule_visible(row)]

    def schedule(self, schedule_id: int) -> Optional[ScheduleRow]:
        row = self._db.get_schedule(schedule_id)
        return row if row is not None and self._schedule_visible(row) else None

    def _schedule_visible(self, row: ScheduleRow) -> bool:
        return self.sees_us or self._rules.only(row.job_id, row.params) != "us"

    # ------------------------------------------------------------ runs
    @cached_property
    def _hidden_runs(self) -> Optional[HiddenRuns]:
        if self.sees_us:
            return None
        us_jobs = sorted(t for t in self._db.run_targets() if ":" not in t and job_side(t) == "us")
        return HiddenRuns(us_jobs, lambda run: self._rules.run(run) == "us")

    def runs(self, job: str = "", status: str = "", limit: int = 50, offset: int = 0,
             q: str = "") -> list[RunRow]:
        job_titles = {spec.id: spec.title for spec in self.jobs()} if q else None
        return self._db.list_runs(job_id=job or None, status=status or None, limit=limit, offset=offset,
                                  hidden=self._hidden_runs, q=q or None, job_titles=job_titles)

    def last_runs(self) -> dict[str, RunRow]:
        return self._db.last_run_per_job(self._hidden_runs)

    def run(self, run_id: str) -> Optional[RunRow]:
        row = self._db.get_run(run_id)
        return row if row is not None and self.run_visible(row) else None

    def run_visible(self, run: RunRow) -> bool:
        return self.sees_us or self._rules.run(run) != "us"

    def run_steps(self, run: RunRow) -> list[dict[str, Any]]:
        return pl.run_steps(run, self._db.list_steps(run.id))

    def is_builtin_pipeline(self, job_id: str) -> bool:
        spec = JOBS.get(job_id)
        return spec is not None and spec.is_pipeline and self._job_visible(job_id)

    def builtin_run_steps(self, run: RunRow) -> tuple[list[str], ParsedRunSteps]:
        lines = read_log_lines(run.log_path)
        parsed = parse_run_steps(
            lines,
            self.builtin_steps(run.job_id),
            run.status,
            run_started_at=run.started_at,
            run_finished_at=run.finished_at,
        )
        return lines, parsed

    def run_title(self, run: RunRow) -> str:
        """A pipeline run keeps the name it had when it ran (the pipeline may since be renamed or deleted)."""
        return (run.spec or {}).get("name") or self.title(run.job_id)

    def run_context(self, run: RunRow) -> dict[str, Any]:
        """What a run's page shows of it. A step of a pipeline this account can't see looks like a run of its own."""
        is_builtin = self.is_builtin_pipeline(run.job_id)
        context = {
            "run": run,
            "title": self.run_title(run),
            "run_active": run.status in ACTIVE_STATUSES,
            "is_builtin": is_builtin,
            "is_pipeline": is_builtin or run.spec is not None,
            "parent": None,
            "step": None,
        }
        if run.parent_run_id:
            parent = self.run(run.parent_run_id)
            if parent is not None:
                context.update(parent=parent, step_total=len((parent.spec or {}).get("steps", [])),
                               parent_title=self.run_title(parent))
            elif not self.sees_us:
                context["run"] = replace(run, message=None if run.status == "SKIPPED" else run.message)
        return context

    def running(self) -> tuple[Optional[str], Optional[RunRow]]:
        """What runs now, in words, and its run. (ANOTHER_JOB, None) for a run this account can't see."""
        run_id = self._queue.current_run_id
        current = self._db.get_run(run_id) if run_id else None
        if current is None:
            return None, None
        if not self.run_visible(current):
            return ANOTHER_JOB, None
        step = getattr(self._queue, "current_step", None)
        title = self.title(current.job_id)
        return (f"{title} · step {step[0]}/{step[1]}" if step else title), current

    def running_id(self) -> Optional[str]:
        """The id of what runs now, for the API; ANOTHER_JOB for a run this account can't see."""
        run_id = self._queue.current_run_id
        return run_id if run_id is None or self.sees_us or self.run(run_id) is not None else ANOTHER_JOB

    # ------------------------------------------------------------ SQL and wiki
    def queries(self, limit: int) -> list[QueryRow]:
        return self._db.list_queries(limit, include_us=self.sees_us)

    def query_result(self, qid: str) -> Optional[QueryResult]:
        result = self._sql.get(qid)
        if result is None or self.sees_us:
            return result
        copy = replace(result)  # the engine may be filling it in right now (see QueryResult.uses_us)
        return None if copy.uses_us else copy

    def wiki(self) -> list[dict]:
        entries = build_catalog(self._settings, self._db)
        return entries if self.sees_us else [entry for entry in entries if entry["market"] != "us"]
