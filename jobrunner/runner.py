"""
The run queue: one run at a time, each as a child process in its own process group.

The web process never imports pyspark: every job is `flock ... python -m ...` (a notebook is
`flock ... python -m papermill ...`), and the child becomes the Spark driver. Logs go to
<state>/logs/<run_id>.log.

A pipeline run takes one queue slot for all its steps: each step is a child run of its own (own log,
own row with parent_run_id), started one after another; the first step that doesn't succeed ends the
pipeline and the remaining steps are recorded as SKIPPED.
"""

import asyncio
import json
import logging
import os
import signal
import time
import uuid
from collections import deque
from contextlib import suppress
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Deque, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from jobrunner import jobs as jobs_module
from jobrunner import targets
from jobrunner.config import Settings
from jobrunner.db import ACTIVE_STATUSES, INTERRUPTED, Db, RunRow, StepRow, utc_now_iso
from jobrunner.hardening import child_env
from jobrunner.run_steps import parse_end_marker, parse_start_marker
from jobrunner.spark_status import fetch_cluster_status

logger = logging.getLogger(__name__)

# Spark waits for a worker for ever. A job that has none this many looks in a row is stopped. Looks are counted, not
# minutes: the time a sleeping computer loses must not count.
SPARK_LOOK_EVERY_S = 30.0
SPARK_LOOKS = 10


def child_environment(target: str, run_id: str, extra: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
    """The environment of one job or notebook. MARKET is its own country's, whatever the app's environment says."""
    env = {**child_env(), "PYTHONUNBUFFERED": "1", **(extra or {})}
    env["FINAIMINE_JOB_RUN_ID"] = run_id  # lets the job's run state link back to /runs/<id>
    env["MARKET"] = targets.market_of(target)
    if env["MARKET"] != "US":
        env.pop("SEC_CONTACT_EMAIL", None)  # only the US jobs ask the SEC
    return env


class RunQueue:
    def __init__(self, db: Db, settings: Settings, env: Optional[Mapping[str, str]] = None,
                 grace_s: float = 20.0) -> None:
        self.db = db
        self.settings = settings
        self.env = dict(env or {})
        self.grace_s = grace_s
        self._pending: Deque[str] = deque()
        self._argv: Dict[str, List[str]] = {}
        self._timeouts: Dict[str, float] = {}
        self._cancel_requested: Set[str] = set()
        self._current: Optional[str] = None  # the run in the slot: a job, a notebook or a pipeline
        self._current_child: Optional[str] = None  # the running step of a pipeline
        self._step: Optional[Tuple[int, int, str]] = None
        self._proc: Optional[asyncio.subprocess.Process] = None
        self._wake: Optional[asyncio.Event] = None
        self._worker: Optional[asyncio.Task] = None
        self._stopping = False

    # ---------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        self.settings.logs_dir.mkdir(parents=True, exist_ok=True)
        self.settings.lock_path.parent.mkdir(parents=True, exist_ok=True)
        self.settings.notebook_runs_dir.mkdir(parents=True, exist_ok=True)
        self.db.mark_interrupted()
        self._wake = asyncio.Event()
        self._worker = asyncio.create_task(self._work())

    async def stop(self) -> None:
        self._stopping = True  # a job ended by shutdown is recorded as "interrupted by restart"
        if self._proc is not None:
            await self._terminate(self._proc)
        if self._worker is not None:
            self._worker.cancel()
            with suppress(asyncio.CancelledError):
                await self._worker
            self._worker = None

    # ---------------------------------------------------------------- public API
    @property
    def current_run_id(self) -> Optional[str]:
        return self._current

    @property
    def queue_length(self) -> int:
        return len(self._pending)

    @property
    def current_step(self) -> Optional[Tuple[int, int, str]]:
        """(step number from 1, number of steps, step title) while a pipeline runs a step."""
        return self._step

    def enqueue(self, target: str, params: Mapping[str, str], trigger: str, started_by: Optional[str] = None) -> str:
        """
        Validate, record as QUEUED and wake the worker. Raises ValueError for bad input. `target` is a
        job id, "pipeline:<id>" or "notebook:<path>" (jobrunner/targets.py). `started_by` is the user's name.
        """
        resolved = targets.resolve(target, self.db, self.settings)
        clean = targets.validate_target_params(resolved, params)
        run_id = uuid.uuid4().hex[:12]
        argv: Optional[List[str]] = None
        spec: Optional[Dict[str, Any]] = None
        output_path: Optional[str] = None
        if resolved.kind == "pipeline":
            spec = self._pipeline_spec(int(resolved.ref), resolved.title)
        else:
            argv = targets.child_argv(resolved, clean, run_id, self.settings)
            if resolved.kind == "notebook":
                output_path = str(self.settings.notebook_runs_dir / f"{run_id}.ipynb")
        self.db.insert_run(RunRow(
            id=run_id, job_id=target, params=clean, status="QUEUED", trigger=trigger,
            queued_at=utc_now_iso(), log_path=str(self.settings.logs_dir / f"{run_id}.log"),
            output_path=output_path, spec=spec, started_by=started_by,
        ))
        if argv is not None:
            self._argv[run_id] = argv
            self._timeouts[run_id] = resolved.timeout_min
        self._pending.append(run_id)
        if self._wake is not None:
            self._wake.set()
        return run_id

    def _pipeline_spec(self, pipeline_id: int, name: str) -> Dict[str, Any]:
        """The steps as they are now, with their parameters checked: a queued run won't see later edits."""
        steps = self.db.get_steps(pipeline_id)
        if not steps:
            raise ValueError("pipeline has no steps")
        out = []
        for step in steps:
            if step.kind == "job":
                params = jobs_module.validate_params(step.target, step.params)
                title = targets.title_of(step.target, self.db, self.settings)
            else:
                params = targets.validate_notebook_params(step.params)
                title = targets.title_of(f"notebook:{step.target}", self.db, self.settings)
            out.append({"kind": step.kind, "target": step.target, "params": params,
                        "timeout_min": float(step.timeout_min), "title": title})
        return {"pipeline_id": pipeline_id, "name": name, "steps": out}

    async def cancel(self, run_id: str) -> bool:
        """Cancel a queued run, the running run, or a pipeline (by its own id or its running step's id)."""
        if run_id in self._pending:
            self._pending.remove(run_id)
            self._argv.pop(run_id, None)
            self._timeouts.pop(run_id, None)
            self.db.update_run(run_id, status="CANCELLED", message="cancelled by user", finished_at=utc_now_iso())
            return True
        if self._current is not None and run_id in (self._current, self._current_child):
            self._cancel_requested.update(r for r in (self._current, self._current_child) if r)
            if self._proc is not None:
                asyncio.create_task(self._terminate(self._proc))
            return True
        return False

    async def follow_log(self, run_id: str, poll_s: float = 0.5,
                         keep_going: Optional[Callable[[], bool]] = None) -> AsyncIterator[str]:
        """Every line from the start of the log, then new ones until the run has finished."""
        run = self.db.get_run(run_id)
        if run is None:
            return
        path = Path(run.log_path)
        position = 0
        partial = b""
        while True:
            if keep_going is not None and not keep_going():
                return
            current = self.db.get_run(run_id)
            active = current is not None and current.status in ACTIVE_STATUSES
            if path.exists():
                with open(path, "rb") as f:
                    f.seek(position)
                    chunk = f.read()
                    position = f.tell()
                if chunk:
                    pieces = (partial + chunk).split(b"\n")
                    partial = pieces.pop()
                    for piece in pieces:
                        yield piece.decode("utf-8", errors="replace").rstrip("\r")
            if not active:
                if partial:
                    yield partial.decode("utf-8", errors="replace").rstrip("\r")
                return
            await asyncio.sleep(poll_s)

    async def follow_step_log(self, run_id: str, job_id: str, valid_ids: Sequence[str],
                              poll_s: float = 0.5,
                              keep_going: Optional[Callable[[], bool]] = None) -> AsyncIterator[str]:
        """One built-in pipeline job's lines, until the job ends. A failed job's part goes on to the next job or the
        end of the run: when the job stops the pipeline, its traceback comes after the end marker."""
        allowed = set(valid_ids)
        inside = failed = False
        async for line in self.follow_log(run_id, poll_s=poll_s, keep_going=keep_going):
            if not inside:
                start = parse_start_marker(line, allowed)
                if start is not None and start[1] == job_id:
                    inside = True
                    yield line
                continue
            if failed and parse_start_marker(line, allowed) is not None:
                return
            yield line
            end = parse_end_marker(line, allowed)
            if end is not None and end[1] == job_id:
                if end[2] == "done":
                    return
                failed = True

    # ---------------------------------------------------------------- internals
    async def _work(self) -> None:
        assert self._wake is not None
        while True:
            if not self._pending:
                self._wake.clear()
                await self._wake.wait()
                continue
            run_id = self._pending.popleft()
            argv = self._argv.pop(run_id, None)
            run = self.db.get_run(run_id)
            if run is None or run.status != "QUEUED":
                continue
            try:
                if run.spec is not None:
                    await self._execute_pipeline(run)
                elif argv is not None:
                    await self._execute(run, argv)
            except Exception as e:  # one broken run (e.g. its log can't be opened) must not stop the queue
                logger.exception("Run %s failed inside the job runner", run_id)
                self._record_internal_error(run_id, e)
                if self._current_child:
                    self._record_internal_error(self._current_child, e)
                self._current = self._current_child = self._step = None
                self._proc = None

    def _record_internal_error(self, run_id: str, error: Exception) -> None:
        try:
            current = self.db.get_run(run_id)
            if current is not None and (current.status in ACTIVE_STATUSES
                                        or (current.status == "FAILED" and not current.message)):
                self.db.update_run(run_id, status="FAILED", finished_at=current.finished_at or utc_now_iso(),
                                   message=f"internal error: {type(error).__name__}")
        except Exception:
            logger.exception("Could not record the failure of run %s", run_id)

    async def _execute(self, run: RunRow, argv: List[str]) -> None:
        """A job or notebook run on its own."""
        timeout_min = self._timeouts.pop(run.id, None)
        if timeout_min is None:
            spec = jobs_module.JOBS.get(run.job_id)
            timeout_min = spec.timeout_min if spec else targets.NOTEBOOK_TIMEOUT_MIN
        self._current = run.id
        try:
            await self._run_child(run, argv, timeout_min)
        finally:
            self._current = None

    async def _execute_pipeline(self, parent: RunRow) -> None:
        """Run the snapshotted steps in order; stop at the first one that doesn't succeed."""
        steps = parent.spec["steps"]
        total = len(steps)
        started = time.monotonic()
        self._current = parent.id
        self.db.update_run(parent.id, status="RUNNING", started_at=utc_now_iso())
        status: Optional[str] = None
        message: Optional[str] = None
        try:
            with open(parent.log_path, "a", encoding="utf-8") as log:
                log.write(f"# run={parent.id} pipeline={parent.spec.get('name', '')!r} trigger={parent.trigger} "
                          f"steps={total} started={utc_now_iso()}\n")
                log.flush()
                for index, step in enumerate(steps):
                    if status is None and parent.id in self._cancel_requested:
                        status, message = "CANCELLED", "cancelled by user"
                    elif status is None and self._stopping:
                        status, message = "FAILED", INTERRUPTED
                    if status is not None:
                        self._insert_step(parent, index, step, "SKIPPED", finished=True,
                                          message="skipped: an earlier step didn't succeed")
                        continue
                    child = self._insert_step(parent, index, step, "QUEUED")
                    self._current_child = child.id
                    self._step = (index + 1, total, step["title"])
                    log.write(f"# step {index + 1}/{total} {step['title']} → run {child.id}\n")
                    log.flush()
                    try:
                        resolved = targets.resolve(child.job_id, self.db, self.settings)
                        argv = targets.child_argv(resolved, step["params"], child.id, self.settings)
                    except ValueError as e:  # the job or notebook is gone: record why, start nothing
                        self.db.update_run(child.id, status="FAILED", finished_at=utc_now_iso(), message=str(e))
                        child_status = "FAILED"
                    else:
                        child_status = await self._run_child(child, argv, float(step["timeout_min"]))
                    finally:
                        self._current_child = None
                        self._step = None
                    if child_status == "SUCCEEDED":
                        continue
                    if child_status == "CANCELLED" or parent.id in self._cancel_requested:
                        status, message = "CANCELLED", "cancelled by user"
                    elif self._stopping:
                        status, message = "FAILED", INTERRUPTED
                    else:
                        word = "timed out" if child_status == "TIMED_OUT" else "failed"
                        status, message = "FAILED", f"step {index + 1} ({step['title']}) {word}"
                if status is None:
                    status = "SUCCEEDED"
                log.write(f"# finished status={status} duration={round(time.monotonic() - started)}s\n")
        finally:
            if status is None:
                status, message = "FAILED", INTERRUPTED if self._stopping else message
            self.db.update_run(parent.id, status=status, finished_at=utc_now_iso(), message=message)
            self._cancel_requested.discard(parent.id)
            self._current = self._current_child = self._step = None

    def _insert_step(self, parent: RunRow, index: int, step: Mapping[str, Any], status: str,
                     finished: bool = False, message: Optional[str] = None) -> RunRow:
        target = targets.step_target(StepRow(step["kind"], step["target"], step["params"], step["timeout_min"]))
        run_id = uuid.uuid4().hex[:12]
        now = utc_now_iso()
        row = RunRow(
            id=run_id, job_id=target, params=dict(step["params"]), status=status, trigger=parent.trigger,
            queued_at=now, log_path=str(self.settings.logs_dir / f"{run_id}.log"),
            finished_at=now if finished else None, message=message, parent_run_id=parent.id, step_index=index,
            started_by=parent.started_by,
            output_path=(str(self.settings.notebook_runs_dir / f"{run_id}.ipynb")
                         if step["kind"] == "notebook" else None),
        )
        self.db.insert_run(row)
        return row

    async def _run_child(self, run: RunRow, argv: List[str], timeout_min: float) -> str:
        """Start one child process, wait for it (timeout, cancel), record and return its final status."""
        started = time.monotonic()
        self.db.update_run(run.id, status="RUNNING", started_at=utc_now_iso())
        status: Optional[str] = None
        message: Optional[str] = None
        exit_code: Optional[int] = None
        try:
            with open(run.log_path, "a", encoding="utf-8") as log:
                params = json.dumps(run.params, sort_keys=True)
                log.write(f"# run={run.id} job={run.job_id} trigger={run.trigger} params={params} "
                          f"started={utc_now_iso()}\n")
                log.flush()
                env = child_environment(run.job_id, run.id, self.env)
                try:
                    proc = await asyncio.create_subprocess_exec(
                        *argv, cwd=str(self.settings.repo_dir), stdout=log,
                        stderr=asyncio.subprocess.STDOUT, start_new_session=True, env=env,
                    )
                except OSError as e:
                    status, message = "FAILED", f"could not start: {type(e).__name__}"
                else:
                    self._proc = proc
                    if run.id in self._cancel_requested:  # cancelled while it was starting
                        asyncio.create_task(self._terminate(proc))
                    try:
                        status, message = await self._watch(run, proc, timeout_min)
                    finally:
                        self._proc = None
                    exit_code = proc.returncode
                    if status is None:
                        if self._stopping:
                            status, message = "FAILED", INTERRUPTED
                        elif run.id in self._cancel_requested:
                            status, message = "CANCELLED", "cancelled by user"
                        elif exit_code == 0:
                            status = "SUCCEEDED"
                        elif exit_code == jobs_module.LOCK_BUSY_EXIT_CODE:
                            status, message = "FAILED", "writer lock busy (another write job is running)"
                        else:
                            status, message = "FAILED", f"exit code {exit_code}"
                duration = round(time.monotonic() - started)
                shown_exit = exit_code if exit_code is not None else "-"
                log.write(f"# finished status={status} exit={shown_exit} duration={duration}s\n")
        finally:
            if status is None and self._stopping:
                status, message = "FAILED", INTERRUPTED
            self.db.update_run(run.id, status=status or "FAILED", finished_at=utc_now_iso(),
                               exit_code=exit_code, message=message)
            self._cancel_requested.discard(run.id)
        return status or "FAILED"

    async def _watch(self, run: RunRow, proc: asyncio.subprocess.Process,
                     timeout_min: float) -> Tuple[Optional[str], Optional[str]]:
        """Wait until the child ends. The status and message if it had to be stopped, else (None, None)."""
        uses_cluster = targets.parse(run.job_id)[0] == "job"  # a notebook may do without Spark, or run its own
        deadline = time.monotonic() + timeout_min * 60
        starving = 0
        while True:
            left = max(0.0, deadline - time.monotonic())
            try:
                await asyncio.wait_for(proc.wait(), timeout=min(left, SPARK_LOOK_EVERY_S) if uses_cluster else left)
                return None, None
            except asyncio.TimeoutError:
                pass
            if time.monotonic() >= deadline:
                await self._terminate(proc)
                return "TIMED_OUT", f"timed out after {timeout_min:g} min"
            cluster = await asyncio.to_thread(fetch_cluster_status, self.settings.spark_master_ui_url)
            starving = starving + 1 if cluster.starving else 0
            if starving >= SPARK_LOOKS:
                await self._terminate(proc)
                return "FAILED", f"Spark gave it no worker for {SPARK_LOOKS * SPARK_LOOK_EVERY_S / 60:g} min"

    async def _terminate(self, proc: asyncio.subprocess.Process) -> None:
        """SIGTERM the whole process group (flock, python, the Spark JVM), then SIGKILL after the grace."""
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=self.grace_s)
        except asyncio.TimeoutError:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            await proc.wait()
