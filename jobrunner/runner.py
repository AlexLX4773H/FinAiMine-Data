"""
The run queue: one job at a time, each as a child process in its own process group.

The web process never imports pyspark: every job is `flock ... python -m ...`, and the child
becomes the Spark driver. Logs go to <state>/logs/<run_id>.log.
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
from typing import AsyncIterator, Deque, Dict, List, Mapping, Optional, Set

from jobrunner import jobs as jobs_module
from jobrunner.config import Settings
from jobrunner.db import ACTIVE_STATUSES, Db, RunRow, utc_now_iso

logger = logging.getLogger(__name__)


class RunQueue:
    def __init__(self, db: Db, settings: Settings, env: Optional[Mapping[str, str]] = None,
                 grace_s: float = 20.0) -> None:
        self.db = db
        self.settings = settings
        self.env = dict(env or {})
        self.grace_s = grace_s
        self._pending: Deque[str] = deque()
        self._argv: Dict[str, List[str]] = {}
        self._cancel_requested: Set[str] = set()
        self._current: Optional[str] = None
        self._proc: Optional[asyncio.subprocess.Process] = None
        self._wake: Optional[asyncio.Event] = None
        self._worker: Optional[asyncio.Task] = None
        self._stopping = False

    # ---------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        self.settings.logs_dir.mkdir(parents=True, exist_ok=True)
        self.settings.lock_path.parent.mkdir(parents=True, exist_ok=True)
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

    def enqueue(self, job_id: str, params: Mapping[str, str], trigger: str) -> str:
        """Validate, record as QUEUED and wake the worker. Raises ValueError for bad input."""
        argv = jobs_module.build_argv(job_id, params, self.settings.lock_path, self.settings.lock_wait_s)
        clean = jobs_module.validate_params(job_id, params)
        run_id = uuid.uuid4().hex[:12]
        self.db.insert_run(RunRow(
            id=run_id, job_id=job_id, params=clean, status="QUEUED", trigger=trigger,
            queued_at=utc_now_iso(), log_path=str(self.settings.logs_dir / f"{run_id}.log"),
        ))
        self._argv[run_id] = argv
        self._pending.append(run_id)
        if self._wake is not None:
            self._wake.set()
        return run_id

    async def cancel(self, run_id: str) -> bool:
        if run_id in self._pending:
            self._pending.remove(run_id)
            self._argv.pop(run_id, None)
            self.db.update_run(run_id, status="CANCELLED", message="cancelled by user", finished_at=utc_now_iso())
            return True
        if run_id == self._current and self._proc is not None:
            self._cancel_requested.add(run_id)
            asyncio.create_task(self._terminate(self._proc))
            return True
        return False

    async def follow_log(self, run_id: str, poll_s: float = 0.5) -> AsyncIterator[str]:
        """Every line from the start of the log, then new ones until the run has finished."""
        run = self.db.get_run(run_id)
        if run is None:
            return
        path = Path(run.log_path)
        position = 0
        partial = b""
        while True:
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
            if run is None or run.status != "QUEUED" or argv is None:
                continue
            try:
                await self._execute(run, argv)
            except Exception as e:  # one broken run (e.g. its log can't be opened) must not stop the queue
                logger.exception("Run %s failed inside the job runner", run_id)
                self._record_internal_error(run_id, e)
                self._current = None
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
        spec = jobs_module.JOBS[run.job_id]
        started = time.monotonic()
        self._current = run.id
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
                env = {**os.environ, "PYTHONUNBUFFERED": "1", **self.env}
                try:
                    proc = await asyncio.create_subprocess_exec(
                        *argv, cwd=str(self.settings.repo_dir), stdout=log,
                        stderr=asyncio.subprocess.STDOUT, start_new_session=True, env=env,
                    )
                except OSError as e:
                    status, message = "FAILED", f"could not start: {type(e).__name__}"
                else:
                    self._proc = proc
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=spec.timeout_min * 60)
                    except asyncio.TimeoutError:
                        await self._terminate(proc)
                        status, message = "TIMED_OUT", f"timed out after {spec.timeout_min:g} min"
                    finally:
                        self._proc = None
                    exit_code = proc.returncode
                    if status is None:
                        if self._stopping:
                            status, message = "FAILED", "interrupted by restart"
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
            self.db.update_run(run.id, status=status or "FAILED", finished_at=utc_now_iso(),
                               exit_code=exit_code, message=message)
            self._cancel_requested.discard(run.id)
            self._current = None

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
