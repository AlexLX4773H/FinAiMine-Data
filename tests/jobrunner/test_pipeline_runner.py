"""
Pipeline runs: ordered steps in one queue slot, SKIPPED after a failure, cancel from the parent or a step.

In the container these run exactly like test_runner.py (flock, process groups). On Windows, which has
neither, `flock` is left out of the command and a cancel kills the child process directly; the pipeline
logic under test is the same.
"""

import dataclasses
import os
import sys
from contextlib import suppress

import pytest

from jobrunner import jobs
from jobrunner.db import StepRow
from jobrunner.jobs import JobSpec

pytestmark = pytest.mark.anyio

PY = sys.executable
FAKE = {
    "hello": JobSpec("hello", "Test", "Hello", "", (PY, "-c", "print('hi', flush=True); import time; time.sleep(1)"), (), 1),
    "fail3": JobSpec("fail3", "Test", "Fail", "", (PY, "-c", "import sys; sys.exit(3)"), (), 1),
    "sleepy": JobSpec("sleepy", "Test", "Sleepy", "", (PY, "-c", "import time; time.sleep(60)"), (), 1),
}


async def wait_for(check, timeout=30.0):
    import anyio

    with anyio.fail_after(timeout):
        while not check():
            await anyio.sleep(0.1)


def done(db, run_id):
    return db.get_run(run_id).status not in ("QUEUED", "RUNNING")


@pytest.fixture
def settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    return dataclasses.replace(settings, notebooks_dir=nb)


@pytest.fixture
async def queue(db, settings, monkeypatch):
    from jobrunner.runner import RunQueue

    monkeypatch.setattr(jobs, "JOBS", FAKE)
    if os.name == "nt":
        async def kill(self, proc):
            with suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()

        monkeypatch.setattr(jobs, "flock_prefix", lambda lock_path, wait_s: [])
        monkeypatch.setattr(RunQueue, "_terminate", kill)
    q = RunQueue(db, settings, grace_s=2)
    await q.start()
    yield q
    await q.stop()


def pipeline(db, *job_ids, name="P"):
    return db.save_pipeline(None, name, "", [StepRow("job", j, {}, 1.0) for j in job_ids])


def statuses(db, run_id):
    return [s.status for s in db.list_steps(run_id)]


async def test_pipeline_steps_run_in_order(queue, db):
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'hello', 'hello')}", {}, "manual")
    await wait_for(lambda: done(db, run_id))
    parent, steps = db.get_run(run_id), db.list_steps(run_id)
    assert parent.status == "SUCCEEDED" and parent.message is None
    assert [(s.step_index, s.status, s.job_id, s.parent_run_id) for s in steps] == \
        [(0, "SUCCEEDED", "hello", run_id), (1, "SUCCEEDED", "hello", run_id)]
    assert steps[1].started_at >= steps[0].finished_at
    log = open(parent.log_path, encoding="utf-8").read()
    assert f"# step 1/2 Hello → run {steps[0].id}" in log and f"# step 2/2 Hello → run {steps[1].id}" in log
    assert "hi" in open(steps[0].log_path, encoding="utf-8").read()
    assert db.list_runs() == [parent]  # steps don't show as runs of their own


async def test_failed_step_skips_the_rest(queue, db):
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'hello', 'fail3', 'hello')}", {}, "manual")
    await wait_for(lambda: done(db, run_id))
    assert statuses(db, run_id) == ["SUCCEEDED", "FAILED", "SKIPPED"]
    skipped = db.list_steps(run_id)[2]
    assert (skipped.started_at, skipped.job_id) == (None, "hello")
    parent = db.get_run(run_id)
    assert (parent.status, parent.message) == ("FAILED", "step 2 (Fail) failed")


async def test_cancel_pipeline_mid_step(queue, db):
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'sleepy', 'hello')}", {}, "manual")
    await wait_for(lambda: statuses(db, run_id) == ["RUNNING"])
    assert queue.current_run_id == run_id and queue.current_step == (1, 2, "Sleepy")
    assert await queue.cancel(run_id) is True
    await wait_for(lambda: done(db, run_id), timeout=15)
    assert statuses(db, run_id) == ["CANCELLED", "SKIPPED"]
    assert (db.get_run(run_id).status, db.get_run(run_id).message) == ("CANCELLED", "cancelled by user")
    assert queue.current_step is None


async def test_cancel_by_step_id_cancels_pipeline(queue, db):
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'sleepy', 'hello')}", {}, "manual")
    await wait_for(lambda: statuses(db, run_id) == ["RUNNING"])
    assert await queue.cancel(db.list_steps(run_id)[0].id) is True
    await wait_for(lambda: done(db, run_id), timeout=15)
    assert statuses(db, run_id) == ["CANCELLED", "SKIPPED"]
    assert db.get_run(run_id).status == "CANCELLED"


async def test_cancel_queued_pipeline_never_starts(queue, db):
    blocker = queue.enqueue("sleepy", {}, "manual")
    await wait_for(lambda: db.get_run(blocker).status == "RUNNING")
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'hello')}", {}, "manual")
    assert await queue.cancel(run_id) is True
    await queue.cancel(blocker)
    await wait_for(lambda: done(db, blocker), timeout=15)
    assert db.get_run(run_id).status == "CANCELLED" and db.list_steps(run_id) == []


async def test_no_job_runs_between_pipeline_steps(queue, db):
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'hello', 'hello')}", {}, "manual")
    await wait_for(lambda: db.get_run(run_id).status == "RUNNING")
    other = queue.enqueue("hello", {}, "manual")
    await wait_for(lambda: done(db, other))
    assert db.get_run(other).started_at >= db.get_run(run_id).finished_at
    assert db.get_run(run_id).status == "SUCCEEDED"


async def test_queued_pipeline_uses_its_snapshot(queue, db):
    blocker = queue.enqueue("sleepy", {}, "manual")
    await wait_for(lambda: db.get_run(blocker).status == "RUNNING")
    pid = pipeline(db, "hello")
    run_id = queue.enqueue(f"pipeline:{pid}", {}, "manual")
    db.save_pipeline(pid, "P", "", [StepRow("job", "fail3", {}, 1.0), StepRow("job", "hello", {}, 1.0)])
    await queue.cancel(blocker)
    await wait_for(lambda: done(db, run_id))
    assert db.get_run(run_id).status == "SUCCEEDED"
    assert [s.job_id for s in db.list_steps(run_id)] == ["hello"]


async def test_missing_notebook_step_fails_clearly(queue, db, settings):
    (settings.notebooks_dir / "gone.ipynb").write_text("{}", encoding="utf-8")
    blocker = queue.enqueue("sleepy", {}, "manual")
    await wait_for(lambda: db.get_run(blocker).status == "RUNNING")
    pid = db.save_pipeline(None, "NB", "", [StepRow("notebook", "gone.ipynb", {}, 1.0),
                                           StepRow("job", "hello", {}, 1.0)])
    run_id = queue.enqueue(f"pipeline:{pid}", {}, "manual")
    (settings.notebooks_dir / "gone.ipynb").unlink()
    await queue.cancel(blocker)
    await wait_for(lambda: done(db, run_id))
    first, second = db.list_steps(run_id)
    assert (first.job_id, first.status, first.message, first.started_at) == \
        ("notebook:gone.ipynb", "FAILED", "notebook not found: gone.ipynb", None)
    assert second.status == "SKIPPED"
    assert (db.get_run(run_id).status, db.get_run(run_id).message) == ("FAILED", "step 1 (gone.ipynb) failed")


async def test_graceful_stop_mid_pipeline_marks_it_interrupted(queue, db):
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'sleepy', 'hello')}", {}, "manual")
    await wait_for(lambda: statuses(db, run_id) == ["RUNNING"])
    await queue.stop()
    parent, step = db.get_run(run_id), db.list_steps(run_id)[0]
    assert (parent.status, parent.message) == ("FAILED", "interrupted by restart")
    assert (step.status, step.message) == ("FAILED", "interrupted by restart")


async def test_pipeline_steps_inherit_started_by(queue, db):
    run_id = queue.enqueue(f"pipeline:{pipeline(db, 'hello', 'fail3', 'hello')}", {}, "manual", started_by="alice")
    await wait_for(lambda: done(db, run_id))
    assert db.get_run(run_id).started_by == "alice"
    assert [s.started_by for s in db.list_steps(run_id)] == ["alice", "alice", "alice"]  # the skipped step too
