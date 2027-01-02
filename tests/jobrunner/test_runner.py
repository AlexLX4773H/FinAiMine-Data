import dataclasses
import os
from pathlib import Path

import pytest

from jobrunner import jobs
from jobrunner.db import RunRow
from jobrunner.jobs import JobSpec
from jobrunner.spark_status import ClusterStatus


pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(os.name == "nt", reason="needs flock and process groups; run in the container"),
]

async def wait_status(db, run_id, status, timeout=30.0):
    """Poll until the run reaches `status` (0.1 s steps)."""
    import anyio

    with anyio.fail_after(timeout):
        while db.get_run(run_id).status != status:
            await anyio.sleep(0.1)


async def wait_done(db, run_id, timeout=30.0):
    """Poll until the run is no longer QUEUED or RUNNING."""
    import anyio

    with anyio.fail_after(timeout):
        while db.get_run(run_id).status in ("QUEUED", "RUNNING"):
            await anyio.sleep(0.1)


FAKE = {
    "hello": JobSpec("hello", "Test", "Hello", "", ("python", "-c", "print('hi', flush=True); import time; time.sleep(1)"), (), 1),
    "fail3": JobSpec("fail3", "Test", "Fail", "", ("python", "-c", "import sys; sys.exit(3)"), (), 1),
    "sleepy": JobSpec("sleepy", "Test", "Sleepy", "", ("python", "-c", "import time; time.sleep(60)"), (), 1),
    "showenv": JobSpec("showenv", "Test", "Env", "", ("python", "-c", "import os; print(os.environ.get('JOBRUNNER_SECRET_KEY', 'absent'), flush=True)"), (), 1),
    "showrunid": JobSpec("showrunid", "Test", "Run id", "", ("python", "-c", "import os; print('run-id=' + os.environ.get('FINAIMINE_JOB_RUN_ID', 'absent'), flush=True)"), (), 1),
    "slow": JobSpec("slow", "Test", "Slow", "", ("python", "-c", "import time; time.sleep(60)"), (), 0.05),
}


@pytest.fixture
async def queue(db, settings, monkeypatch):
    from jobrunner.runner import RunQueue

    monkeypatch.setattr(jobs, "JOBS", FAKE)
    q = RunQueue(db, settings, grace_s=2)
    await q.start()
    yield q
    await q.stop()


async def test_runs_execute_one_at_a_time(queue, db):
    a = queue.enqueue("hello", {}, "manual")
    b = queue.enqueue("hello", {}, "manual")
    assert db.get_run(b).status == "QUEUED"
    await wait_done(db, b)
    assert db.get_run(a).status == db.get_run(b).status == "SUCCEEDED"
    assert db.get_run(b).started_at >= db.get_run(a).finished_at


async def test_job_child_cannot_see_the_secret(queue, db, monkeypatch):
    monkeypatch.setenv("JOBRUNNER_SECRET_KEY", "hunter2-the-secret")
    r = queue.enqueue("showenv", {}, "manual")
    await wait_done(db, r)
    log = Path(db.get_run(r).log_path).read_text(encoding="utf-8")
    assert db.get_run(r).status == "SUCCEEDED"
    assert "absent" in log and "hunter2-the-secret" not in log


async def test_job_child_gets_its_run_id(queue, db):
    r = queue.enqueue("showrunid", {}, "manual")
    await wait_done(db, r)
    log = Path(db.get_run(r).log_path).read_text(encoding="utf-8")
    assert f"run-id={r}" in log


async def test_nonzero_exit_marks_failed(queue, db):
    r = queue.enqueue("fail3", {}, "manual")
    await wait_done(db, r)
    run = db.get_run(r)
    assert (run.status, run.exit_code, run.message) == ("FAILED", 3, "exit code 3")


async def test_cancel_running_job(queue, db):
    r = queue.enqueue("sleepy", {}, "manual")
    await wait_status(db, r, "RUNNING")
    assert await queue.cancel(r) is True
    await wait_done(db, r, timeout=10)
    assert (db.get_run(r).status, db.get_run(r).message) == ("CANCELLED", "cancelled by user")


async def test_cancel_queued_job_never_starts(queue, db):
    running = queue.enqueue("sleepy", {}, "manual")
    waiting = queue.enqueue("hello", {}, "manual")
    await wait_status(db, running, "RUNNING")
    assert await queue.cancel(waiting) is True
    assert (db.get_run(waiting).status, db.get_run(waiting).started_at) == ("CANCELLED", None)
    await queue.cancel(running)
    await wait_done(db, running, timeout=10)


async def test_timeout_marks_timed_out(queue, db):
    r = queue.enqueue("slow", {}, "manual")
    await wait_done(db, r, timeout=20)
    assert (db.get_run(r).status, db.get_run(r).message) == ("TIMED_OUT", "timed out after 0.05 min")


async def test_start_marks_interrupted_runs_failed(db, settings, monkeypatch):
    from jobrunner.runner import RunQueue

    monkeypatch.setattr(jobs, "JOBS", FAKE)
    db.insert_run(RunRow(id="r1", job_id="hello", params={}, status="RUNNING", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / "r1.log")))
    q = RunQueue(db, settings, grace_s=2)
    await q.start()
    try:
        assert (db.get_run("r1").status, db.get_run("r1").message) == ("FAILED", "interrupted by restart")
        r = q.enqueue("hello", {}, "manual")
        await wait_done(db, r)
        assert db.get_run(r).status == "SUCCEEDED"
    finally:
        await q.stop()


async def test_lock_busy_is_reported(db, settings, monkeypatch):
    import fcntl

    from jobrunner.runner import RunQueue

    monkeypatch.setattr(jobs, "JOBS", FAKE)
    quick = dataclasses.replace(settings, lock_wait_s=1)
    quick.lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(quick.lock_path, "w") as holder:
        fcntl.flock(holder, fcntl.LOCK_EX)
        q = RunQueue(db, quick, grace_s=2)
        await q.start()
        try:
            r = q.enqueue("hello", {}, "manual")
            await wait_done(db, r)
            run = db.get_run(r)
            assert (run.status, run.message) == ("FAILED", "writer lock busy (another write job is running)")
        finally:
            await q.stop()


async def test_follow_log_streams_until_done(queue, db):
    r = queue.enqueue("hello", {}, "manual")
    lines = [line async for line in queue.follow_log(r, poll_s=0.1)]
    assert lines[0].startswith(f"# run={r} job=hello") and "hi" in lines
    assert lines[-1].startswith("# finished status=SUCCEEDED exit=0")


async def test_graceful_stop_marks_running_job_interrupted(queue, db):
    r = queue.enqueue("sleepy", {}, "manual")
    await wait_status(db, r, "RUNNING")
    await queue.stop()
    assert (db.get_run(r).status, db.get_run(r).message) == ("FAILED", "interrupted by restart")


async def test_enqueue_records_who_started_it(queue, db):
    mine = queue.enqueue("hello", {}, "manual", started_by="alice")
    other = queue.enqueue("hello", {}, "manual")
    assert db.get_run(mine).started_by == "alice"
    assert db.get_run(other).started_by is None


@pytest.fixture
def cluster(monkeypatch):
    """What the Spark master answers, one status per look (the last one repeats). Looks come every 0.1 s, 3 in a row count."""
    from jobrunner import runner

    answers = []
    monkeypatch.setattr(runner, "fetch_cluster_status", lambda url: answers.pop(0) if len(answers) > 1 else answers[0])
    monkeypatch.setattr(runner, "SPARK_LOOK_EVERY_S", 0.1)
    monkeypatch.setattr(runner, "SPARK_LOOKS", 3)
    return answers


STARVED = ClusterStatus(online=True, alive_workers=0, cores_used=0, active_apps=1)
WORKING = ClusterStatus(online=True, alive_workers=1, cores_used=12, active_apps=1)
NO_SPARK_YET = ClusterStatus(online=True, alive_workers=0, cores_used=0, active_apps=0)  # downloading


@pytest.mark.parametrize("status", [STARVED, ClusterStatus(online=False)])
async def test_a_job_that_spark_gives_nothing_is_stopped(queue, db, cluster, status):
    cluster.append(status)
    r = queue.enqueue("sleepy", {}, "manual")
    await wait_done(db, r, timeout=10)
    run = db.get_run(r)
    assert run.status == "FAILED" and run.message.startswith("Spark gave it no worker for")
    assert "# finished status=FAILED" in Path(run.log_path).read_text(encoding="utf-8")


@pytest.mark.parametrize("answers", [[WORKING], [NO_SPARK_YET], [STARVED, STARVED, WORKING, STARVED, STARVED, WORKING]])
async def test_a_job_keeps_running_while_spark_works_or_recovers(queue, db, cluster, answers):
    cluster.extend(answers)
    r = queue.enqueue("hello", {}, "manual")  # takes a second: about ten looks
    await wait_done(db, r)
    assert db.get_run(r).status == "SUCCEEDED"
    assert len(cluster) == 1  # it did look


async def test_a_notebook_may_run_without_the_cluster(queue, db, cluster, settings, monkeypatch):
    from jobrunner import targets

    settings.notebooks_dir.mkdir()
    (settings.notebooks_dir / "a.ipynb").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(targets, "child_argv", lambda *a: ["python", "-c", "import time; time.sleep(1)"])
    cluster.append(ClusterStatus(online=False))
    r = queue.enqueue("notebook:a.ipynb", {}, "manual")
    await wait_done(db, r)
    assert db.get_run(r).status == "SUCCEEDED"
