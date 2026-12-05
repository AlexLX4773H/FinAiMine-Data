"""The run queue keeps working after an unexpected error in one run (no subprocess needed)."""

import pytest

pytestmark = pytest.mark.anyio


async def test_worker_survives_an_unexpected_error_and_runs_the_next_job(db, settings):
    import anyio

    from jobrunner.runner import RunQueue

    q = RunQueue(db, settings, grace_s=1)
    executed = []

    async def flaky_execute(run, argv):
        executed.append(run.id)
        if len(executed) == 1:
            raise OSError("disk full")
        db.update_run(run.id, status="SUCCEEDED")

    q._execute = flaky_execute
    await q.start()
    try:
        first = q.enqueue("qa_checks", {}, "manual")
        second = q.enqueue("qa_checks", {}, "manual")
        with anyio.fail_after(5):
            while db.get_run(second).status != "SUCCEEDED":
                await anyio.sleep(0.05)
        assert executed == [first, second]
        failed = db.get_run(first)
        assert failed.status == "FAILED" and "OSError" in failed.message
        assert q.current_run_id is None
    finally:
        await q.stop()
