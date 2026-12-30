from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from jobrunner.db import RunRow
from jobrunner.scheduler import CATCH_UP_DELAY, JobScheduler, format_ist, housekeeping, next_fire_time, validate_cron


def last_handled(db, schedule_id, ago):
    """Pretend the schedule was last handled that long ago."""
    db.update_schedule(schedule_id, last_due_at=(datetime.now(timezone.utc) - ago).isoformat())


def test_cron_rejects_numeric_day_of_week():
    with pytest.raises(ValueError, match="day names"):
        validate_cron("0 19 * * 1-5")


def test_cron_accepts_names_and_star():
    for cron in ("0 19 * * mon-fri", "0 7 * * *", "0 9 * * sat,sun"):
        validate_cron(cron)


def test_cron_rejects_wrong_field_count():
    with pytest.raises(ValueError, match="invalid cron"):
        validate_cron("0 19 * *")


def test_next_fire_skips_weekend():
    ist = ZoneInfo("Asia/Kolkata")
    nxt = next_fire_time("0 19 * * mon-fri", datetime(2026, 12, 5, 10, 0, tzinfo=ist))   # Saturday
    assert nxt == datetime(2026, 12, 7, 19, 0, tzinfo=ist)                             # Monday
    assert format_ist(nxt) == "Mon 07 Dec 19:00 IST"


@pytest.mark.anyio
async def test_defaults_seeded_once(db, fake_queue, settings):
    for _ in range(2):
        s = JobScheduler(db, fake_queue, settings)
        s.start()
        s.shutdown()
    assert [x.cron for x in db.list_schedules() if x.enabled] == ["0 19 * * mon-fri", "0 9 * * sat", "0 8 * * sun"]


@pytest.mark.anyio
async def test_run_now_uses_schedule_trigger(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        sid = db.list_schedules()[0].id
        assert s.run_now(sid) == "run000000001"
        assert fake_queue.enqueued[-1] == ("pipeline_daily", {}, "schedule")
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_run_now_passes_the_user(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        sid = db.list_schedules()[0].id
        s.run_now(sid, started_by="bob")
        assert fake_queue.enqueued[-1] == ("pipeline_daily", {}, "schedule") and fake_queue.started_by == ["bob"]
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_scheduled_fire_enqueues_enabled_schedule_only(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        first, second = db.list_schedules()[:2]
        s.upsert(second.id, second.name, second.job_id, second.cron, second.params, False)
        for x in (first, second):
            last_handled(db, x.id, timedelta(days=8))
        await s._fire(first.id)
        await s._fire(second.id)
        assert fake_queue.enqueued == [("pipeline_daily", {}, "schedule")]
        assert s.next_run(second.id) is None and s.next_run(first.id) is not None
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_upsert_rejects_bad_params(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        before = len(db.list_schedules())
        with pytest.raises(ValueError, match="invalid tickers"):
            s.upsert(None, "Bad", "pipeline_daily", "0 19 * * mon-fri", {"tickers": "A;B"}, True)
        assert len(db.list_schedules()) == before
    finally:
        s.shutdown()


def test_housekeeping_deletes_old_runs_and_logs(db, tmp_path):
    old_log, new_log = tmp_path / "old.log", tmp_path / "new.log"
    old_log.write_text("x")
    new_log.write_text("y")
    for rid, queued, log in [("old", "2026-08-01T00:00:00+00:00", old_log), ("new", "2026-12-01T00:00:00+00:00", new_log)]:
        db.insert_run(RunRow(id=rid, job_id="qa_checks", params={}, status="SUCCEEDED", trigger="manual",
                             queued_at=queued, log_path=str(log)))
    assert housekeeping(db, tmp_path, 90, now=datetime(2026, 12, 2, tzinfo=timezone.utc)) == 1
    assert not old_log.exists() and new_log.exists()
    assert db.get_run("old") is None and db.get_run("new") is not None


@pytest.mark.anyio
async def test_scheduled_fire_enqueues_on_the_event_loop_thread(db, settings):
    """RunQueue.enqueue sets an asyncio.Event, which is only safe on the loop's own thread."""
    import threading

    import anyio

    seen = []

    class ThreadRecordingQueue:
        def enqueue(self, job_id, params, trigger):
            seen.append(threading.current_thread())
            return "run000000003"

    s = JobScheduler(db, ThreadRecordingQueue(), settings)
    s.start()
    try:
        first = db.list_schedules()[0]
        last_handled(db, first.id, timedelta(days=8))
        s._scheduler.get_job(f"schedule-{first.id}").modify(next_run_time=datetime.now(timezone.utc))
        s._scheduler.wakeup()
        with anyio.fail_after(5):
            while not seen:
                await anyio.sleep(0.05)
        assert seen == [threading.main_thread()]
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_schedule_for_a_pipeline_queues_the_pipeline(db, fake_queue, settings):
    from jobrunner.db import StepRow

    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        sid = s.upsert(None, "Mine nightly", f"pipeline:{pid}", "0 22 * * *", {}, True)
        assert s._scheduler.get_job(f"schedule-{sid}") is not None
        last_handled(db, sid, timedelta(days=2))
        await s._fire(sid)
        assert fake_queue.enqueued[-1] == (f"pipeline:{pid}", {}, "schedule")
        with pytest.raises(ValueError, match="unknown pipeline: 999"):
            s.upsert(None, "Gone", "pipeline:999", "0 22 * * *", {}, True)
        with pytest.raises(ValueError, match="no parameters"):
            s.upsert(None, "P", f"pipeline:{pid}", "0 22 * * *", {"tickers": "TCS.NS"}, True)
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_schedule_for_a_deleted_pipeline_is_not_registered(db, fake_queue, settings):
    db.insert_schedule("Orphan", "pipeline:42", "0 22 * * *", {})
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        orphan = [x for x in db.list_schedules() if x.name == "Orphan"][0]
        assert s._scheduler.get_job(f"schedule-{orphan.id}") is None
    finally:
        s.shutdown()


def test_housekeeping_deletes_notebook_outputs_too(db, tmp_path):
    log, out = tmp_path / "old.log", tmp_path / "old.ipynb"
    log.write_text("x")
    out.write_text("{}")
    db.insert_run(RunRow(id="old", job_id="notebook:a.ipynb", params={}, status="SUCCEEDED", trigger="manual",
                         queued_at="2026-08-01T00:00:00+00:00", log_path=str(log), output_path=str(out)))
    housekeeping(db, tmp_path, 90, now=datetime(2026, 12, 2, tzinfo=timezone.utc))
    assert not log.exists() and not out.exists()


@pytest.mark.anyio
async def test_schedule_accepts_pipeline_target(db, fake_queue, settings):
    from jobrunner.db import StepRow

    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        sid = s.upsert(None, "Nightly", f"pipeline:{pid}", "0 22 * * *", {"tickers": " "}, True)
        assert db.get_schedule(sid).job_id == f"pipeline:{pid}" and db.get_schedule(sid).params == {}
        assert s.run_now(sid) == "run000000001"
        assert fake_queue.enqueued == [(f"pipeline:{pid}", {}, "schedule")]
    finally:
        s.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize("target, message", [
    ("notebook:missing.ipynb", "notebook not found: missing.ipynb"),
    ("notebook:../x.ipynb", "invalid notebook path"),
    ("other:1", "invalid target"),
    ("nope", "unknown job: nope"),
])
async def test_schedule_rejects_unknown_target(db, fake_queue, settings, tmp_path, target, message):
    import dataclasses

    s = JobScheduler(db, fake_queue, dataclasses.replace(settings, notebooks_dir=tmp_path))
    s.start()
    try:
        before = len(db.list_schedules())
        with pytest.raises(ValueError, match=message):
            s.upsert(None, "Bad", target, "0 22 * * *", {}, True)
        assert len(db.list_schedules()) == before
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_missed_schedules_start_once_oldest_first(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        for x in db.list_schedules():
            db.update_schedule(x.id, enabled=False)
        # Added in the wrong order on purpose: the retrain is due half an hour after the refresh.
        now = datetime.now(ZoneInfo("Asia/Kolkata"))
        train, refresh = now - timedelta(hours=2), now - timedelta(hours=2, minutes=30)
        ids = [s.upsert(None, name, job, f"{at.minute} {at.hour} * * *", {}, True)
               for name, job, at in (("Retrain", "train_models", train), ("Refresh", "pipeline_daily", refresh))]
        later = now + timedelta(hours=2)
        waiting = s.upsert(None, "Later", "qa_checks", f"{later.minute} {later.hour} * * *", {}, True)
        off = s.upsert(None, "Off", "ingest_news", f"{train.minute} {train.hour} * * *", {}, False)
        for sid in ids + [off]:
            last_handled(db, sid, timedelta(days=5))
        last_handled(db, waiting, timedelta(hours=3))
        await s._catch_up()
        assert fake_queue.enqueued == [("pipeline_daily", {}, "schedule"), ("train_models", {}, "schedule")]
        await s._catch_up()
        for sid in ids:
            await s._fire(sid)  # APScheduler firing late for the same time
        assert len(fake_queue.enqueued) == 2
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_a_restart_finds_what_was_missed_but_an_upgrade_does_not(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    s.shutdown()
    first, second = db.list_schedules()[:2]
    last_handled(db, first.id, timedelta(days=8))
    db.update_schedule(second.id, last_due_at=None)  # a database from before last_due_at
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        wait = s._scheduler.get_job("catch-up").next_run_time - datetime.now(timezone.utc)
        assert timedelta(0) < wait <= CATCH_UP_DELAY and fake_queue.enqueued == []
        await s._catch_up()
        assert fake_queue.enqueued == [("pipeline_daily", {}, "schedule")]
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_changing_a_schedule_forgets_what_was_missed(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        first, second, third = db.list_schedules()[:3]
        for x in (first, second, third):
            last_handled(db, x.id, timedelta(days=8))
        s.upsert(first.id, first.name, first.job_id, "5 19 * * mon-fri", {}, True)
        db.update_schedule(second.id, enabled=False)
        s.upsert(second.id, second.name, second.job_id, second.cron, {}, True)
        s.upsert(third.id, "New name", third.job_id, third.cron, {}, True)
        await s._catch_up()
        assert fake_queue.enqueued == [(third.job_id, {}, "schedule")]
    finally:
        s.shutdown()


@pytest.mark.anyio
async def test_a_time_in_the_future_does_not_block_a_schedule(db, fake_queue, settings):
    s = JobScheduler(db, fake_queue, settings)
    s.start()
    try:
        first, second = db.list_schedules()[:2]
        for x in (first, second):
            last_handled(db, x.id, -timedelta(days=30))
        await s._fire(first.id)
        await s._catch_up()
        assert fake_queue.enqueued == [("pipeline_daily", {}, "schedule")]
        assert datetime.fromisoformat(db.get_schedule(second.id).last_due_at) <= datetime.now(timezone.utc)
    finally:
        s.shutdown()
