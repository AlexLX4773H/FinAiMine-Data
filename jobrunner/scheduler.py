"""
Schedules: APScheduler 3.x in IST. A fired schedule just enqueues a run (trigger "schedule") of its
target: a job, "pipeline:<id>" or "notebook:<path>" (jobrunner/targets.py; stored in schedules.job_id).

APScheduler keeps nothing on disk, so what came due while the computer was off or asleep would be lost. Each
schedule therefore stores when it was last handled (schedules.last_due_at), and a check shortly after the start and
every few minutes queues what was missed: once per schedule, however many times it was missed.

Nothing is queued while the internet or Spark is missing (readiness.py): the schedule isn't marked as handled, so the
same check queues it later. The check also starts a scheduled run again that a restart cut off.

Day-of-week must use names (mon..sun): APScheduler 3 numbers days from Monday=0, unlike crontab.
"""

import asyncio
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import FrozenSet, List, Mapping, Optional, Set, Tuple
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from jobrunner import jobs, readiness, targets
from jobrunner.config import Settings
from jobrunner.db import INTERRUPTED, Db, RunRow, ScheduleRow

logger = logging.getLogger(__name__)

DEFAULT_SCHEDULES = (
    ("Daily refresh", "pipeline_daily", "0 19 * * mon-fri"),
    ("Weekly retrain", "pipeline_train", "0 9 * * sat"),
    ("Weekly maintenance", "delta_maintenance", "0 8 * * sun"),
)

# Added once to every database, switched off: the owner turns them on. 06:00 in India is after New York's close.
US_SCHEDULES = (
    ("US daily refresh", "us_pipeline_daily", "0 6 * * tue-sat"),
    ("US daily retrain", "us_train_models", "30 6 * * tue-sat"),
    ("US weekly maintenance", "us_delta_maintenance", "30 8 * * sun"),
)

# After a reboot Docker starts every container at once: give the network and Spark a moment first.
CATCH_UP_DELAY = timedelta(minutes=2)
CATCH_UP_EVERY = timedelta(minutes=5)
# No look at the schedules for this long means that the computer slept: it gets the same moment as after a reboot.
SLEPT_AFTER = CATCH_UP_EVERY + timedelta(minutes=1)
# A run cut off by this many restarts in a row isn't started again: it may be what takes the computer down.
MAX_CUT_OFF = 3

_DAY = r"(mon|tue|wed|thu|fri|sat|sun)"
_DOW_RE = re.compile(rf"^(\*|{_DAY}(-{_DAY})?(,{_DAY}(-{_DAY})?)*)$")
_IST = ZoneInfo("Asia/Kolkata")


def validate_cron(cron: str, tz: str = "Asia/Kolkata") -> None:
    fields = cron.split()
    if len(fields) != 5:
        raise ValueError("invalid cron: use 5 fields (minute hour day month day-of-week)")
    if not _DOW_RE.match(fields[4].lower()):
        raise ValueError("Use day names (mon..sun) in the day-of-week field")
    try:
        CronTrigger.from_crontab(cron, timezone=tz)
    except Exception as e:
        raise ValueError(f"invalid cron: {e}") from None


def next_fire_time(cron: str, after: datetime, tz: str = "Asia/Kolkata") -> datetime:
    return CronTrigger.from_crontab(cron, timezone=tz).get_next_fire_time(None, after)


def _first_due(cron: str, last: datetime, tz: str) -> datetime:
    """The first time after ``last`` that the schedule was or will be due."""
    return next_fire_time(cron, last + timedelta(microseconds=1), tz)


def _parse(raw: Optional[str]) -> Optional[datetime]:
    return datetime.fromisoformat(raw) if raw else None


def format_ist(dt: datetime) -> str:
    return dt.astimezone(_IST).strftime("%a %d %b %H:%M IST")


def housekeeping(db: Db, logs_dir: Path, retention_days: int, now: Optional[datetime] = None) -> int:
    """Delete runs older than retention_days with their logs and executed notebooks. Returns how many files."""
    now = now or datetime.now(timezone.utc)
    cutoff = (now - timedelta(days=retention_days)).astimezone(timezone.utc).isoformat(timespec="seconds")
    paths = db.delete_runs_before(cutoff)
    for path in paths:
        Path(path).unlink(missing_ok=True)
    if paths:
        logger.info("Housekeeping removed runs older than %d days (%d files).", retention_days, len(paths))
    return len(paths)


class JobScheduler:
    def __init__(self, db: Db, queue, settings: Settings) -> None:
        self.db = db
        self.queue = queue
        self.settings = settings
        self._scheduler: Optional[AsyncIOScheduler] = None
        self._last_look = self._settled_at = datetime.now(timezone.utc)
        self._given_up: Set[str] = set()  # run ids already reported
        self._waiting_for: Optional[str] = None  # what the last look found missing

    def start(self) -> None:
        # India's defaults come back whenever none of the owner's schedules are left; ours for the US don't count.
        if all(self._works_for_us(schedule) for schedule in self.db.list_schedules()):
            for name, job_id, cron in DEFAULT_SCHEDULES:
                self.db.insert_schedule(name, job_id, cron, {})
        self.db.add_schedules_once("us", US_SCHEDULES)
        self._last_look = self._settled_at = datetime.now(timezone.utc)
        self._scheduler = AsyncIOScheduler(
            timezone=self.settings.tz,
            job_defaults={"coalesce": True, "misfire_grace_time": 3600, "max_instances": 1},
        )
        for schedule in self.db.list_schedules():
            if schedule.last_due_at is None:  # from before this was stored: nothing is known to be missed
                self._mark_handled(schedule.id, datetime.now(timezone.utc))
            self._register(schedule)
        self._scheduler.add_job(
            self._catch_up,
            IntervalTrigger(seconds=int(CATCH_UP_EVERY.total_seconds()), timezone=self.settings.tz),
            next_run_time=datetime.now(timezone.utc) + CATCH_UP_DELAY, id="catch-up", replace_existing=True,
        )
        self._scheduler.add_job(
            housekeeping, CronTrigger.from_crontab("0 3 * * *", timezone=self.settings.tz),
            args=[self.db, self.settings.logs_dir, self.settings.log_retention_days],
            id="housekeeping", replace_existing=True,
        )
        self._scheduler.start()

    def shutdown(self) -> None:
        if self._scheduler is not None and self._scheduler.running:
            self._scheduler.shutdown(wait=False)
        self._scheduler = None

    def upsert(self, schedule_id: Optional[int], name: str, job_id: str, cron: str,
               params: Mapping[str, str], enabled: bool) -> int:
        name = (name or "").strip()
        if not name:
            raise ValueError("name is required")
        validate_cron(cron, self.settings.tz)
        clean = targets.validate_target_params(targets.resolve(job_id, self.db, self.settings), params)
        if schedule_id is None:
            schedule_id = self.db.insert_schedule(name, job_id, cron, clean, enabled)
        else:
            before = self.db.get_schedule(schedule_id)
            if before is None:
                raise ValueError("unknown schedule")
            self.db.update_schedule(schedule_id, name=name, job_id=job_id, cron=cron, params=clean, enabled=enabled)
            if (before.job_id, before.cron, before.enabled) != (job_id, cron, enabled):
                self._mark_handled(schedule_id, datetime.now(timezone.utc))  # nothing is missed from before a change
        schedule = self.db.get_schedule(schedule_id)
        if self._scheduler is not None and schedule is not None:
            self._register(schedule)
        return schedule_id

    def next_run(self, schedule_id: int) -> Optional[datetime]:
        schedule = self.db.get_schedule(schedule_id)
        if schedule is None or not schedule.enabled:
            return None
        return next_fire_time(schedule.cron, datetime.now(_IST), self.settings.tz)

    def waiting(self) -> Tuple[Optional[str], FrozenSet[int]]:
        """Why schedules that are due haven't started, and their ids. (None, nothing) when none waits."""
        reason = self._waiting_for
        ids = frozenset(m[1] for m in self._missed(datetime.now(timezone.utc))) if reason else frozenset()
        return (reason, ids) if ids else (None, ids)

    def run_now(self, schedule_id: int, started_by: Optional[str] = None) -> str:
        schedule = self.db.get_schedule(schedule_id)
        if schedule is None:
            raise ValueError("unknown schedule")
        return self.queue.enqueue(schedule.job_id, schedule.params, "schedule", started_by=started_by)

    # ---------------------------------------------------------------- internals
    @staticmethod
    def _works_for_us(schedule: ScheduleRow) -> bool:
        try:
            return targets.market_of(schedule.job_id) == "US"
        except ValueError:  # a target nothing understands any more is still the owner's
            return False

    def _register(self, schedule: ScheduleRow) -> None:
        assert self._scheduler is not None
        key = f"schedule-{schedule.id}"
        if self._scheduler.get_job(key) is not None:
            self._scheduler.remove_job(key)
        if not schedule.enabled:
            return
        try:
            targets.resolve(schedule.job_id, self.db, self.settings)
        except ValueError as e:
            logger.warning("Schedule %r is not registered: %s", schedule.name, e)
            return
        self._scheduler.add_job(
            self._fire, CronTrigger.from_crontab(schedule.cron, timezone=self.settings.tz),
            args=[schedule.id], id=key, replace_existing=True,
        )

    async def _fire(self, schedule_id: int) -> None:
        # A coroutine on purpose: AsyncIOScheduler runs plain functions in a worker thread, and
        # RunQueue.enqueue wakes the queue with an asyncio.Event, which is only safe on the loop.
        self._look(datetime.now(timezone.utc))
        if self._due(schedule_id) is None or not await self._ready():
            return  # not ready: the catch-up check finds it
        self._queue_missed()  # one that waited for the internet goes before one that is due just now
        schedule = self._due(schedule_id)
        if schedule is not None:
            self._enqueue(schedule, datetime.now(timezone.utc))

    async def _catch_up(self) -> None:
        """Queue every schedule that came due since it was last handled, or whose run was cut off by a restart."""
        now = datetime.now(timezone.utc)
        self._look(now)
        for schedule in self.db.list_schedules():
            last = _parse(schedule.last_due_at)
            if schedule.enabled and (last is None or last > now):
                self._mark_handled(schedule.id, now)
        if not self._missed(now):
            self._waiting_for = None
        elif await self._ready():
            self._queue_missed()

    def _look(self, now: datetime) -> None:
        """Notice that the computer slept, and come back a moment later."""
        slept = now - self._last_look > SLEPT_AFTER
        self._last_look = now
        if slept:
            self._settled_at = now + CATCH_UP_DELAY
            if self._scheduler is not None:
                self._scheduler.modify_job("catch-up", next_run_time=self._settled_at)

    async def _ready(self) -> bool:
        if datetime.now(timezone.utc) < self._settled_at:
            self._waiting_for = "the computer just woke up"
            return False
        reason = self._waiting_for = await asyncio.to_thread(readiness.not_ready_reason, self.settings)
        if reason is not None:
            logger.warning("Scheduled runs are waiting: %s. Looking again within %d minutes.", reason,
                           CATCH_UP_EVERY.total_seconds() // 60)
        return reason is None

    def _due(self, schedule_id: int) -> Optional[ScheduleRow]:
        """The schedule, unless it is off or was handled already (the catch-up check may have queued it)."""
        schedule = self.db.get_schedule(schedule_id)
        if schedule is None or not schedule.enabled:
            return None
        now, last = datetime.now(timezone.utc), _parse(schedule.last_due_at)
        # A time in the future (the clock was wrong) proves nothing.
        if last is not None and last <= now and _first_due(schedule.cron, last, self.settings.tz) > now:
            return None
        return schedule

    def _missed(self, now: datetime) -> List[Tuple[datetime, int, str, ScheduleRow]]:
        """(since when, id, what happened, schedule), oldest first and each schedule once."""
        missed = []
        for schedule in self.db.list_schedules():
            last = _parse(schedule.last_due_at)
            if not schedule.enabled or last is None or last > now:
                continue
            due = _first_due(schedule.cron, last, self.settings.tz)
            cut_off = self._cut_off(schedule, last)
            if cut_off is not None:
                missed.append((cut_off, schedule.id, "was cut off by a restart", schedule))
            elif due <= now:
                missed.append((due, schedule.id, f"was due {format_ist(due)} and did not run", schedule))
        return sorted(missed, key=lambda m: m[:2])

    def _queue_missed(self) -> None:
        now = datetime.now(timezone.utc)
        for _, _, what, schedule in self._missed(now):
            logger.warning("Schedule %r %s; starting it now.", schedule.name, what)
            self._enqueue(schedule, now)

    def _cut_off(self, schedule: ScheduleRow, last: datetime) -> Optional[datetime]:
        """When the schedule's run that a restart cut off was queued, if that run should be started again."""
        runs = self.db.list_runs(job_id=schedule.job_id, limit=MAX_CUT_OFF)
        if not runs:
            return None
        run = runs[0]
        queued = datetime.fromisoformat(run.queued_at)
        if (run.trigger, run.status, run.message) != ("schedule", "FAILED", INTERRUPTED) or run.params != schedule.params:
            return None
        # Handled or changed since (a run's time has no fractions of a second), or not safe to do twice.
        if queued < last.replace(microsecond=0) or self._recreates_tables(run):
            return None
        if len(runs) == MAX_CUT_OFF and all(r.message == INTERRUPTED and r.started_at for r in runs):
            if run.id not in self._given_up:
                self._given_up.add(run.id)
                logger.warning("Schedule %r was cut off by a restart %d times in a row; waiting for its next time.",
                               schedule.name, MAX_CUT_OFF)
            return None
        return queued

    @staticmethod
    def _recreates_tables(run: RunRow) -> bool:
        """Such a job can back up the tables first: a second try would replace the good backup with emptied tables."""
        targets_run = [step["target"] for step in run.spec["steps"]] if run.spec else [run.job_id]
        return any(target in jobs.JOBS and jobs.JOBS[target].recreates_tables for target in targets_run)

    def _enqueue(self, schedule: ScheduleRow, now: datetime) -> None:
        self._mark_handled(schedule.id, now)
        try:
            self.queue.enqueue(schedule.job_id, schedule.params, "schedule")
        except ValueError as e:
            logger.warning("Schedule %r could not start: %s", schedule.name, e)

    def _mark_handled(self, schedule_id: int, now: datetime) -> None:
        self.db.update_schedule(schedule_id, last_due_at=now.astimezone(timezone.utc).isoformat())
