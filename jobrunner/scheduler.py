"""
Schedules: APScheduler 3.x in IST. A fired schedule just enqueues a run (trigger "schedule") of its
target: a job, "pipeline:<id>" or "notebook:<path>" (jobrunner/targets.py; stored in schedules.job_id).

Day-of-week must use names (mon..sun): APScheduler 3 numbers days from Monday=0, unlike crontab.
"""

import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Mapping, Optional
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from jobrunner import targets
from jobrunner.config import Settings
from jobrunner.db import Db, ScheduleRow

logger = logging.getLogger(__name__)

DEFAULT_SCHEDULES = (
    ("Daily refresh", "pipeline_daily", "0 19 * * mon-fri"),
    ("Weekly retrain", "pipeline_train", "0 9 * * sat"),
    ("Weekly maintenance", "delta_maintenance", "0 8 * * sun"),
)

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

    def start(self) -> None:
        if not self.db.list_schedules():
            for name, job_id, cron in DEFAULT_SCHEDULES:
                self.db.insert_schedule(name, job_id, cron, {})
        self._scheduler = AsyncIOScheduler(
            timezone=self.settings.tz,
            job_defaults={"coalesce": True, "misfire_grace_time": 3600, "max_instances": 1},
        )
        for schedule in self.db.list_schedules():
            self._register(schedule)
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
            if self.db.get_schedule(schedule_id) is None:
                raise ValueError("unknown schedule")
            self.db.update_schedule(schedule_id, name=name, job_id=job_id, cron=cron, params=clean, enabled=enabled)
        schedule = self.db.get_schedule(schedule_id)
        if self._scheduler is not None and schedule is not None:
            self._register(schedule)
        return schedule_id

    def next_run(self, schedule_id: int) -> Optional[datetime]:
        schedule = self.db.get_schedule(schedule_id)
        if schedule is None or not schedule.enabled:
            return None
        return next_fire_time(schedule.cron, datetime.now(_IST), self.settings.tz)

    def run_now(self, schedule_id: int, started_by: Optional[str] = None) -> str:
        schedule = self.db.get_schedule(schedule_id)
        if schedule is None:
            raise ValueError("unknown schedule")
        return self.queue.enqueue(schedule.job_id, schedule.params, "schedule", started_by=started_by)

    # ---------------------------------------------------------------- internals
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
        schedule = self.db.get_schedule(schedule_id)
        if schedule is None or not schedule.enabled:
            return
        try:
            self.queue.enqueue(schedule.job_id, schedule.params, "schedule")
        except ValueError as e:
            logger.warning("Schedule %r could not start: %s", schedule.name, e)
