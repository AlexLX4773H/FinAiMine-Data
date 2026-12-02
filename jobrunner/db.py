"""SQLite store for runs and schedules (one short-lived connection per call)."""

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterator, List, Mapping, Optional

RUN_STATUSES = ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")
ACTIVE_STATUSES = ("QUEUED", "RUNNING")

# "trigger" is an SQL keyword, so that column name is quoted everywhere.
SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS runs (
  id          TEXT PRIMARY KEY,
  job_id      TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}',
  status      TEXT NOT NULL CHECK (status IN ('QUEUED','RUNNING','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')),
  "trigger"   TEXT NOT NULL CHECK ("trigger" IN ('manual','schedule')),
  queued_at   TEXT NOT NULL,
  started_at  TEXT,
  finished_at TEXT,
  exit_code   INTEGER,
  message     TEXT,
  log_path    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_runs_job_queued ON runs(job_id, queued_at DESC);
CREATE TABLE IF NOT EXISTS schedules (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  name        TEXT NOT NULL,
  job_id      TEXT NOT NULL,
  cron        TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}',
  enabled     INTEGER NOT NULL DEFAULT 1
);
"""

_RUN_FIELDS = ("job_id", "params", "status", "trigger", "queued_at", "started_at",
               "finished_at", "exit_code", "message", "log_path")
_SCHEDULE_FIELDS = ("name", "job_id", "cron", "params", "enabled")
_COLUMNS = {"params": "params_json", "trigger": '"trigger"'}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class RunRow:
    id: str
    job_id: str
    params: Dict[str, str]
    status: str
    trigger: str
    queued_at: str
    log_path: str
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    exit_code: Optional[int] = None
    message: Optional[str] = None


@dataclass
class ScheduleRow:
    id: int
    name: str
    job_id: str
    cron: str
    params: Dict[str, str]
    enabled: bool


def _value(field: str, value):
    if field == "params":
        return json.dumps(dict(value or {}), sort_keys=True)
    if field == "enabled":
        return int(bool(value))
    return value


def _assignments(fields: Mapping[str, object], allowed: tuple) -> tuple:
    unknown = set(fields) - set(allowed)
    if unknown:
        raise ValueError(f"unknown fields: {sorted(unknown)}")
    sql = ", ".join(f"{_COLUMNS.get(f, f)} = ?" for f in fields)
    return sql, [_value(f, v) for f, v in fields.items()]


def _run_from(row: sqlite3.Row) -> RunRow:
    return RunRow(
        id=row["id"], job_id=row["job_id"], params=json.loads(row["params_json"] or "{}"),
        status=row["status"], trigger=row["trigger"], queued_at=row["queued_at"],
        log_path=row["log_path"], started_at=row["started_at"], finished_at=row["finished_at"],
        exit_code=row["exit_code"], message=row["message"],
    )


def _schedule_from(row: sqlite3.Row) -> ScheduleRow:
    return ScheduleRow(
        id=row["id"], name=row["name"], job_id=row["job_id"], cron=row["cron"],
        params=json.loads(row["params_json"] or "{}"), enabled=bool(row["enabled"]),
    )


class Db:
    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def init(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as conn:
            conn.executescript(SCHEMA)

    # ---------------------------------------------------------------- runs
    def insert_run(self, run: RunRow) -> None:
        fields = ("id",) + _RUN_FIELDS
        cols = ", ".join(_COLUMNS.get(f, f) for f in fields)
        marks = ", ".join("?" for _ in fields)
        values = [run.id] + [_value(f, getattr(run, f)) for f in _RUN_FIELDS]
        with self._conn() as conn:
            conn.execute(f"INSERT INTO runs ({cols}) VALUES ({marks})", values)

    def update_run(self, run_id: str, **fields) -> None:
        if not fields:
            return
        sql, values = _assignments(fields, _RUN_FIELDS)
        with self._conn() as conn:
            conn.execute(f"UPDATE runs SET {sql} WHERE id = ?", values + [run_id])

    def get_run(self, run_id: str) -> Optional[RunRow]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        return _run_from(row) if row else None

    def list_runs(self, job_id: Optional[str] = None, status: Optional[str] = None,
                  limit: int = 50, offset: int = 0) -> List[RunRow]:
        where, values = [], []
        if job_id:
            where.append("job_id = ?")
            values.append(job_id)
        if status:
            where.append("status = ?")
            values.append(status)
        clause = f"WHERE {' AND '.join(where)}" if where else ""
        sql = f"SELECT * FROM runs {clause} ORDER BY queued_at DESC, id DESC LIMIT ? OFFSET ?"
        with self._conn() as conn:
            rows = conn.execute(sql, values + [limit, offset]).fetchall()
        return [_run_from(r) for r in rows]

    def last_run_per_job(self) -> Dict[str, RunRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM runs ORDER BY queued_at ASC, id ASC").fetchall()
        latest: Dict[str, RunRow] = {}
        for row in rows:
            latest[row["job_id"]] = _run_from(row)
        return latest

    def mark_interrupted(self) -> int:
        with self._conn() as conn:
            cur = conn.execute(
                "UPDATE runs SET status = 'FAILED', message = 'interrupted by restart', finished_at = ? "
                "WHERE status IN ('QUEUED', 'RUNNING')",
                (utc_now_iso(),),
            )
            return cur.rowcount

    def delete_runs_before(self, cutoff_iso: str) -> List[str]:
        with self._conn() as conn:
            rows = conn.execute("SELECT log_path FROM runs WHERE queued_at < ?", (cutoff_iso,)).fetchall()
            conn.execute("DELETE FROM runs WHERE queued_at < ?", (cutoff_iso,))
        return [r["log_path"] for r in rows]

    # ---------------------------------------------------------------- schedules
    def list_schedules(self) -> List[ScheduleRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM schedules ORDER BY id").fetchall()
        return [_schedule_from(r) for r in rows]

    def get_schedule(self, schedule_id: int) -> Optional[ScheduleRow]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM schedules WHERE id = ?", (schedule_id,)).fetchone()
        return _schedule_from(row) if row else None

    def insert_schedule(self, name: str, job_id: str, cron: str, params: Mapping[str, str],
                        enabled: bool = True) -> int:
        with self._conn() as conn:
            cur = conn.execute(
                "INSERT INTO schedules (name, job_id, cron, params_json, enabled) VALUES (?, ?, ?, ?, ?)",
                (name, job_id, cron, _value("params", params), _value("enabled", enabled)),
            )
            return int(cur.lastrowid)

    def update_schedule(self, schedule_id: int, **fields) -> None:
        if not fields:
            return
        sql, values = _assignments(fields, _SCHEDULE_FIELDS)
        with self._conn() as conn:
            conn.execute(f"UPDATE schedules SET {sql} WHERE id = ?", values + [schedule_id])
