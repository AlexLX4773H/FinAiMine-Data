"""SQLite store for runs, schedules, pipelines and SQL history (one short-lived connection per call)."""

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

RUN_STATUSES = ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "SKIPPED")
ACTIVE_STATUSES = ("QUEUED", "RUNNING")

# "trigger" is an SQL keyword, so that column name is quoted everywhere.
# SCHEMA is version 0 (NEW_PLAN_03). Later versions are MIGRATIONS, applied by PRAGMA user_version.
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

# v1 (NEW_PLAN_04): pipeline runs and their steps, notebook outputs, user pipelines, SQL history.
# A CHECK constraint can't be altered in SQLite, so `runs` is rebuilt with the new status list.
_V1 = """
CREATE TABLE runs_v1 (
  id            TEXT PRIMARY KEY,
  job_id        TEXT NOT NULL,
  params_json   TEXT NOT NULL DEFAULT '{}',
  status        TEXT NOT NULL CHECK (status IN ('QUEUED','RUNNING','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT',
                                                'SKIPPED')),
  "trigger"     TEXT NOT NULL CHECK ("trigger" IN ('manual','schedule')),
  queued_at     TEXT NOT NULL,
  started_at    TEXT,
  finished_at   TEXT,
  exit_code     INTEGER,
  message       TEXT,
  log_path      TEXT NOT NULL,
  parent_run_id TEXT,
  step_index    INTEGER,
  output_path   TEXT,
  spec_json     TEXT
);
INSERT INTO runs_v1 (id, job_id, params_json, status, "trigger", queued_at, started_at, finished_at, exit_code,
                     message, log_path)
  SELECT id, job_id, params_json, status, "trigger", queued_at, started_at, finished_at, exit_code, message, log_path
  FROM runs;
DROP TABLE runs;
ALTER TABLE runs_v1 RENAME TO runs;
CREATE INDEX IF NOT EXISTS idx_runs_job_queued ON runs(job_id, queued_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_parent ON runs(parent_run_id, step_index);
CREATE TABLE IF NOT EXISTS pipelines (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  name        TEXT NOT NULL UNIQUE,
  description TEXT NOT NULL DEFAULT '',
  created_at  TEXT NOT NULL,
  updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_steps (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  pipeline_id INTEGER NOT NULL,
  position    INTEGER NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('job','notebook')),
  target      TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}',
  timeout_min REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_steps_pipeline ON pipeline_steps(pipeline_id, position);
CREATE TABLE IF NOT EXISTS query_history (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  sql         TEXT NOT NULL,
  started_at  TEXT NOT NULL,
  duration_ms INTEGER NOT NULL,
  row_count   INTEGER,
  error       TEXT
);
"""

# v2 (NEW_PLAN_05): users and roles, and who started each run and SQL query. The admin lives in .env, not here.
_V2 = """
CREATE TABLE users (
  username      TEXT PRIMARY KEY,
  role          TEXT NOT NULL CHECK (role IN ('reader','writer','contributor')),
  password_hash TEXT NOT NULL,
  disabled      INTEGER NOT NULL DEFAULT 0,
  session_epoch INTEGER NOT NULL,
  created_at    TEXT NOT NULL,
  updated_at    TEXT NOT NULL,
  last_login_at TEXT
);
ALTER TABLE runs ADD COLUMN started_by TEXT;
ALTER TABLE query_history ADD COLUMN username TEXT;
"""

# v3 (NEW_PLAN_06): API tokens for other apps. Only the sha256 of each token is kept; the admin issues them.
_V3 = """
CREATE TABLE api_tokens (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  name         TEXT NOT NULL UNIQUE,
  role         TEXT NOT NULL CHECK (role IN ('reader','writer','contributor')),
  token_hash   TEXT NOT NULL UNIQUE,
  created_at   TEXT NOT NULL,
  last_used_at TEXT,
  revoked      INTEGER NOT NULL DEFAULT 0
);
"""

# v4: per-user tracking requests (never auto-enrolled into universe.json).
_V4 = """
CREATE TABLE tracking_requests (
  username        TEXT NOT NULL,
  symbol          TEXT NOT NULL,
  name            TEXT NOT NULL,
  exchange        TEXT NOT NULL,
  type            TEXT NOT NULL CHECK (type IN ('EQUITY','ETF','MUTUALFUND')),
  requested_at    TEXT NOT NULL,
  configured      INTEGER NOT NULL DEFAULT 0 CHECK (configured IN (0, 1)),
  configured_at   TEXT,
  last_checked_at TEXT,
  PRIMARY KEY (username, symbol)
);
CREATE INDEX idx_tracking_requests_user_time ON tracking_requests(username, requested_at DESC, symbol ASC);
CREATE INDEX idx_tracking_requests_symbol ON tracking_requests(symbol);
"""

MIGRATIONS = {1: _V1, 2: _V2, 3: _V3, 4: _V4}
SCHEMA_VERSION = max(MIGRATIONS)
QUERY_HISTORY_KEEP = 500

_RUN_FIELDS = ("job_id", "params", "status", "trigger", "queued_at", "started_at",
               "finished_at", "exit_code", "message", "log_path", "parent_run_id", "step_index",
               "output_path", "spec", "started_by")
_SCHEDULE_FIELDS = ("name", "job_id", "cron", "params", "enabled")
_USER_FIELDS = ("role", "password_hash", "disabled", "session_epoch", "updated_at", "last_login_at")
_COLUMNS = {"params": "params_json", "trigger": '"trigger"', "spec": "spec_json"}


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
    parent_run_id: Optional[str] = None  # set on a pipeline step's run
    step_index: Optional[int] = None  # 0-based position in the parent pipeline
    output_path: Optional[str] = None  # a notebook run's executed notebook
    spec: Optional[Dict[str, Any]] = None  # a pipeline run's steps, as they were when it was queued
    started_by: Optional[str] = None  # the user who started it; None for a scheduled (cron) run


@dataclass
class StepRow:
    kind: str  # "job" or "notebook"
    target: str  # a job id, or a notebook path relative to the notebooks folder
    params: Dict[str, str]
    timeout_min: float


@dataclass
class PipelineRow:
    id: int
    name: str
    description: str
    created_at: str
    updated_at: str


@dataclass
class QueryRow:
    id: int
    sql: str
    started_at: str
    duration_ms: int
    row_count: Optional[int]
    error: Optional[str]
    username: Optional[str] = None  # who ran it; rows from before v2 have none


@dataclass
class UserRecord:
    username: str
    role: str  # reader, writer or contributor; the admin is the .env user and has no row
    password_hash: str
    disabled: bool
    session_epoch: int  # changing it ends every session of this user
    created_at: str
    updated_at: str
    last_login_at: Optional[str] = None


@dataclass
class ApiTokenRow:
    id: int
    name: str
    role: str  # reader, writer or contributor
    token_hash: str  # sha256 hex of the token; the token itself is never stored
    created_at: str
    last_used_at: Optional[str]
    revoked: bool


@dataclass
class ScheduleRow:
    id: int
    name: str
    job_id: str
    cron: str
    params: Dict[str, str]
    enabled: bool


@dataclass
class TrackingRequestRow:
    username: str
    symbol: str
    name: str
    exchange: str
    type: str  # EQUITY, ETF or MUTUALFUND
    requested_at: str
    configured: bool
    configured_at: Optional[str] = None
    last_checked_at: Optional[str] = None


@dataclass(frozen=True)
class RequestedSymbol:
    symbol: str
    name: str
    exchange: str
    type: str
    request_count: int
    requested_at: str  # latest request for this symbol


def _value(field: str, value):
    if field == "params":
        return json.dumps(dict(value or {}), sort_keys=True)
    if field in ("enabled", "disabled", "configured"):
        return int(bool(value))
    if field == "spec":
        return None if value is None else json.dumps(value, sort_keys=True)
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
        exit_code=row["exit_code"], message=row["message"], parent_run_id=row["parent_run_id"],
        step_index=row["step_index"], output_path=row["output_path"],
        spec=json.loads(row["spec_json"]) if row["spec_json"] else None, started_by=row["started_by"],
    )


def _schedule_from(row: sqlite3.Row) -> ScheduleRow:
    return ScheduleRow(
        id=row["id"], name=row["name"], job_id=row["job_id"], cron=row["cron"],
        params=json.loads(row["params_json"] or "{}"), enabled=bool(row["enabled"]),
    )


def _token_from(row: sqlite3.Row) -> ApiTokenRow:
    return ApiTokenRow(id=row["id"], name=row["name"], role=row["role"], token_hash=row["token_hash"],
                       created_at=row["created_at"], last_used_at=row["last_used_at"], revoked=bool(row["revoked"]))


def _user_from(row: sqlite3.Row) -> UserRecord:
    return UserRecord(
        username=row["username"], role=row["role"], password_hash=row["password_hash"],
        disabled=bool(row["disabled"]), session_epoch=row["session_epoch"], created_at=row["created_at"],
        updated_at=row["updated_at"], last_login_at=row["last_login_at"],
    )


def _tracking_request_from(row: sqlite3.Row) -> TrackingRequestRow:
    return TrackingRequestRow(
        username=row["username"], symbol=row["symbol"], name=row["name"], exchange=row["exchange"],
        type=row["type"], requested_at=row["requested_at"], configured=bool(row["configured"]),
        configured_at=row["configured_at"], last_checked_at=row["last_checked_at"],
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
        """Create the tables, then apply each migration above the file's user_version, one transaction each."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as conn:
            conn.executescript(SCHEMA)
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            for number in sorted(MIGRATIONS):
                if number > version:
                    conn.executescript(f"BEGIN;\n{MIGRATIONS[number]}\nPRAGMA user_version = {number};\nCOMMIT;")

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
                  limit: int = 50, offset: int = 0, include_steps: bool = False) -> List[RunRow]:
        """Newest first. Pipeline steps are left out unless include_steps (they show on their pipeline's run)."""
        where, values = [], []
        if not include_steps:
            where.append("parent_run_id IS NULL")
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

    def list_steps(self, parent_run_id: str) -> List[RunRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM runs WHERE parent_run_id = ? ORDER BY step_index, queued_at",
                                (parent_run_id,)).fetchall()
        return [_run_from(r) for r in rows]

    def last_run_per_job(self) -> Dict[str, RunRow]:
        """The newest run started on its own for each target (a job run as a pipeline step doesn't count)."""
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM runs WHERE parent_run_id IS NULL "
                                "ORDER BY queued_at ASC, id ASC").fetchall()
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
        """Delete runs queued before the cutoff. Returns their files: logs and executed notebooks."""
        with self._conn() as conn:
            rows = conn.execute("SELECT log_path, output_path FROM runs WHERE queued_at < ?",
                                (cutoff_iso,)).fetchall()
            conn.execute("DELETE FROM runs WHERE queued_at < ?", (cutoff_iso,))
        return [r["log_path"] for r in rows] + [r["output_path"] for r in rows if r["output_path"]]

    # ---------------------------------------------------------------- schedules
    def list_schedules(self) -> List[ScheduleRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM schedules ORDER BY id").fetchall()
        return [_schedule_from(r) for r in rows]

    def schedules_for(self, target: str) -> List[ScheduleRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM schedules WHERE job_id = ? ORDER BY id", (target,)).fetchall()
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

    # ---------------------------------------------------------------- pipelines
    def list_pipelines(self) -> List[PipelineRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM pipelines ORDER BY name COLLATE NOCASE, id").fetchall()
        return [PipelineRow(**dict(r)) for r in rows]

    def get_pipeline(self, pipeline_id: int) -> Optional[PipelineRow]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM pipelines WHERE id = ?", (pipeline_id,)).fetchone()
        return PipelineRow(**dict(row)) if row else None

    def get_steps(self, pipeline_id: int) -> List[StepRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM pipeline_steps WHERE pipeline_id = ? ORDER BY position",
                                (pipeline_id,)).fetchall()
        return [StepRow(kind=r["kind"], target=r["target"], params=json.loads(r["params_json"] or "{}"),
                        timeout_min=float(r["timeout_min"])) for r in rows]

    def save_pipeline(self, pipeline_id: Optional[int], name: str, description: str,
                      steps: Sequence[StepRow]) -> int:
        """Create (pipeline_id None) or update a pipeline; its steps are replaced, all in one transaction."""
        now = utc_now_iso()
        try:
            with self._conn() as conn:
                if pipeline_id is None:
                    cur = conn.execute("INSERT INTO pipelines (name, description, created_at, updated_at) "
                                       "VALUES (?, ?, ?, ?)", (name, description, now, now))
                    pipeline_id = int(cur.lastrowid)
                else:
                    cur = conn.execute("UPDATE pipelines SET name = ?, description = ?, updated_at = ? WHERE id = ?",
                                       (name, description, now, pipeline_id))
                    if cur.rowcount == 0:
                        raise ValueError(f"unknown pipeline: {pipeline_id}")
                conn.execute("DELETE FROM pipeline_steps WHERE pipeline_id = ?", (pipeline_id,))
                conn.executemany(
                    "INSERT INTO pipeline_steps (pipeline_id, position, kind, target, params_json, timeout_min) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    [(pipeline_id, position, step.kind, step.target, _value("params", step.params),
                      float(step.timeout_min)) for position, step in enumerate(steps)],
                )
        except sqlite3.IntegrityError:
            raise ValueError("a pipeline with this name already exists") from None
        return pipeline_id

    def delete_pipeline(self, pipeline_id: int) -> None:
        with self._conn() as conn:
            conn.execute("DELETE FROM pipeline_steps WHERE pipeline_id = ?", (pipeline_id,))
            conn.execute("DELETE FROM pipelines WHERE id = ?", (pipeline_id,))

    # ---------------------------------------------------------------- SQL editor history
    def add_query(self, sql: str, started_at: str, duration_ms: int, row_count: Optional[int],
                  error: Optional[str], username: Optional[str] = None) -> int:
        """Record a query; only the newest QUERY_HISTORY_KEEP are kept."""
        with self._conn() as conn:
            cur = conn.execute("INSERT INTO query_history (sql, started_at, duration_ms, row_count, error, username) "
                               "VALUES (?, ?, ?, ?, ?, ?)",
                               (sql, started_at, int(duration_ms), row_count, error, username))
            conn.execute("DELETE FROM query_history WHERE id NOT IN "
                         "(SELECT id FROM query_history ORDER BY id DESC LIMIT ?)", (QUERY_HISTORY_KEEP,))
            return int(cur.lastrowid)

    def list_queries(self, limit: int = 50) -> List[QueryRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM query_history ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [QueryRow(**dict(r)) for r in rows]

    # ---------------------------------------------------------------- users
    def insert_user(self, rec: UserRecord) -> None:
        """Raises sqlite3.IntegrityError if the username exists."""
        with self._conn() as conn:
            conn.execute(
                "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, "
                "updated_at, last_login_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (rec.username, rec.role, rec.password_hash, _value("disabled", rec.disabled), rec.session_epoch,
                 rec.created_at, rec.updated_at, rec.last_login_at),
            )

    def get_user(self, username: str) -> Optional[UserRecord]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM users WHERE username = ?", (username,)).fetchone()
        return _user_from(row) if row else None

    def list_users(self) -> List[UserRecord]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM users ORDER BY username").fetchall()
        return [_user_from(r) for r in rows]

    def update_user(self, username: str, **fields) -> None:
        if not fields:
            return
        sql, values = _assignments(fields, _USER_FIELDS)
        with self._conn() as conn:
            conn.execute(f"UPDATE users SET {sql} WHERE username = ?", values + [username])

    def delete_user(self, username: str) -> None:
        with self._conn() as conn:
            conn.execute("DELETE FROM users WHERE username = ?", (username,))

    # ---------------------------------------------------------------- API tokens
    def insert_token(self, name: str, role: str, token_hash: str, created_at: str) -> None:
        """Raises sqlite3.IntegrityError if the name or hash exists, or the role isn't a DB role."""
        with self._conn() as conn:
            conn.execute("INSERT INTO api_tokens (name, role, token_hash, created_at) VALUES (?, ?, ?, ?)",
                         (name, role, token_hash, created_at))

    def list_tokens(self) -> List[ApiTokenRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM api_tokens ORDER BY name").fetchall()
        return [_token_from(r) for r in rows]

    def get_token_by_hash(self, token_hash: str) -> Optional[ApiTokenRow]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM api_tokens WHERE token_hash = ?", (token_hash,)).fetchone()
        return _token_from(row) if row else None

    def revoke_token(self, name: str) -> bool:
        """True if an active token had that name."""
        with self._conn() as conn:
            cur = conn.execute("UPDATE api_tokens SET revoked = 1 WHERE name = ? AND revoked = 0", (name,))
        return cur.rowcount > 0

    def delete_revoked_token(self, name: str) -> None:
        with self._conn() as conn:
            conn.execute("DELETE FROM api_tokens WHERE name = ? AND revoked = 1", (name,))

    def touch_token(self, token_id: int, when: str) -> None:
        with self._conn() as conn:
            conn.execute("UPDATE api_tokens SET last_used_at = ? WHERE id = ?", (when, token_id))

    # ---------------------------------------------------------------- tracking requests
    def upsert_tracking_request(
        self,
        username: str,
        symbol: str,
        name: str,
        exchange: str,
        instrument_type: str,
        requested_at: str,
        configured: bool,
        configured_at: Optional[str],
        last_checked_at: Optional[str],
    ) -> Tuple[TrackingRequestRow, bool]:
        """Insert a tracking request idempotently on (username, symbol).

        Preserves the original requested_at on duplicates. When last_checked_at is given,
        propagates the observed global config membership fields to all rows for that symbol.
        Returns (row, created).
        """
        with self._conn() as conn:
            cur = conn.execute(
                "INSERT INTO tracking_requests "
                "(username, symbol, name, exchange, type, requested_at, configured, configured_at, last_checked_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(username, symbol) DO NOTHING",
                (username, symbol, name, exchange, instrument_type, requested_at,
                 _value("configured", configured), configured_at, last_checked_at),
            )
            created = cur.rowcount == 1
            if not created:
                conn.execute(
                    "UPDATE tracking_requests SET name = ?, exchange = ?, type = ? "
                    "WHERE username = ? AND symbol = ?",
                    (name, exchange, instrument_type, username, symbol),
                )
            if last_checked_at is not None:
                conn.execute(
                    "UPDATE tracking_requests SET configured = ?, configured_at = ?, last_checked_at = ? "
                    "WHERE symbol = ?",
                    (_value("configured", configured), configured_at, last_checked_at, symbol),
                )
            row = conn.execute(
                "SELECT * FROM tracking_requests WHERE username = ? AND symbol = ?",
                (username, symbol),
            ).fetchone()
        return _tracking_request_from(row), created

    def get_tracking_request(self, username: str, symbol: str) -> Optional[TrackingRequestRow]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM tracking_requests WHERE username = ? AND symbol = ?",
                (username, symbol),
            ).fetchone()
        return _tracking_request_from(row) if row else None

    def list_tracking_requests(self, username: str) -> List[TrackingRequestRow]:
        """Newest requested_at first, tie-broken by symbol ascending."""
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM tracking_requests WHERE username = ? ORDER BY requested_at DESC, symbol ASC",
                (username,),
            ).fetchall()
        return [_tracking_request_from(r) for r in rows]

    def list_requested_symbols(self, symbol: Optional[str] = None) -> List[RequestedSymbol]:
        """Summaries for the workspace, without requester identities."""
        where = "WHERE symbol = ?" if symbol is not None else ""
        args = (symbol,) if symbol is not None else ()
        with self._conn() as conn:
            rows = conn.execute(
                "WITH ranked AS ("
                " SELECT symbol, name, exchange, type, requested_at,"
                " COUNT(*) OVER (PARTITION BY symbol) AS request_count,"
                " ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY requested_at DESC, rowid DESC) AS rank"
                f" FROM tracking_requests {where}"
                ") SELECT symbol, name, exchange, type, requested_at, request_count FROM ranked"
                " WHERE rank = 1 ORDER BY requested_at DESC, symbol ASC",
                args,
            ).fetchall()
        return [RequestedSymbol(**dict(row)) for row in rows]

    def get_symbol_tracking_states(
        self, symbols: Sequence[str]
    ) -> Dict[str, Tuple[bool, Optional[str], Optional[str]]]:
        """Latest observed (configured, configured_at, last_checked_at) per symbol across all requests."""
        unique = list(dict.fromkeys(symbols))
        if not unique:
            return {}
        marks = ", ".join("?" for _ in unique)
        with self._conn() as conn:
            rows = conn.execute(
                f"SELECT symbol, configured, configured_at, last_checked_at "
                f"FROM tracking_requests WHERE symbol IN ({marks}) AND last_checked_at IS NOT NULL "
                f"ORDER BY last_checked_at ASC",
                unique,
            ).fetchall()
        out: Dict[str, Tuple[bool, Optional[str], Optional[str]]] = {}
        for r in rows:
            out[r["symbol"]] = (bool(r["configured"]), r["configured_at"], r["last_checked_at"])
        return out

    def update_tracking_membership(
        self, updates: Sequence[Tuple[str, bool, Optional[str], str]]
    ) -> None:
        """Persist observed (configured, configured_at, last_checked_at) for each symbol."""
        if not updates:
            return
        with self._conn() as conn:
            conn.executemany(
                "UPDATE tracking_requests SET configured = ?, configured_at = ?, last_checked_at = ? "
                "WHERE symbol = ?",
                [(_value("configured", cfg), cfg_at, checked_at, symbol)
                 for symbol, cfg, cfg_at, checked_at in updates],
            )
