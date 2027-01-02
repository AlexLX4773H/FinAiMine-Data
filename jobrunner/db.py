"""SQLite store for runs, schedules, pipelines and SQL history (one short-lived connection per call)."""

import json
import logging
import secrets
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Set, Tuple

from jobrunner.portfolio_seal import PortfolioSealer
from jobrunner.tracking_store import RequestedSymbol, TrackingDetachError, TrackingRequestRow, TrackingStore
from workspace.catalog import US_NAME

logger = logging.getLogger(__name__)

ENV_ADMIN_ACCOUNT_ID = "env-admin"
PORTFOLIO_META_CLEANUP = "cleanup_pending"
PORTFOLIO_META_KEY_CHECK = "key_check"


def new_account_id() -> str:
    """Return a fresh random opaque 32-hex account identifier."""
    return secrets.token_hex(16)


def _split_sql(script: str) -> List[str]:
    """Split a SQL script into individual statements without triggering executescript's implicit COMMIT."""
    statements: List[str] = []
    buf = ""
    for line in script.splitlines(keepends=True):
        buf += line
        if sqlite3.complete_statement(buf):
            stripped = buf.strip()
            if stripped:
                statements.append(stripped)
            buf = ""
    if buf.strip():
        statements.append(buf.strip())
    return statements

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

# The private ID key survives session signing-key changes. Commit it before exporting
# v4 rows so an interrupted export can be safely retried with the same IDs.
_V5 = """
CREATE TABLE tracking_identity (id INTEGER PRIMARY KEY CHECK (id=1), secret BLOB NOT NULL);
INSERT INTO tracking_identity VALUES (1, randomblob(32));
"""

# v6: allow the dashboard-only `viewer` role on user accounts. API tokens stay reader..contributor.
_V6 = """
CREATE TABLE users_v6 (
  username      TEXT PRIMARY KEY,
  role          TEXT NOT NULL CHECK (role IN ('viewer','reader','writer','contributor')),
  password_hash TEXT NOT NULL,
  disabled      INTEGER NOT NULL DEFAULT 0,
  session_epoch INTEGER NOT NULL,
  created_at    TEXT NOT NULL,
  updated_at    TEXT NOT NULL,
  last_login_at TEXT
);
INSERT INTO users_v6 (username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at)
  SELECT username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at
  FROM users;
DROP TABLE users;
ALTER TABLE users_v6 RENAME TO users;
"""

# v7: account email/origin, signup daily counter, reserved usernames, and role access requests.
_V7 = """
ALTER TABLE users ADD COLUMN email TEXT;
ALTER TABLE users ADD COLUMN created_via TEXT NOT NULL DEFAULT 'admin' CHECK (created_via IN ('admin','signup'));
CREATE TABLE signup_daily_counts (
  utc_date TEXT PRIMARY KEY,
  count    INTEGER NOT NULL CHECK (count >= 0)
);
CREATE TABLE reserved_usernames (
  username    TEXT PRIMARY KEY,
  reason      TEXT NOT NULL,
  reserved_at TEXT NOT NULL
);
CREATE TABLE access_requests (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  username       TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
  from_role      TEXT NOT NULL CHECK (from_role IN ('viewer','reader','writer','contributor')),
  requested_role TEXT NOT NULL CHECK (requested_role IN ('reader','writer','contributor')),
  reason         TEXT NOT NULL DEFAULT '',
  status         TEXT NOT NULL CHECK (status IN ('pending','approved','rejected','withdrawn','cancelled')),
  created_at     TEXT NOT NULL,
  CHECK (
    (from_role = 'viewer' AND requested_role IN ('reader','writer','contributor'))
    OR (from_role = 'reader' AND requested_role IN ('writer','contributor'))
    OR (from_role = 'writer' AND requested_role = 'contributor')
  )
);
CREATE UNIQUE INDEX idx_access_requests_pending ON access_requests(username) WHERE status = 'pending';
CREATE INDEX idx_access_requests_user_id ON access_requests(username, id DESC);
INSERT OR IGNORE INTO reserved_usernames (username, reason, reserved_at)
  SELECT DISTINCT lower(trim(started_by)), 'history', strftime('%Y-%m-%dT%H:%M:%S+00:00', 'now')
  FROM runs
  WHERE started_by IS NOT NULL AND trim(started_by) != ''
    AND lower(trim(started_by)) NOT IN (SELECT username FROM users);
INSERT OR IGNORE INTO reserved_usernames (username, reason, reserved_at)
  SELECT DISTINCT lower(trim(username)), 'history', strftime('%Y-%m-%dT%H:%M:%S+00:00', 'now')
  FROM query_history
  WHERE username IS NOT NULL AND trim(username) != ''
    AND lower(trim(username)) NOT IN (SELECT username FROM users);
"""

# v8: the portfolios people upload on the dashboard. owner is user:<name> or admin:<name>; the .env admin has no row
# in users, so delete_user removes a person's portfolios instead of a foreign key.
_V8 = """
CREATE TABLE portfolios (
  id         TEXT PRIMARY KEY,
  owner      TEXT NOT NULL,
  name       TEXT NOT NULL,
  name_key   TEXT NOT NULL,
  version    INTEGER NOT NULL CHECK (version >= 1),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  UNIQUE (owner, name_key)
);
CREATE TABLE portfolio_holdings (
  portfolio_id   TEXT NOT NULL REFERENCES portfolios(id) ON DELETE CASCADE,
  instrument_key TEXT NOT NULL,
  kind           TEXT NOT NULL CHECK (kind IN ('EQUITY','ETF','MUTUALFUND')),
  name           TEXT NOT NULL,
  ticker         TEXT,
  scheme_code    TEXT,
  quantity       REAL NOT NULL CHECK (quantity > 0),
  cost           REAL CHECK (cost >= 0),
  PRIMARY KEY (portfolio_id, instrument_key),
  CHECK ((ticker IS NULL) != (scheme_code IS NULL))
);
"""

# v9: permanent opaque account_id per stored account, sealed portfolios, and metadata (cleanup flag + key check).
# Existing plain-text rows in portfolios/portfolio_holdings are moved by Db.migrate_portfolios() at app start
# because SQL migrations have no key.
_V9 = """
CREATE TABLE users_v9 (
  username      TEXT PRIMARY KEY,
  role          TEXT NOT NULL CHECK (role IN ('viewer','reader','writer','contributor')),
  password_hash TEXT NOT NULL,
  disabled      INTEGER NOT NULL DEFAULT 0,
  session_epoch INTEGER NOT NULL,
  created_at    TEXT NOT NULL,
  updated_at    TEXT NOT NULL,
  last_login_at TEXT,
  email         TEXT,
  created_via   TEXT NOT NULL DEFAULT 'admin' CHECK (created_via IN ('admin','signup')),
  account_id    TEXT NOT NULL UNIQUE
);
INSERT INTO users_v9 (
  username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at, email, created_via, account_id
)
  SELECT
    username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at, email, created_via,
    lower(hex(randomblob(16)))
  FROM users;
DROP TABLE users;
ALTER TABLE users_v9 RENAME TO users;
CREATE TABLE portfolios_sealed (
  id         TEXT PRIMARY KEY,
  owner      TEXT NOT NULL,
  name_mac   TEXT NOT NULL,
  version    INTEGER NOT NULL CHECK (version >= 1),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  sealed     BLOB NOT NULL,
  UNIQUE (owner, name_mac)
);
CREATE TABLE portfolio_meta (
  key   TEXT PRIMARY KEY,
  value BLOB NOT NULL
);
INSERT INTO portfolio_meta (key, value) VALUES ('tracking_detach_pending', X'31');
"""

# v10: when each schedule was last handled, so one that came due while the computer was off still runs (scheduler.py).
_V10 = """
ALTER TABLE schedules ADD COLUMN last_due_at TEXT;
"""

# v11: which sets of built-in schedules were added, so a deleted one doesn't come back (Db.add_schedules_once).
_V11 = """
CREATE TABLE schedule_sets (
  name     TEXT PRIMARY KEY,
  added_at TEXT NOT NULL
);
"""

# v12: which queries were about US stocks (names_us is a function of this file), and the newest runs without a sort.
_V12 = """
ALTER TABLE query_history ADD COLUMN uses_us INTEGER NOT NULL DEFAULT 0;
UPDATE query_history SET uses_us = 1 WHERE names_us(sql) OR names_us(error);
CREATE INDEX idx_runs_queued ON runs(parent_run_id, queued_at DESC, id DESC);
"""

# v13: detach requests before dropping users so ON DELETE CASCADE cannot erase the history.
# Preserve the AUTOINCREMENT high-water mark even if the newest request's account was deleted.
_V13 = """
CREATE TEMP TABLE requests_v12 AS SELECT * FROM access_requests;
CREATE TEMP TABLE request_sequence AS SELECT * FROM sqlite_sequence WHERE name = 'access_requests';
DROP TABLE access_requests;
CREATE TABLE users_v13 (
  username      TEXT PRIMARY KEY,
  role          TEXT NOT NULL CHECK (role IN ('viewer','reader','reader_plus','writer','contributor')),
  password_hash TEXT NOT NULL,
  disabled      INTEGER NOT NULL DEFAULT 0,
  session_epoch INTEGER NOT NULL,
  created_at    TEXT NOT NULL,
  updated_at    TEXT NOT NULL,
  last_login_at TEXT,
  email         TEXT,
  created_via   TEXT NOT NULL DEFAULT 'admin' CHECK (created_via IN ('admin','signup')),
  account_id    TEXT NOT NULL UNIQUE
);
INSERT INTO users_v13 SELECT * FROM users;
DROP TABLE users;
ALTER TABLE users_v13 RENAME TO users;
CREATE TABLE access_requests (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  username       TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
  from_role      TEXT NOT NULL CHECK (from_role IN ('viewer','reader','reader_plus','writer','contributor')),
  requested_role TEXT NOT NULL CHECK (requested_role IN ('reader','reader_plus','writer','contributor')),
  reason         TEXT NOT NULL DEFAULT '',
  status         TEXT NOT NULL CHECK (status IN ('pending','approved','rejected','withdrawn','cancelled')),
  created_at     TEXT NOT NULL,
  CHECK (
    (from_role = 'viewer' AND requested_role IN ('reader','reader_plus','writer','contributor'))
    OR (from_role = 'reader' AND requested_role IN ('reader_plus','writer','contributor'))
    OR (from_role = 'reader_plus' AND requested_role IN ('writer','contributor'))
    OR (from_role = 'writer' AND requested_role = 'contributor')
  )
);
CREATE UNIQUE INDEX idx_access_requests_pending ON access_requests(username) WHERE status = 'pending';
CREATE INDEX idx_access_requests_user_id ON access_requests(username, id DESC);
INSERT INTO access_requests SELECT * FROM requests_v12;
DELETE FROM sqlite_sequence WHERE name = 'access_requests';
INSERT INTO sqlite_sequence (name, seq) SELECT name, seq FROM request_sequence;
DROP TABLE request_sequence;
DROP TABLE requests_v12;
"""

MIGRATIONS = {1: _V1, 2: _V2, 3: _V3, 4: _V4, 5: _V5, 6: _V6, 7: _V7, 8: _V8, 9: _V9,
              10: _V10, 11: _V11, 12: _V12, 13: _V13}
SCHEMA_VERSION = max(MIGRATIONS)
QUERY_HISTORY_KEEP = 500

_RUN_FIELDS = ("job_id", "params", "status", "trigger", "queued_at", "started_at",
               "finished_at", "exit_code", "message", "log_path", "parent_run_id", "step_index",
               "output_path", "spec", "started_by")
INTERRUPTED = "interrupted by restart"  # the message of a run that a restart of the app or the computer cut off

_SCHEDULE_FIELDS = ("name", "job_id", "cron", "params", "enabled", "last_due_at")
_USER_FIELDS = ("role", "password_hash", "disabled", "session_epoch", "updated_at", "last_login_at", "email")
_COLUMNS = {"params": "params_json", "trigger": '"trigger"', "spec": "spec_json"}
_ROLE_RANK = {"viewer": 0, "reader": 1, "reader_plus": 2, "writer": 3, "contributor": 4}


class UsernameTakenError(Exception):
    pass


class DailySignupLimitError(Exception):
    pass


class StaleAccountError(Exception):
    pass


class PendingEmailChangeError(Exception):
    pass


class PendingRequestExistsError(Exception):
    pass


class EmailRequiredError(Exception):
    pass


class InvalidRoleRequestError(Exception):
    pass


class StaleRequestError(Exception):
    pass


class NoSuchUserError(Exception):
    pass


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
    uses_us: bool = False  # it named or read something of the US


@dataclass
class UserRecord:
    username: str
    role: str  # viewer, reader, reader_plus, writer or contributor; the admin is the .env user and has no row
    password_hash: str
    disabled: bool
    session_epoch: int  # changing it ends every session of this user
    created_at: str
    updated_at: str
    last_login_at: Optional[str] = None
    email: Optional[str] = None
    created_via: str = "admin"
    account_id: str = ""


@dataclass(frozen=True)
class AccessRequestRow:
    id: int
    username: str
    from_role: str
    requested_role: str
    reason: str
    status: str
    created_at: str
    email: Optional[str] = None
    current_role: Optional[str] = None
    disabled: bool = False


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
    last_due_at: Optional[str] = None  # when it was last queued, or set up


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


@dataclass(frozen=True)
class HiddenRuns:
    """The runs a list leaves out."""

    jobs: Sequence[str]  # every run of these jobs
    run: Callable[[RunRow], bool]  # asked for each run of a pipeline or notebook: is it hidden?


def _names_us(text: Optional[str]) -> bool:
    return bool(text and US_NAME.search(text))


def _like_pattern(term: str) -> str:
    escaped = term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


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
        last_due_at=row["last_due_at"],
    )


def _token_from(row: sqlite3.Row) -> ApiTokenRow:
    return ApiTokenRow(id=row["id"], name=row["name"], role=row["role"], token_hash=row["token_hash"],
                       created_at=row["created_at"], last_used_at=row["last_used_at"], revoked=bool(row["revoked"]))


def _user_from(row: sqlite3.Row) -> UserRecord:
    return UserRecord(
        username=row["username"], role=row["role"], password_hash=row["password_hash"],
        disabled=bool(row["disabled"]), session_epoch=row["session_epoch"], created_at=row["created_at"],
        updated_at=row["updated_at"], last_login_at=row["last_login_at"],
        email=row["email"], created_via=row["created_via"], account_id=row["account_id"],
    )


def _access_request_from(row: sqlite3.Row) -> AccessRequestRow:
    keys = row.keys()
    return AccessRequestRow(
        id=int(row["id"]),
        username=row["username"],
        from_role=row["from_role"],
        requested_role=row["requested_role"],
        reason=row["reason"],
        status=row["status"],
        created_at=row["created_at"],
        email=row["email"] if "email" in keys else None,
        current_role=row["current_role"] if "current_role" in keys else None,
        disabled=bool(row["disabled"]) if "disabled" in keys else False,
    )


class _CleanupIncomplete(Exception):
    pass


class Db(TrackingStore):
    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA secure_delete = ON")
        try:
            yield conn
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _require_active_account(
        conn: sqlite3.Connection,
        username: str,
        expected_account_id: str,
        *,
        from_env: bool = False,
    ) -> None:
        if from_env:
            if expected_account_id != ENV_ADMIN_ACCOUNT_ID:
                raise StaleAccountError()
            return
        if expected_account_id == ENV_ADMIN_ACCOUNT_ID:
            raise StaleAccountError()
        row = conn.execute(
            "SELECT account_id, disabled FROM users WHERE username = ?", (username,)
        ).fetchone()
        if row is None or bool(row["disabled"]) or row["account_id"] != expected_account_id:
            raise StaleAccountError()

    def require_active_account(
        self,
        username: str,
        expected_account_id: str,
        *,
        from_env: bool = False,
    ) -> None:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._require_active_account(conn, username, expected_account_id, from_env=from_env)

    def init(self, *, admin_username: Optional[str] = None) -> None:
        """Create the tables and apply pending migrations under one write lock."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout = 30000")
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA secure_delete = ON")
            conn.execute("PRAGMA legacy_alter_table = ON")
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.create_function("names_us", 1, _names_us, deterministic=True)
            conn.execute("BEGIN IMMEDIATE")
            for stmt in _split_sql(SCHEMA):
                if stmt.upper().startswith("PRAGMA JOURNAL_MODE"):
                    continue
                conn.execute(stmt)
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if version > SCHEMA_VERSION:
                raise RuntimeError(
                    f"Database schema version {version} is newer than supported version {SCHEMA_VERSION}."
                )
            for number in sorted(MIGRATIONS):
                if number > version:
                    for stmt in _split_sql(MIGRATIONS[number]):
                        conn.execute(stmt)
                    conn.execute(f"PRAGMA user_version = {number}")
            fk_issues = conn.execute("PRAGMA foreign_key_check").fetchall()
            if fk_issues:
                raise RuntimeError("Database foreign key check failed after schema migration.")
            conn.execute("COMMIT")
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA legacy_alter_table = OFF")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        self._init_tracking()
        self.detach_legacy_tracking_links(admin_username=admin_username)

    def portfolio_cleanup_pending(self) -> bool:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT 1 FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_CLEANUP,)
            ).fetchone()
            return row is not None

    def migrate_portfolios(self, sealer: PortfolioSealer, *, admin_username: Optional[str] = None) -> int:
        """Seal and move legacy plain-text portfolio rows into portfolios_sealed, then scrub the file and WAL.

        Records a persistent cleanup-pending flag inside the same transaction that moves rows.
        On every start while pending, runs VACUUM + wal_checkpoint(TRUNCATE) and verifies both
        before clearing the flag; if cleanup cannot complete, the flag stays set and callers must
        fail portfolio routes closed with 503 while allowing the rest of the app to start.
        """
        conn = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA secure_delete = ON")
            conn.execute("BEGIN IMMEDIATE")
            has_legacy = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'portfolios'"
            ).fetchone()
            migrated = 0
            orphans = 0
            if has_legacy is not None:
                has_holdings = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'portfolio_holdings'"
                ).fetchone() is not None
                legacy_rows = conn.execute(
                    "SELECT id, owner, name, version, created_at, updated_at FROM portfolios ORDER BY created_at, id"
                ).fetchall()
                user_ids = {
                    r["username"]: r["account_id"]
                    for r in conn.execute("SELECT username, account_id FROM users").fetchall()
                }
                holdings_by_id: Dict[str, List[Dict[str, Any]]] = {}
                if has_holdings:
                    for h in conn.execute(
                        "SELECT portfolio_id, instrument_key, kind, name, ticker, scheme_code, quantity, cost "
                        "FROM portfolio_holdings ORDER BY portfolio_id, name, instrument_key"
                    ).fetchall():
                        holdings_by_id.setdefault(h["portfolio_id"], []).append({
                            "key": h["instrument_key"],
                            "kind": h["kind"],
                            "name": h["name"],
                            "ticker": h["ticker"],
                            "scheme_code": h["scheme_code"],
                            "quantity": float(h["quantity"]),
                            "cost": None if h["cost"] is None else float(h["cost"]),
                        })
                for row in legacy_rows:
                    old_owner = row["owner"]
                    if old_owner.startswith("user:") and old_owner[5:] in user_ids:
                        new_owner = f"user:{user_ids[old_owner[5:]]}"
                    elif admin_username is not None and old_owner == f"admin:{admin_username}":
                        new_owner = f"admin:{ENV_ADMIN_ACCOUNT_ID}"
                    else:
                        new_owner = old_owner
                        orphans += 1
                    portfolio_id = row["id"]
                    name_mac, sealed = sealer.seal(
                        new_owner, portfolio_id, row["name"], holdings_by_id.get(portfolio_id, [])
                    )
                    conn.execute(
                        "INSERT INTO portfolios_sealed (id, owner, name_mac, version, created_at, updated_at, sealed) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (portfolio_id, new_owner, name_mac, row["version"], row["created_at"], row["updated_at"], sealed),
                    )
                if has_holdings:
                    conn.execute("DELETE FROM portfolio_holdings")
                conn.execute("DELETE FROM portfolios")
                if has_holdings:
                    conn.execute("DROP TABLE portfolio_holdings")
                conn.execute("DROP TABLE portfolios")
                conn.execute(
                    "INSERT OR REPLACE INTO portfolio_meta (key, value) VALUES (?, ?)",
                    (PORTFOLIO_META_CLEANUP, b"1"),
                )
                migrated = len(legacy_rows)
                conn.execute("COMMIT")
                if orphans:
                    logger.warning(
                        "Migrated %d legacy portfolio(s) whose account no longer exists; kept sealed under their old owner.",
                        orphans,
                    )
            else:
                conn.execute("ROLLBACK")

            pending = conn.execute(
                "SELECT 1 FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_CLEANUP,)
            ).fetchone()
            if pending is not None:
                try:
                    conn.execute("VACUUM")
                    checkpoint = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                    freelist = conn.execute("PRAGMA freelist_count").fetchone()[0]
                    if checkpoint is None or checkpoint[0] != 0 or freelist != 0:
                        raise _CleanupIncomplete()
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute("DELETE FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_CLEANUP,))
                    conn.execute("COMMIT")
                except (sqlite3.Error, _CleanupIncomplete):
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    logger.error(
                        "Portfolio migration cleanup did not finish; portfolio routes stay unavailable (503) "
                        "until a restart completes VACUUM and WAL truncation."
                    )
            return migrated
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def verify_or_init_portfolio_key(self, sealer: PortfolioSealer) -> bool:
        """Verify the stored key-check value (or replace it when no portfolios exist). True when usable."""
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            meta = conn.execute(
                "SELECT value FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_KEY_CHECK,)
            ).fetchone()
            count = conn.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0]
            if meta is None:
                if count > 0:
                    sample = conn.execute(
                        "SELECT id, owner, name_mac, sealed FROM portfolios_sealed LIMIT 1"
                    ).fetchone()
                    try:
                        sealer.open(
                            sample["owner"], sample["id"], sample["sealed"], expected_name_mac=sample["name_mac"]
                        )
                    except Exception:
                        return False
                conn.execute(
                    "INSERT OR REPLACE INTO portfolio_meta (key, value) VALUES (?, ?)",
                    (PORTFOLIO_META_KEY_CHECK, sealer.seal_check()),
                )
                return True
            if sealer.verify_check(meta["value"]):
                return True
            if count == 0:
                conn.execute(
                    "INSERT OR REPLACE INTO portfolio_meta (key, value) VALUES (?, ?)",
                    (PORTFOLIO_META_KEY_CHECK, sealer.seal_check()),
                )
                return True
            return False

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
                  limit: int = 50, offset: int = 0, include_steps: bool = False,
                  hidden: Optional[HiddenRuns] = None, q: Optional[str] = None,
                  job_titles: Optional[Mapping[str, str]] = None) -> List[RunRow]:
        """Newest first. Pipeline steps are left out unless include_steps (they show on their pipeline's run).

        `hidden` runs are left out before limit and offset count, so a page is full whatever was left out.
        """
        where, values = [], []
        if not include_steps:
            where.append("parent_run_id IS NULL")
        if job_id:
            where.append("job_id = ?")
            values.append(job_id)
        if status:
            where.append("status = ?")
            values.append(status)
        if hidden is not None and hidden.jobs:
            where.append(f"job_id NOT IN ({', '.join('?' * len(hidden.jobs))})")
            values.extend(hidden.jobs)
        query = (q or "").strip()[:200]
        if query:
            for term in dict.fromkeys(query.lower().split()):
                pattern = _like_pattern(term)
                clauses = [
                    "lower(id) LIKE ? ESCAPE '\\'",
                    "lower(job_id) LIKE ? ESCAPE '\\'",
                    'lower("trigger") LIKE ? ESCAPE \'\\\'',
                    "lower(COALESCE(started_by, '')) LIKE ? ESCAPE '\\'",
                    "lower(COALESCE(json_extract(spec_json, '$.name'), '')) LIKE ? ESCAPE '\\'",
                    "EXISTS (SELECT 1 FROM pipelines p WHERE runs.job_id = 'pipeline:' || p.id "
                    "AND lower(p.name) LIKE ? ESCAPE '\\')",
                ]
                values.extend([pattern] * 6)
                if job_titles:
                    matched_ids = [jid for jid, title in job_titles.items() if term in title.lower()]
                    if matched_ids:
                        clauses.append(f"job_id IN ({', '.join('?' * len(matched_ids))})")
                        values.extend(matched_ids)
                where.append(f"({' OR '.join(clauses)})")
        clause = f"WHERE {' AND '.join(where)}" if where else ""
        sql = f"SELECT * FROM runs {clause} ORDER BY queued_at DESC, id DESC"
        with self._conn() as conn:
            if hidden is None:
                rows = conn.execute(f"{sql} LIMIT ? OFFSET ?", values + [limit, offset]).fetchall()
            else:
                rows = list(islice(self._visible(conn.execute(sql, values), hidden), offset, offset + limit))
        return [_run_from(r) for r in rows]

    @staticmethod
    def _visible(rows: Iterable[sqlite3.Row], hidden: HiddenRuns) -> Iterator[sqlite3.Row]:
        for row in rows:
            if ":" not in row["job_id"] or not hidden.run(_run_from(row)):
                yield row

    def run_targets(self) -> Set[str]:
        """Every target that has runs: job ids, pipeline:<id>, notebook:<path>."""
        with self._conn() as conn:
            return {row[0] for row in conn.execute("SELECT DISTINCT job_id FROM runs")}

    def list_steps(self, parent_run_id: str) -> List[RunRow]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM runs WHERE parent_run_id = ? ORDER BY step_index, queued_at",
                                (parent_run_id,)).fetchall()
        return [_run_from(r) for r in rows]

    def last_run_per_job(self, hidden: Optional[HiddenRuns] = None) -> Dict[str, RunRow]:
        """The newest run started on its own for each target (a job run as a pipeline step doesn't count)."""
        wanted = self.run_targets() - set(hidden.jobs if hidden is not None else ())
        latest: Dict[str, RunRow] = {}
        with self._conn() as conn:
            for target in wanted:
                # The + keeps SQLite on the job_id index. Older versions (Docker's 3.40) take idx_runs_queued to save
                # the sort, and then read every run there is to find the few of a rarely run target.
                rows = conn.execute("SELECT * FROM runs WHERE job_id = ? AND +parent_run_id IS NULL "
                                    "ORDER BY queued_at DESC, id DESC", (target,))
                row = next(self._visible(rows, hidden) if hidden is not None else rows, None)
                if row is not None:
                    latest[target] = _run_from(row)
        return latest

    def mark_interrupted(self) -> int:
        with self._conn() as conn:
            cur = conn.execute(
                "UPDATE runs SET status = 'FAILED', message = ?, finished_at = ? "
                "WHERE status IN ('QUEUED', 'RUNNING')",
                (INTERRUPTED, utc_now_iso()),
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
                "INSERT INTO schedules (name, job_id, cron, params_json, enabled, last_due_at) VALUES (?, ?, ?, ?, ?, ?)",
                (name, job_id, cron, _value("params", params), _value("enabled", enabled), utc_now_iso()),
            )
            return int(cur.lastrowid)

    def add_schedules_once(self, set_name: str, schedules: Sequence[Tuple[str, str, str]]) -> bool:
        """Insert (name, job id, cron) rows, switched off, the first time this set is seen. True if they were added."""
        now = utc_now_iso()
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if not conn.execute("INSERT OR IGNORE INTO schedule_sets (name, added_at) VALUES (?, ?)",
                                (set_name, now)).rowcount:
                return False
            conn.executemany("INSERT INTO schedules (name, job_id, cron, enabled, last_due_at) VALUES (?, ?, ?, 0, ?)",
                             [(*row, now) for row in schedules])
        return True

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
                  error: Optional[str], username: Optional[str] = None, *, uses_us: bool) -> int:
        """Record a query; only the newest QUERY_HISTORY_KEEP are kept."""
        with self._conn() as conn:
            cur = conn.execute("INSERT INTO query_history (sql, started_at, duration_ms, row_count, error, username, "
                               "uses_us) VALUES (?, ?, ?, ?, ?, ?, ?)",
                               (sql, started_at, int(duration_ms), row_count, error, username, int(uses_us)))
            conn.execute("DELETE FROM query_history WHERE id NOT IN "
                         "(SELECT id FROM query_history ORDER BY id DESC LIMIT ?)", (QUERY_HISTORY_KEEP,))
            return int(cur.lastrowid)

    def list_queries(self, limit: int, *, include_us: bool) -> List[QueryRow]:
        """The newest queries; without include_us, the newest that have nothing to do with the US."""
        where = "" if include_us else "WHERE uses_us = 0 "
        with self._conn() as conn:
            rows = conn.execute(f"SELECT * FROM query_history {where}ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [QueryRow(**{**dict(r), "uses_us": bool(r["uses_us"])}) for r in rows]

    def clear_queries(self, username: Optional[str] = None) -> None:
        """Delete all query history (when username is None), or only the rows run by `username`."""
        with self._conn() as conn:
            if username is None:
                conn.execute("DELETE FROM query_history")
            else:
                conn.execute("DELETE FROM query_history WHERE username = ?", (username,))

    # ---------------------------------------------------------------- users
    def insert_user(
        self,
        rec: UserRecord,
        *,
        lift_reservation: bool = False,
        admin_username: Optional[str] = None,
    ) -> None:
        """Raises sqlite3.IntegrityError if the username or account_id exists."""
        account_id = rec.account_id or new_account_id()
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if lift_reservation:
                was_reserved = conn.execute(
                    "SELECT 1 FROM reserved_usernames WHERE username = ?", (rec.username,)
                ).fetchone()
                if was_reserved is not None and (admin_username is None or rec.username != admin_username):
                    self._detach_tracking_requests_locked(rec.username)
            conn.execute(
                "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, "
                "updated_at, last_login_at, email, created_via, account_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (rec.username, rec.role, rec.password_hash, _value("disabled", rec.disabled), rec.session_epoch,
                 rec.created_at, rec.updated_at, rec.last_login_at, rec.email, rec.created_via, account_id),
            )
            if lift_reservation:
                conn.execute("DELETE FROM reserved_usernames WHERE username = ?", (rec.username,))

    def create_signup_user(self, rec: UserRecord, utc_date: str, daily_limit: int) -> None:
        """Atomically reserve-check, cap-check, insert a signup viewer, and increment the UTC day counter."""
        account_id = rec.account_id or new_account_id()
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT 1 FROM reserved_usernames WHERE username = ?", (rec.username,)).fetchone():
                raise UsernameTakenError()
            if conn.execute("SELECT 1 FROM users WHERE username = ?", (rec.username,)).fetchone():
                raise UsernameTakenError()
            row = conn.execute("SELECT count FROM signup_daily_counts WHERE utc_date = ?", (utc_date,)).fetchone()
            current_count = int(row["count"]) if row else 0
            if current_count >= daily_limit:
                raise DailySignupLimitError()
            try:
                conn.execute(
                    "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, "
                    "updated_at, last_login_at, email, created_via, account_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (rec.username, rec.role, rec.password_hash, _value("disabled", rec.disabled), rec.session_epoch,
                     rec.created_at, rec.updated_at, rec.last_login_at, rec.email, rec.created_via, account_id),
                )
            except sqlite3.IntegrityError:
                raise UsernameTakenError() from None
            conn.execute(
                "INSERT INTO signup_daily_counts (utc_date, count) VALUES (?, 1) "
                "ON CONFLICT (utc_date) DO UPDATE SET count = count + 1",
                (utc_date,),
            )

    def signup_count_for_date(self, utc_date: str) -> int:
        with self._conn() as conn:
            row = conn.execute("SELECT count FROM signup_daily_counts WHERE utc_date = ?", (utc_date,)).fetchone()
        return int(row["count"]) if row else 0

    def is_username_reserved(self, username: str) -> bool:
        with self._conn() as conn:
            row = conn.execute("SELECT 1 FROM reserved_usernames WHERE username = ?", (username,)).fetchone()
        return row is not None

    def reserve_usernames(self, names: Sequence[str], reason: str = "manual") -> int:
        """Reserve normalized usernames that do not currently have an account in `users`."""
        now = utc_now_iso()
        added = 0
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for name in names:
                if conn.execute("SELECT 1 FROM users WHERE username = ?", (name,)).fetchone():
                    continue
                cur = conn.execute(
                    "INSERT OR IGNORE INTO reserved_usernames (username, reason, reserved_at) VALUES (?, ?, ?)",
                    (name, reason, now),
                )
                added += cur.rowcount
        return added

    def list_reserved_usernames(self) -> List[str]:
        with self._conn() as conn:
            rows = conn.execute("SELECT username FROM reserved_usernames ORDER BY username").fetchall()
        return [r["username"] for r in rows]

    def seed_reservations_from_user_state(self, state_db_path: Path) -> int:
        """Reserve orphan username-keyed rows from Data's user_state.db at startup."""
        path = Path(state_db_path)
        if not path.is_file():
            return 0
        try:
            state_conn = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=5)
            try:
                has_table = state_conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'user_state'"
                ).fetchone()
                if not has_table:
                    return 0
                raw_names = [
                    str(row[0]).strip().lower()
                    for row in state_conn.execute(
                        "SELECT DISTINCT username FROM user_state WHERE username IS NOT NULL AND trim(username) != ''"
                    ).fetchall()
                ]
            finally:
                state_conn.close()
        except sqlite3.Error:
            return 0
        names = [n for n in raw_names if n]
        return self.reserve_usernames(names, reason="user_state") if names else 0

    def get_user(self, username: str) -> Optional[UserRecord]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM users WHERE username = ?", (username,)).fetchone()
        return _user_from(row) if row else None

    def list_users(self) -> List[UserRecord]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM users ORDER BY username").fetchall()
        return [_user_from(r) for r in rows]

    def list_users_for_mirror(self) -> List[Dict[str, Any]]:
        """Sorted projection for the accounts Delta mirror (excludes session_epoch and last_login_at)."""
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT username, email, role, password_hash, disabled, created_via, created_at, updated_at "
                "FROM users ORDER BY username"
            ).fetchall()
        return [
            {
                "username": row["username"],
                "email": row["email"],
                "role": row["role"],
                "password_hash": row["password_hash"],
                "disabled": bool(row["disabled"]),
                "created_via": row["created_via"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            }
            for row in rows
        ]

    def update_user(self, username: str, **fields) -> None:
        if not fields:
            return
        sql, values = _assignments(fields, _USER_FIELDS)
        with self._conn() as conn:
            conn.execute(f"UPDATE users SET {sql} WHERE username = ?", values + [username])

    def rehash_password_cas(self, username: str, old_hash: str, expected_epoch: int,
                            new_hash: str, updated_at: str) -> bool:
        """Upgrade a verified password hash without changing session_epoch."""
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE users SET password_hash = ?, updated_at = ? "
                "WHERE username = ? AND password_hash = ? AND session_epoch = ? AND disabled = 0",
                (new_hash, updated_at, username, old_hash, expected_epoch),
            )
            return cur.rowcount == 1

    def change_own_password_cas(self, username: str, expected_epoch: int, old_hash: str,
                                new_hash: str, new_epoch: int, updated_at: str) -> int:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE users SET password_hash = ?, session_epoch = ?, updated_at = ? "
                "WHERE username = ? AND session_epoch = ? AND password_hash = ? AND disabled = 0",
                (new_hash, new_epoch, updated_at, username, expected_epoch, old_hash),
            )
            if cur.rowcount != 1:
                raise StaleAccountError()
            return new_epoch

    def reset_user_password(self, username: str, new_hash: str, new_epoch: int, updated_at: str) -> None:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE users SET password_hash = ?, session_epoch = ?, updated_at = ? WHERE username = ?",
                (new_hash, new_epoch, updated_at, username),
            )
            if cur.rowcount != 1:
                raise NoSuchUserError()

    def set_user_role(self, username: str, role: str, updated_at: str) -> bool:
        """Change a user's role; cancels pending access requests only when the role actually changes."""
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT role FROM users WHERE username = ?", (username,)).fetchone()
            if row is None:
                raise NoSuchUserError()
            if row["role"] == role:
                return False
            cur = conn.execute(
                "UPDATE users SET role = ?, updated_at = ? WHERE username = ? AND role = ?",
                (role, updated_at, username, row["role"]),
            )
            if cur.rowcount != 1:
                raise NoSuchUserError()
            conn.execute(
                "UPDATE access_requests SET status = 'cancelled' WHERE username = ? AND status = 'pending'",
                (username,),
            )
            return True

    def set_user_disabled(self, username: str, disabled: bool, new_epoch: int, updated_at: str) -> bool:
        """Enable or disable a user; disabling revokes sessions and cancels any pending request."""
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT disabled FROM users WHERE username = ?", (username,)).fetchone()
            if row is None:
                raise NoSuchUserError()
            changed = bool(row["disabled"]) != bool(disabled)
            if disabled:
                conn.execute(
                    "UPDATE users SET disabled = 1, session_epoch = ?, updated_at = ? WHERE username = ?",
                    (new_epoch, updated_at, username),
                )
                conn.execute(
                    "UPDATE access_requests SET status = 'cancelled' WHERE username = ? AND status = 'pending'",
                    (username,),
                )
            else:
                conn.execute(
                    "UPDATE users SET disabled = 0, updated_at = ? WHERE username = ?",
                    (updated_at, username),
                )
            return changed

    def update_own_email(self, username: str, expected_epoch: int, email: Optional[str],
                         updated_at: str) -> bool:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT email FROM users WHERE username = ? AND session_epoch = ? AND disabled = 0",
                (username, expected_epoch),
            ).fetchone()
            if row is None:
                raise StaleAccountError()
            if row["email"] == email:
                return False
            pending = conn.execute(
                "SELECT 1 FROM access_requests WHERE username = ? AND status = 'pending'",
                (username,),
            ).fetchone()
            if pending is not None:
                raise PendingEmailChangeError()
            cur = conn.execute(
                "UPDATE users SET email = ?, updated_at = ? "
                "WHERE username = ? AND session_epoch = ? AND disabled = 0",
                (email, updated_at, username, expected_epoch),
            )
            if cur.rowcount != 1:
                raise StaleAccountError()
            return True

    def delete_user(self, username: str, *, admin_username: Optional[str] = None) -> None:
        """Delete user (cascading access_requests) with their portfolios, detach tracking requests, and reserve the name.

        If detaching tracking requests in Delta fails, raises TrackingDetachError and rolls back so nothing is deleted.
        """
        now = utc_now_iso()
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            user_row = conn.execute(
                "SELECT account_id FROM users WHERE username = ?", (username,)
            ).fetchone()
            if user_row is None:
                return
            account_id = user_row["account_id"]
            if admin_username is None or username != admin_username:
                self._detach_tracking_requests_locked(username)
            conn.execute("DELETE FROM users WHERE username = ?", (username,))
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'portfolios_sealed'"
            ).fetchone():
                conn.execute("DELETE FROM portfolios_sealed WHERE owner = ?", (f"user:{account_id}",))
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'portfolios'"
            ).fetchone():
                conn.execute("DELETE FROM portfolios WHERE owner = ?", (f"user:{username}",))
            conn.execute(
                "INSERT OR IGNORE INTO reserved_usernames (username, reason, reserved_at) "
                "VALUES (?, 'deleted', ?)",
                (username, now),
            )

    # ---------------------------------------------------------------- access requests
    def get_latest_access_request(self, username: str) -> Optional[AccessRequestRow]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM access_requests WHERE username = ? ORDER BY id DESC LIMIT 1",
                (username,),
            ).fetchone()
        return _access_request_from(row) if row else None

    def list_pending_access_requests(self) -> List[AccessRequestRow]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT r.*, u.email AS email, u.role AS current_role, u.disabled AS disabled "
                "FROM access_requests r JOIN users u ON u.username = r.username "
                "WHERE r.status = 'pending' ORDER BY r.id ASC"
            ).fetchall()
        return [_access_request_from(r) for r in rows]

    def count_pending_access_requests(self) -> int:
        with self._conn() as conn:
            row = conn.execute("SELECT COUNT(*) FROM access_requests WHERE status = 'pending'").fetchone()
        return int(row[0])

    def create_access_request(self, username: str, expected_epoch: int, requested_role: str,
                              reason: str, created_at: str) -> AccessRequestRow:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            user = conn.execute(
                "SELECT role, email FROM users WHERE username = ? AND session_epoch = ? AND disabled = 0",
                (username, expected_epoch),
            ).fetchone()
            if user is None:
                raise StaleAccountError()
            from_role = user["role"]
            if requested_role not in ("reader", "reader_plus", "writer", "contributor"):
                raise InvalidRoleRequestError()
            if _ROLE_RANK[requested_role] <= _ROLE_RANK[from_role]:
                raise InvalidRoleRequestError()
            if not user["email"]:
                raise EmailRequiredError()
            try:
                cur = conn.execute(
                    "INSERT INTO access_requests (username, from_role, requested_role, reason, status, created_at) "
                    "VALUES (?, ?, ?, ?, 'pending', ?)",
                    (username, from_role, requested_role, reason, created_at),
                )
            except sqlite3.IntegrityError:
                raise PendingRequestExistsError() from None
            row = conn.execute("SELECT * FROM access_requests WHERE id = ?", (int(cur.lastrowid),)).fetchone()
            return _access_request_from(row)

    def withdraw_access_request(self, username: str, expected_epoch: int, request_id: int) -> None:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            user = conn.execute(
                "SELECT 1 FROM users WHERE username = ? AND session_epoch = ? AND disabled = 0",
                (username, expected_epoch),
            ).fetchone()
            if user is None:
                raise StaleAccountError()
            cur = conn.execute(
                "UPDATE access_requests SET status = 'withdrawn' "
                "WHERE id = ? AND username = ? AND status = 'pending'",
                (request_id, username),
            )
            if cur.rowcount != 1:
                raise StaleRequestError()

    def approve_access_request(self, request_id: int, env_admin_name: str,
                               updated_at: str) -> Tuple[str, str, str]:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            req = conn.execute(
                "SELECT * FROM access_requests WHERE id = ? AND status = 'pending'",
                (request_id,),
            ).fetchone()
            if req is None:
                raise StaleRequestError()
            username = req["username"]
            if username == env_admin_name:
                raise StaleRequestError()
            user = conn.execute(
                "SELECT role, email, disabled FROM users WHERE username = ?",
                (username,),
            ).fetchone()
            if user is None or user["disabled"] or user["role"] != req["from_role"] or not user["email"]:
                raise StaleRequestError()
            if req["requested_role"] not in ("reader", "reader_plus", "writer", "contributor"):
                raise StaleRequestError()
            if _ROLE_RANK[req["requested_role"]] <= _ROLE_RANK[user["role"]]:
                raise StaleRequestError()
            cur_user = conn.execute(
                "UPDATE users SET role = ?, updated_at = ? "
                "WHERE username = ? AND role = ? AND disabled = 0 AND email IS NOT NULL AND email != ''",
                (req["requested_role"], updated_at, username, req["from_role"]),
            )
            if cur_user.rowcount != 1:
                raise StaleRequestError()
            cur_req = conn.execute(
                "UPDATE access_requests SET status = 'approved' WHERE id = ? AND status = 'pending'",
                (request_id,),
            )
            if cur_req.rowcount != 1:
                raise StaleRequestError()
            return username, req["from_role"], req["requested_role"]

    def reject_access_request(self, request_id: int) -> None:
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE access_requests SET status = 'rejected' WHERE id = ? AND status = 'pending'",
                (request_id,),
            )
            if cur.rowcount != 1:
                raise StaleRequestError()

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
