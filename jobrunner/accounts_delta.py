"""Serialized background Delta mirror of SQLite user accounts at state_dir/accounts_delta.

SQLite (jobrunner.db) is the authority. The mirror holds the 8 account columns only
(never session_epoch, last_login_at, or access requests) and never enables Change Data Feed.
It lives outside the warehouse, TABLE_PATHS, Spark catalog, wiki, and AI mounts.
"""

import logging
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from jobrunner.db import Db

logger = logging.getLogger(__name__)

MIRROR_COLUMNS = (
    "username",
    "email",
    "role",
    "password_hash",
    "disabled",
    "created_via",
    "created_at",
    "updated_at",
)

ACCOUNTS_DELTA_SCHEMA = pa.schema([
    pa.field("username", pa.string(), nullable=False),
    pa.field("email", pa.string(), nullable=True),
    pa.field("role", pa.string(), nullable=False),
    pa.field("password_hash", pa.string(), nullable=False),
    pa.field("disabled", pa.bool_(), nullable=False),
    pa.field("created_via", pa.string(), nullable=False),
    pa.field("created_at", pa.string(), nullable=False),
    pa.field("updated_at", pa.string(), nullable=False),
])

RETRY_INTERVAL_S = 60.0
VACUUM_INTERVAL_S = 24 * 3600.0
VACUUM_RETENTION_HOURS = 168  # 7 days minimum; never disable retention enforcement


class MirrorStateError(RuntimeError):
    """Raised when the mirror directory exists in an invalid or unreadable state."""


def is_delta_table(path: Path) -> bool:
    return (path / "_delta_log").is_dir()


def _mirror_exists_but_invalid(path: Path) -> bool:
    if not path.exists():
        return False
    if not path.is_dir():
        return True
    if is_delta_table(path):
        return False
    return any(path.iterdir())


def check_mirror_before_db_init(db_path: Path, mirror_path: Path) -> None:
    """Stop before creating a fresh SQLite DB if an accounts Delta mirror already exists."""
    if _mirror_exists_but_invalid(mirror_path):
        raise MirrorStateError(
            "accounts_delta exists but is not a readable Delta table; inspect or archive it before restarting."
        )
    if not db_path.exists() and is_delta_table(mirror_path):
        raise MirrorStateError(
            "jobrunner.db is missing while accounts_delta already exists. Restore jobrunner.db from backup "
            "or deliberately archive accounts_delta before initializing a new database."
        )


def read_mirror_rows(mirror_path: Path) -> Optional[List[Dict[str, Any]]]:
    """Return sorted mirror rows, None if absent, or raise MirrorStateError if unreadable."""
    if _mirror_exists_but_invalid(mirror_path):
        raise MirrorStateError("accounts_delta exists but is not a readable Delta table")
    if not mirror_path.exists() or not is_delta_table(mirror_path):
        return None
    try:
        table = DeltaTable(str(mirror_path))
        rows = table.to_pyarrow_dataset().to_table(use_threads=False).to_pylist()
    except Exception as exc:
        raise MirrorStateError(f"Could not read accounts_delta ({type(exc).__name__})") from None
    projected = [{col: row.get(col) for col in MIRROR_COLUMNS} for row in rows]
    projected.sort(key=lambda r: str(r["username"] or ""))
    return projected


def write_mirror_rows(mirror_path: Path, rows: List[Dict[str, Any]], *, exists: bool) -> None:
    """Atomically write the full sorted snapshot (including a typed empty table)."""
    ordered = sorted(
        ({col: row.get(col) for col in MIRROR_COLUMNS} for row in rows),
        key=lambda r: str(r["username"] or ""),
    )
    table = pa.Table.from_pylist(ordered, schema=ACCOUNTS_DELTA_SCHEMA)
    if exists:
        write_deltalake(str(mirror_path), table, mode="overwrite")
    else:
        mirror_path.parent.mkdir(parents=True, exist_ok=True)
        write_deltalake(str(mirror_path), table, mode="error")


def vacuum_mirror(mirror_path: Path, retention_hours: int = VACUUM_RETENTION_HOURS) -> List[str]:
    """Run normal Delta vacuum with retention enforcement enabled (minimum 168 hours)."""
    effective_hours = max(VACUUM_RETENTION_HOURS, int(retention_hours))
    if not is_delta_table(mirror_path):
        return []
    table = DeltaTable(str(mirror_path))
    return table.vacuum(
        retention_hours=effective_hours,
        dry_run=False,
        enforce_retention_duration=True,
    )


def _read_last_vacuum(marker_path: Path) -> Optional[float]:
    try:
        return float(marker_path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return None


def _write_last_vacuum(marker_path: Path, when: float) -> None:
    marker_path.parent.mkdir(parents=True, exist_ok=True)
    marker_path.write_text(f"{when:.0f}\n", encoding="utf-8")


class AccountsMirrorWorker:
    """Single serialized background thread that reconciles SQLite -> accounts_delta."""

    def __init__(
        self,
        db: Db,
        mirror_path: Path,
        *,
        retry_interval_s: float = RETRY_INTERVAL_S,
        vacuum_interval_s: float = VACUUM_INTERVAL_S,
        retention_hours: int = VACUUM_RETENTION_HOURS,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._db = db
        self.mirror_path = Path(mirror_path)
        self._vacuum_marker = self.mirror_path.parent / ".accounts_delta_vacuum_at"
        self._retry_interval_s = retry_interval_s
        self._vacuum_interval_s = vacuum_interval_s
        self._retention_hours = max(VACUUM_RETENTION_HOURS, int(retention_hours))
        self._clock = clock
        self._dirty = threading.Event()
        self._stop = threading.Event()
        self._op_lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self._startup_done = False

    def signal(self) -> None:
        """Request an asynchronous mirror reconciliation (coalesces bursts)."""
        self._dirty.set()

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._dirty.set()
        self._thread = threading.Thread(target=self._run, name="accounts-delta-mirror", daemon=True)
        self._thread.start()

    def stop(self, timeout_s: float = 10.0) -> None:
        self._stop.set()
        self._dirty.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout_s)
            self._thread = None

    def reconcile_once(self, *, is_startup: bool = False) -> bool:
        """Compare SQLite against accounts_delta and write only when different.

        Returns True when the mirror is in sync (or unchanged), False when skipped/failed.
        Never logs row values or password hashes.
        """
        with self._op_lock:
            self._dirty.clear()
            try:
                existing = read_mirror_rows(self.mirror_path)
                desired = self._db.list_users_for_mirror()
            except MirrorStateError as exc:
                logger.error("Accounts mirror check failed: %s", exc)
                return False
            except Exception as exc:
                logger.error("Could not read accounts for Delta mirror (%s)", type(exc).__name__)
                return False

            if is_startup and existing and not desired:
                logger.error(
                    "Refusing to overwrite non-empty accounts_delta from an empty startup database. "
                    "Review jobrunner.db and accounts_delta before continuing."
                )
                return False

            if existing is not None and existing == desired:
                return True

            try:
                write_mirror_rows(self.mirror_path, desired, exists=existing is not None)
            except Exception as exc:
                logger.error("Could not update accounts_delta (%s)", type(exc).__name__)
                return False
            return True

    def maybe_vacuum(self) -> bool:
        now = self._clock()
        last = _read_last_vacuum(self._vacuum_marker)
        if last is not None and (now - last) < self._vacuum_interval_s:
            return False
        if not is_delta_table(self.mirror_path):
            return False
        with self._op_lock:
            try:
                vacuum_mirror(self.mirror_path, self._retention_hours)
            except Exception as exc:
                logger.error("Could not vacuum accounts_delta (%s)", type(exc).__name__)
                return False
            try:
                _write_last_vacuum(self._vacuum_marker, now)
            except OSError as exc:
                logger.warning("Could not record accounts_delta vacuum timestamp (%s)", type(exc).__name__)
            return True

    def _run(self) -> None:
        while not self._stop.is_set():
            if not self._startup_done:
                ok = self.reconcile_once(is_startup=True)
                if ok:
                    self._startup_done = True
                    self.maybe_vacuum()
                else:
                    self._dirty.wait(timeout=self._retry_interval_s)
                    continue
            elif self._dirty.is_set():
                ok = self.reconcile_once(is_startup=False)
                if not ok:
                    self._dirty.wait(timeout=self._retry_interval_s)
                    continue
            else:
                self.maybe_vacuum()
                self._dirty.wait(timeout=self._retry_interval_s)
        # Flush one last time on graceful shutdown if a change arrived just before stop().
        if self._startup_done and self._dirty.is_set():
            self.reconcile_once(is_startup=False)
