"""Small operational Delta tables (one per country), written only by the Data service.

Each changed snapshot is one atomic Delta commit. The job database's write
transaction serializes read/modify/write across Data processes sharing state, for both tables.
"""

import hmac
import logging
import secrets
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import Callable, Optional

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from config import settings as cfg
from config.markets import IN, US, Market

logger = logging.getLogger(__name__)

REVIEW_STATUSES = frozenset({"rejected", "on_hold"})
# An uploaded file can ask for hundreds of symbols at once, so what one person (or everyone together) can put in
# front of the people who review requests is bounded.
MAX_NEW_PER_PERSON_PER_DAY = 500
MAX_UNREVIEWED_SYMBOLS = 2000


class TooManyRequests(Exception):
    pass


class TrackingDetachError(Exception):
    """Raised when a deleted account's tracking requests cannot be detached in Delta."""

_SCHEMA = pa.schema([
    ("request_id", pa.string()), ("symbol", pa.string()), ("name", pa.string()),
    ("exchange", pa.string()), ("type", pa.string()), ("requested_at", pa.string()),
    ("configured", pa.bool_()), ("configured_at", pa.string()), ("last_checked_at", pa.string()),
    ("review_status", pa.string()), ("reviewed_at", pa.string()),
])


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
    review_status: Optional[str] = None  # rejected, on_hold, or None
    reviewed_at: Optional[str] = None


@dataclass(frozen=True)
class RequestedSymbol:
    symbol: str
    name: str
    exchange: str
    type: str
    request_count: int
    requested_at: str  # latest request for this symbol
    review_status: Optional[str] = None
    reviewed_at: Optional[str] = None


def _detached(before: dict, belongs: Callable[[str, dict], bool]) -> tuple[dict, int]:
    """The same requests, with those that ``belong`` under fresh random ids that lead to nobody, and how many those are."""
    taken = set(before)
    rows = {}
    count = 0
    for key, row in before.items():
        if belongs(key, row):
            key = secrets.token_hex(32)
            while key in taken:
                key = secrets.token_hex(32)
            taken.add(key)
            row = dict(row, request_id=key)
            count += 1
        rows[key] = row
    return rows, count


class TrackingTable:
    """One country's requests. Needs `tracking_path`, and from the job database `_conn`, `_identity_key` and
    `_require_active_account`."""

    market: Market

    def _id(self, username, symbol):
        # Scope to a symbol so warehouse readers cannot group a user's requests.
        return hmac.digest(self._identity_key, (username + "\0" + symbol).encode(), "sha256").hex()

    def _read_requests(self):
        table = DeltaTable(str(self.tracking_path))
        rows = table.to_pyarrow_dataset().to_table(use_threads=False).to_pylist()
        result = {}
        for row in rows:
            row.setdefault("review_status", None)
            row.setdefault("reviewed_at", None)
            result[row["request_id"]] = row
        if len(result) != len(rows):
            raise RuntimeError("Duplicate tracking request IDs")
        return result

    def _write_requests(self, rows, mode="overwrite"):
        data = pa.Table.from_pylist(list(rows.values()), schema=_SCHEMA)
        if mode == "overwrite":
            write_deltalake(str(self.tracking_path), data, mode=mode, schema_mode="merge")
        else:
            write_deltalake(str(self.tracking_path), data, mode=mode)

    @contextmanager
    def _edit_requests(self, *, username=None, expected_account_id=None, from_env=False):
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if expected_account_id is not None:
                self._require_active_account(conn, username, expected_account_id, from_env=from_env)
            before = self._read_requests()
            rows = {key: row.copy() for key, row in before.items()}
            yield rows
            if rows != before:
                self._write_requests(rows)

    def _read_requests_for_account(self, username, *, expected_account_id=None, from_env=False):
        if expected_account_id is None:
            return self._read_requests()
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._require_active_account(conn, username, expected_account_id, from_env=from_env)
            return self._read_requests()

    @staticmethod
    def _parse_utc(raw: Optional[str]) -> Optional[datetime]:
        if not raw:
            return None
        try:
            dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)

    @staticmethod
    def _personal(username, row):
        return TrackingRequestRow(username=username, **{k: v for k, v in row.items() if k != "request_id"})

    @staticmethod
    def _symbol_review_state(rows, symbol):
        best = None
        for row in rows.values():
            if row["symbol"] != symbol:
                continue
            status, when = row.get("review_status"), row.get("reviewed_at")
            if status is None:
                continue
            candidate = (when or "", status, when)
            if best is None or candidate > best:
                best = candidate
        return (best[1], best[2]) if best is not None else (None, None)

    def upsert_tracking_request(self, username, symbol, name, exchange, instrument_type,
                                requested_at, configured, configured_at, last_checked_at,
                                *, expected_account_id=None, from_env=False):
        if instrument_type not in {"EQUITY", "ETF", "MUTUALFUND"}:
            raise ValueError("Invalid instrument type")
        key = self._id(username, symbol)
        with self._edit_requests(username=username, expected_account_id=expected_account_id, from_env=from_env) as rows:
            created = key not in rows
            if created:
                review_status, reviewed_at = (None, None) if configured else self._symbol_review_state(rows, symbol)
                row = dict(
                    request_id=key, symbol=symbol, requested_at=requested_at,
                    configured=configured, configured_at=configured_at,
                    last_checked_at=last_checked_at,
                    review_status=review_status, reviewed_at=reviewed_at,
                )
                rows[key] = row
            else:
                row = rows[key]
            row.update(name=name, exchange=exchange, type=instrument_type)
            if last_checked_at is not None:
                self._apply(rows, {symbol: (configured, configured_at, last_checked_at)})
        return self._personal(username, row), created

    def add_tracking_requests(self, username, items, requested_at, last_checked_at, since,
                              *, expected_account_id=None, from_env=False):
        """File many requests in one commit; symbols this person already asked for stay untouched.

        `items` are dicts of symbol, name, exchange and type, none of them enabled for ingestion. `since` is when the
        daily allowance started. Returns the set of symbols that are new. Raises TooManyRequests and files nothing.
        """
        with self._edit_requests(username=username, expected_account_id=expected_account_id, from_env=from_env) as rows:
            new = {i["symbol"]: i for i in items if self._id(username, i["symbol"]) not in rows}
            if not new:
                return set()
            recent = sum(1 for key, row in rows.items()
                         if row["requested_at"] >= since and key == self._id(username, row["symbol"]))
            if recent + len(new) > MAX_NEW_PER_PERSON_PER_DAY:
                raise TooManyRequests(f"You can request up to {MAX_NEW_PER_PERSON_PER_DAY} new symbols a day.")
            waiting = {r["symbol"] for r in rows.values() if not r["configured"] and r.get("review_status") is None}
            if len(waiting | set(new)) > MAX_UNREVIEWED_SYMBOLS:
                raise TooManyRequests("Too many requests are waiting for review. Try again after they are reviewed.")
            for symbol, item in new.items():
                review_status, reviewed_at = self._symbol_review_state(rows, symbol)
                key = self._id(username, symbol)
                rows[key] = dict(item, request_id=key, requested_at=requested_at, configured=False, configured_at=None,
                                 last_checked_at=last_checked_at, review_status=review_status, reviewed_at=reviewed_at)
        return set(new)

    def get_tracking_request(self, username, symbol, *, expected_account_id=None, from_env=False):
        row = self._read_requests_for_account(
            username, expected_account_id=expected_account_id, from_env=from_env
        ).get(self._id(username, symbol))
        return self._personal(username, row) if row else None

    def list_tracking_requests(self, username, *, expected_account_id=None, from_env=False):
        rows = [
            self._personal(username, row)
            for key, row in self._read_requests_for_account(
                username, expected_account_id=expected_account_id, from_env=from_env
            ).items()
            if key == self._id(username, row["symbol"])
        ]
        rows.sort(key=lambda r: r.symbol)
        return sorted(rows, key=lambda r: r.requested_at, reverse=True)

    def list_requested_symbols(self, symbol=None):
        counts = Counter()
        latest = {}
        reviews = {}
        for row in self._read_requests().values():
            ticker = row["symbol"]
            if symbol is not None and ticker != symbol:
                continue
            counts[ticker] += 1
            if ticker not in latest or row["requested_at"] >= latest[ticker]["requested_at"]:
                latest[ticker] = row
            status, when = row.get("review_status"), row.get("reviewed_at")
            if status is not None:
                candidate = (when or "", status, when)
                if ticker not in reviews or candidate > reviews[ticker]:
                    reviews[ticker] = candidate
        rows = [
            RequestedSymbol(
                t, r["name"], r["exchange"], r["type"], counts[t], r["requested_at"],
                review_status=reviews[t][1] if t in reviews else None,
                reviewed_at=reviews[t][2] if t in reviews else None,
            )
            for t, r in sorted(latest.items())
        ]
        return sorted(rows, key=lambda r: r.requested_at, reverse=True)

    def get_symbol_tracking_refresh_states(self, symbols):
        wanted = set(symbols)
        states = {}
        has_review = set()
        for row in self._read_requests().values():
            symbol, checked = row["symbol"], row["last_checked_at"]
            if symbol not in wanted:
                continue
            if row.get("review_status") is not None or row.get("reviewed_at") is not None:
                has_review.add(symbol)
            if checked and (symbol not in states or checked >= states[symbol][2]):
                states[symbol] = (row["configured"], row["configured_at"], checked)
        return states, has_review

    def get_symbol_tracking_states(self, symbols):
        return self.get_symbol_tracking_refresh_states(symbols)[0]

    @staticmethod
    def _apply(rows, updates):
        for row in rows.values():
            if row["symbol"] in updates:
                configured, when, checked = updates[row["symbol"]]
                row.update(configured=configured, configured_at=when, last_checked_at=checked)
                if configured:
                    row.update(review_status=None, reviewed_at=None)

    def update_tracking_membership(self, updates):
        if updates:
            with self._edit_requests() as rows:
                self._apply(rows, {s: (flag, when, checked) for s, flag, when, checked in updates})

    def set_tracking_review_status(self, symbols, review_status, reviewed_at, *, last_checked_at=None):
        if review_status is not None and review_status not in REVIEW_STATUSES:
            raise ValueError("Invalid review status")
        wanted = set(symbols)
        if not wanted:
            return 0
        changed = set()
        with self._edit_requests() as rows:
            for row in rows.values():
                symbol = row["symbol"]
                if symbol not in wanted:
                    continue
                row_changed = False
                if review_status is None:
                    if row.get("review_status") is not None or row.get("reviewed_at") is not None:
                        row.update(review_status=None, reviewed_at=None)
                        row_changed = True
                elif row.get("review_status") != review_status:
                    row.update(review_status=review_status, reviewed_at=reviewed_at)
                    row_changed = True
                if row_changed:
                    changed.add(symbol)
                if last_checked_at is not None and (row_changed or row["configured"]):
                    row.update(configured=False, configured_at=None, last_checked_at=last_checked_at)
        return len(changed)


class _UsTrackingTable(TrackingTable):
    """US requests: a table of their own, with the accounts, the secret and the write lock of India's.

    Unlike India's, a missing table is no error: it comes with the first request."""

    market = US

    def __init__(self, db: "TrackingStore") -> None:
        self._db = db
        self._conn = db._conn
        self._require_active_account = db._require_active_account

    @property
    def tracking_path(self) -> Path:
        return cfg.tracking_requests_path(US)

    @property
    def _identity_key(self) -> bytes:
        return self._db._identity_key

    def _read_requests(self):
        return super()._read_requests() if (self.tracking_path / "_delta_log").is_dir() else {}


class TrackingStore(TrackingTable):
    """India's requests, and everything that concerns both countries' tables (the job database extends this)."""

    market = IN

    def tracking(self, market: Market) -> TrackingTable:
        return self if market == IN else self._us_tracking

    @cached_property
    def _us_tracking(self) -> TrackingTable:
        return _UsTrackingTable(self)

    def _init_tracking(self):
        self.tracking_path = Path(cfg.TRACKING_REQUESTS_PATH)
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._identity_key = conn.execute("SELECT secret FROM tracking_identity WHERE id=1").fetchone()[0]
            legacy = conn.execute("SELECT 1 FROM sqlite_master WHERE name='tracking_requests'").fetchone()
            if not legacy:
                if not (self.tracking_path / "_delta_log").is_dir():
                    raise RuntimeError("Tracking Delta table missing. Check the warehouse mount before restarting.")
                return
            imported = {}
            for record in conn.execute("SELECT * FROM tracking_requests ORDER BY rowid"):
                row = dict(record)
                key = self._id(row.pop("username"), row["symbol"])
                imported[key] = dict(row, request_id=key, configured=bool(row["configured"]),
                                     review_status=None, reviewed_at=None)
            if not (self.tracking_path / "_delta_log").exists():
                self._write_requests(imported, mode="error")
            # A crash after the Delta commit leaves SQLite intact. Only retire it
            # when every request can be read back exactly, including timestamps.
            if self._read_requests() != imported:
                raise RuntimeError("Tracking migration mismatch. SQLite requests retained. Check warehouse and state mounts.")
            conn.execute("DROP TABLE tracking_requests")

    def _detach_everywhere(self, belongs: Callable[[str, dict], bool]) -> int:
        """Detach matching requests in both countries, or in neither (caller holds BEGIN IMMEDIATE).

        Two Delta tables can't share a commit, so each one's rows from before are kept: when a write fails, every table
        that no longer holds them gets them back. If that fails as well, or the process dies in between, some requests
        stay detached. They still count for their symbols, but belong to nobody, so no later account inherits them.
        """
        tables = [self.tracking(US), self]
        before = [table._read_requests() for table in tables]
        changes = [_detached(rows, belongs) for rows in before]
        try:
            for table, (rows, count) in zip(tables, changes):
                if count:
                    table._write_requests(rows)
        except Exception:
            for table, rows, (_, count) in zip(tables, before, changes):
                if count:
                    self._put_back(table, rows)
            raise
        return sum(count for _, count in changes)

    @staticmethod
    def _put_back(table: TrackingTable, before: dict) -> None:
        try:
            if table._read_requests() != before:  # a write can land and still report an error
                table._write_requests(before)
        except Exception:
            logger.exception("Could not restore the %s tracking requests; some now belong to nobody.", table.market.label)

    def detach_legacy_tracking_links(self, *, admin_username: Optional[str] = None) -> int:
        """Detach tracking links belonging to deleted/reserved names or predating a current user's created_at.

        Driven by `portfolio_meta['tracking_detach_pending']`, so it runs once per v8->v9 upgrade,
        stays safe if interrupted, and is idempotent on repeat calls.
        """
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            pending = conn.execute(
                "SELECT 1 FROM portfolio_meta WHERE key = 'tracking_detach_pending'"
            ).fetchone()
            if pending is None:
                return 0
            current_users = {
                row["username"]: self._parse_utc(row["created_at"])
                for row in conn.execute("SELECT username, created_at FROM users").fetchall()
                if admin_username is None or row["username"] != admin_username
            }
            orphan_names = {
                row["username"]
                for row in conn.execute("SELECT username FROM reserved_usernames").fetchall()
                if row["username"] not in current_users
                and (admin_username is None or row["username"] != admin_username)
            }

            def outlived(key: str, row: dict) -> bool:
                if any(key == self._id(name, row["symbol"]) for name in orphan_names):
                    return True
                owner = next((name for name in current_users if key == self._id(name, row["symbol"])), None)
                if owner is None:
                    return False
                requested, created = self._parse_utc(row.get("requested_at")), current_users[owner]
                return requested is None or created is None or requested < created

            detached_count = self._detach_everywhere(outlived) if current_users or orphan_names else 0
            conn.execute("DELETE FROM portfolio_meta WHERE key = 'tracking_detach_pending'")
            return detached_count

    def _detach_tracking_requests_locked(self, username):
        """Re-key every request belonging to `username`, in both countries (caller holds BEGIN IMMEDIATE)."""
        try:
            self._detach_everywhere(lambda key, row: key == self._id(username, row["symbol"]))
        except Exception as exc:
            raise TrackingDetachError(
                "Could not delete this account because its tracking requests could not be updated. Try again later."
            ) from exc
