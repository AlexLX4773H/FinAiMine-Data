"""Small operational Delta table, written only by the Data service.

Each changed snapshot is one atomic Delta commit. The job database's write
transaction serializes read/modify/write across Data processes sharing state.
"""

import hmac
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from config import settings as cfg

_SCHEMA = pa.schema([
    ("request_id", pa.string()), ("symbol", pa.string()), ("name", pa.string()),
    ("exchange", pa.string()), ("type", pa.string()), ("requested_at", pa.string()),
    ("configured", pa.bool_()), ("configured_at", pa.string()), ("last_checked_at", pa.string()),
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


@dataclass(frozen=True)
class RequestedSymbol:
    symbol: str
    name: str
    exchange: str
    type: str
    request_count: int
    requested_at: str  # latest request for this symbol


class TrackingStore:
    def _id(self, username, symbol):
        # Scope to a symbol so warehouse readers cannot group a user's requests.
        return hmac.digest(self._identity_key, (username + "\0" + symbol).encode(), "sha256").hex()

    def _read_requests(self):
        table = DeltaTable(str(self.tracking_path))
        rows = table.to_pyarrow_dataset().to_table(use_threads=False).to_pylist()
        result = {row["request_id"]: row for row in rows}
        if len(result) != len(rows):
            raise RuntimeError("Duplicate tracking request IDs")
        return result

    def _write_requests(self, rows, mode="overwrite"):
        data = pa.Table.from_pylist(list(rows.values()), schema=_SCHEMA)
        write_deltalake(str(self.tracking_path), data, mode=mode)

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
                imported[key] = dict(row, request_id=key, configured=bool(row["configured"]))
            if not (self.tracking_path / "_delta_log").exists():
                self._write_requests(imported, mode="error")
            # A crash after the Delta commit leaves SQLite intact. Only retire it
            # when every request can be read back exactly, including timestamps.
            if self._read_requests() != imported:
                raise RuntimeError("Tracking migration mismatch. SQLite requests retained. Check warehouse and state mounts.")
            conn.execute("DROP TABLE tracking_requests")

    @contextmanager
    def _edit_requests(self):
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            before = self._read_requests()
            rows = {key: row.copy() for key, row in before.items()}
            yield rows
            if rows != before:
                self._write_requests(rows)

    @staticmethod
    def _personal(username, row):
        return TrackingRequestRow(username=username, **{k: v for k, v in row.items() if k != "request_id"})

    def upsert_tracking_request(self, username, symbol, name, exchange, instrument_type,
                                requested_at, configured, configured_at, last_checked_at):
        if instrument_type not in {"EQUITY", "ETF", "MUTUALFUND"}:
            raise ValueError("Invalid instrument type")
        key = self._id(username, symbol)
        with self._edit_requests() as rows:
            created = key not in rows
            row = rows.setdefault(key, dict(request_id=key, symbol=symbol, requested_at=requested_at,
                                            configured=configured, configured_at=configured_at,
                                            last_checked_at=last_checked_at))
            row.update(name=name, exchange=exchange, type=instrument_type)
            if last_checked_at is not None:
                self._apply(rows, {symbol: (configured, configured_at, last_checked_at)})
        return self._personal(username, row), created

    def get_tracking_request(self, username, symbol):
        row = self._read_requests().get(self._id(username, symbol))
        return self._personal(username, row) if row else None

    def list_tracking_requests(self, username):
        rows = [self._personal(username, row) for key, row in self._read_requests().items()
                if key == self._id(username, row["symbol"])]
        rows.sort(key=lambda r: r.symbol)
        return sorted(rows, key=lambda r: r.requested_at, reverse=True)

    def list_requested_symbols(self, symbol=None):
        counts = Counter()
        latest = {}
        for row in self._read_requests().values():
            ticker = row["symbol"]
            if symbol is not None and ticker != symbol:
                continue
            counts[ticker] += 1
            if ticker not in latest or row["requested_at"] >= latest[ticker]["requested_at"]:
                latest[ticker] = row
        rows = [RequestedSymbol(t, r["name"], r["exchange"], r["type"], counts[t], r["requested_at"])
                for t, r in sorted(latest.items())]
        return sorted(rows, key=lambda r: r.requested_at, reverse=True)

    def get_symbol_tracking_states(self, symbols):
        wanted = set(symbols)
        states = {}
        for row in self._read_requests().values():
            symbol, checked = row["symbol"], row["last_checked_at"]
            if symbol in wanted and checked and (symbol not in states or checked >= states[symbol][2]):
                states[symbol] = (row["configured"], row["configured_at"], checked)
        return states

    @staticmethod
    def _apply(rows, updates):
        for row in rows.values():
            if row["symbol"] in updates:
                configured, when, checked = updates[row["symbol"]]
                row.update(configured=configured, configured_at=when, last_checked_at=checked)

    def update_tracking_membership(self, updates):
        if updates:
            with self._edit_requests() as rows:
                self._apply(rows, {s: (flag, when, checked) for s, flag, when, checked in updates})
