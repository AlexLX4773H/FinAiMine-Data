"""Each person's uploaded portfolios, sealed in the job database (never in the warehouse, the SQL editor or the wiki).

A portfolio belongs to one account and every call names that account: there is no way to ask for somebody else's.
Names, holdings and counts are stored inside an AES-256-GCM blob bound to the owner and portfolio id.
Holdings are replaced as a whole. The uploaded file itself is never sent to this service.
"""

import sqlite3
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from jobrunner.db import (
    PORTFOLIO_META_CLEANUP,
    PORTFOLIO_META_KEY_CHECK,
    Db,
    StaleAccountError,
    utc_now_iso,
)
from jobrunner.portfolio_seal import PortfolioSealer, PortfolioUnreadable
from jobrunner.users import CurrentUser

MAX_PORTFOLIOS = 10
MAX_HOLDINGS = 500


class PortfolioNotFound(Exception):
    pass


class PortfolioNameTaken(Exception):
    pass


class PortfolioLimit(Exception):
    pass


class PortfolioChanged(Exception):
    """The portfolio was edited elsewhere since the caller read it."""


class PortfolioCleanupPending(Exception):
    """A legacy portfolio migration has not finished scrubbing disk and WAL yet."""


@dataclass(frozen=True)
class Holding:
    key: str
    kind: str
    name: str
    ticker: Optional[str]
    scheme_code: Optional[str]
    quantity: float
    cost: Optional[float]  # total paid; None when the file didn't say


@dataclass(frozen=True)
class PortfolioRow:
    id: str
    name: str
    version: int
    holdings: int
    updated_at: str


def owner_of(user: CurrentUser) -> str:
    """Use permanent account_id so a recreated account with the same name never matches an old owner."""
    if not user.account_id:
        raise ValueError("Missing account_id.")
    return f"{'admin' if user.from_env else 'user'}:{user.account_id}"


def _holding_dict(holding: Holding) -> Dict[str, Any]:
    return {
        "key": holding.key,
        "kind": holding.kind,
        "name": holding.name,
        "ticker": holding.ticker,
        "scheme_code": holding.scheme_code,
        "quantity": float(holding.quantity),
        "cost": None if holding.cost is None else float(holding.cost),
    }


def _holding_from(raw: Dict[str, Any]) -> Holding:
    return Holding(
        raw["key"], raw["kind"], raw["name"], raw["ticker"], raw["scheme_code"], raw["quantity"], raw["cost"]
    )


class PortfolioStore:
    def __init__(self, db: Db, sealer: PortfolioSealer) -> None:
        self._db = db
        self._sealer = sealer

    @property
    def key_env(self) -> str:
        return self._sealer.key_env

    def list(self, user: CurrentUser) -> List[PortfolioRow]:
        owner = owner_of(user)
        with self._db._conn() as conn:
            self._check_ready(conn)
            rows = conn.execute(
                "SELECT id, owner, name_mac, version, created_at, updated_at, sealed "
                "FROM portfolios_sealed WHERE owner = ? ORDER BY created_at, id",
                (owner,),
            ).fetchall()
        out: List[PortfolioRow] = []
        for row in rows:
            name, holdings = self._open(owner, row)
            out.append(PortfolioRow(row["id"], name, row["version"], len(holdings), row["updated_at"]))
        return out

    def holdings(self, user: CurrentUser, portfolio_id: Optional[str] = None) -> List[Holding]:
        """One portfolio's holdings, or every portfolio's added up. Raises PortfolioNotFound for an unknown id."""
        owner = owner_of(user)
        with self._db._conn() as conn:
            self._check_ready(conn)
            if portfolio_id is not None:
                row = self._get(conn, owner, portfolio_id)
                _, items = self._open(owner, row)
                return sorted(items, key=lambda h: (h.name, h.key))
            rows = conn.execute(
                "SELECT id, owner, name_mac, version, created_at, updated_at, sealed "
                "FROM portfolios_sealed WHERE owner = ? ORDER BY created_at, id",
                (owner,),
            ).fetchall()
        merged: Dict[str, Holding] = {}
        for row in rows:
            _, items = self._open(owner, row)
            for item in items:
                old = merged.get(item.key)
                quantity, cost = item.quantity, item.cost
                if old is not None:
                    quantity += old.quantity
                    cost = None if cost is None or old.cost is None else cost + old.cost
                merged[item.key] = Holding(item.key, item.kind, item.name, item.ticker, item.scheme_code, quantity, cost)
        return sorted(merged.values(), key=lambda h: (h.name, h.key))

    def create(self, user: CurrentUser, name: str, holdings: Sequence[Holding]) -> PortfolioRow:
        owner = owner_of(user)
        now, portfolio_id = utc_now_iso(), str(uuid.uuid4())
        encoded = [_holding_dict(h) for h in holdings]
        name_mac, sealed = self._sealer.seal(owner, portfolio_id, name, encoded)
        with self._db._conn() as conn:
            self._begin(conn, user)
            count = conn.execute("SELECT COUNT(*) FROM portfolios_sealed WHERE owner = ?", (owner,)).fetchone()[0]
            if count >= MAX_PORTFOLIOS:
                raise PortfolioLimit()
            try:
                conn.execute(
                    "INSERT INTO portfolios_sealed (id, owner, name_mac, version, created_at, updated_at, sealed) "
                    "VALUES (?, ?, ?, 1, ?, ?, ?)",
                    (portfolio_id, owner, name_mac, now, now, sealed),
                )
            except sqlite3.IntegrityError:
                raise PortfolioNameTaken() from None
        return PortfolioRow(portfolio_id, name, 1, len(encoded), now)

    def replace(self, user: CurrentUser, portfolio_id: str, version: int, holdings: Sequence[Holding]) -> PortfolioRow:
        owner = owner_of(user)
        now = utc_now_iso()
        encoded = [_holding_dict(h) for h in holdings]
        with self._db._conn() as conn:
            self._begin(conn, user)
            row = self._get(conn, owner, portfolio_id, version)
            name, _ = self._open(owner, row)
            _, sealed = self._sealer.seal(owner, portfolio_id, name, encoded)
            cur = conn.execute(
                "UPDATE portfolios_sealed SET version = version + 1, updated_at = ?, sealed = ? "
                "WHERE id = ? AND owner = ? AND version = ?",
                (now, sealed, portfolio_id, owner, version),
            )
            if cur.rowcount != 1:
                raise PortfolioChanged()
        return PortfolioRow(portfolio_id, name, version + 1, len(encoded), now)

    def rename(self, user: CurrentUser, portfolio_id: str, version: int, name: str) -> int:
        """The new version."""
        owner = owner_of(user)
        now = utc_now_iso()
        with self._db._conn() as conn:
            self._begin(conn, user)
            row = self._get(conn, owner, portfolio_id, version)
            _, items = self._open(owner, row)
            name_mac, sealed = self._sealer.seal(owner, portfolio_id, name, [_holding_dict(h) for h in items])
            try:
                cur = conn.execute(
                    "UPDATE portfolios_sealed SET name_mac = ?, version = version + 1, updated_at = ?, sealed = ? "
                    "WHERE id = ? AND owner = ? AND version = ?",
                    (name_mac, now, sealed, portfolio_id, owner, version),
                )
            except sqlite3.IntegrityError:
                raise PortfolioNameTaken() from None
            if cur.rowcount != 1:
                raise PortfolioChanged()
        return version + 1

    def delete(self, user: CurrentUser, portfolio_id: str, version: int) -> None:
        owner = owner_of(user)
        with self._db._conn() as conn:
            self._begin(conn, user)
            row = self._get(conn, owner, portfolio_id, version)
            self._open(owner, row)
            cur = conn.execute(
                "DELETE FROM portfolios_sealed WHERE id = ? AND owner = ? AND version = ?",
                (portfolio_id, owner, version),
            )
            if cur.rowcount != 1:
                raise PortfolioChanged()

    def _open(self, owner: str, row: sqlite3.Row) -> Tuple[str, List[Holding]]:
        name, raw_holdings = self._sealer.open(
            owner, row["id"], row["sealed"], expected_name_mac=row["name_mac"]
        )
        return name, [_holding_from(item) for item in raw_holdings]

    def _check_ready(self, conn: sqlite3.Connection) -> None:
        if conn.execute("SELECT 1 FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_CLEANUP,)).fetchone():
            raise PortfolioCleanupPending()
        meta = conn.execute("SELECT value FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_KEY_CHECK,)).fetchone()
        if meta is not None:
            if not self._sealer.verify_check(meta["value"]):
                raise PortfolioUnreadable("Portfolio key check failed.")
            return
        count = conn.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0]
        if count > 0:
            sample = conn.execute("SELECT id, owner, name_mac, sealed FROM portfolios_sealed LIMIT 1").fetchone()
            self._sealer.open(sample["owner"], sample["id"], sample["sealed"], expected_name_mac=sample["name_mac"])

    def _begin(self, conn: sqlite3.Connection, user: CurrentUser) -> None:
        """Take the write lock, verify storage/key readiness, and refuse stale or disabled accounts."""
        conn.execute("BEGIN IMMEDIATE")
        self._check_ready(conn)
        if not user.from_env:
            self._db._require_active_account(conn, user.name, user.account_id)

    @staticmethod
    def _get(conn: sqlite3.Connection, owner: str, portfolio_id: str,
             version: Optional[int] = None) -> sqlite3.Row:
        row = conn.execute(
            "SELECT id, owner, name_mac, version, created_at, updated_at, sealed "
            "FROM portfolios_sealed WHERE id = ? AND owner = ?",
            (portfolio_id, owner),
        ).fetchone()
        if row is None:
            raise PortfolioNotFound()
        if version is not None and row["version"] != version:
            raise PortfolioChanged()
        return row
