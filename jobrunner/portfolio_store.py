"""Each person's uploaded portfolios, in the job database (never in the warehouse, the SQL editor or the wiki).

A portfolio belongs to one account and every call names that account: there is no way to ask for somebody else's.
Holdings are replaced as a whole. The uploaded file itself is never sent to this service.
"""

import sqlite3
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence

from jobrunner.db import Db, StaleAccountError, utc_now_iso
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
    """The .env admin isn't a stored account, so an account that later takes the same name must not match it."""
    return f"{'admin' if user.from_env else 'user'}:{user.name}"


class PortfolioStore:
    def __init__(self, db: Db) -> None:
        self._db = db

    def list(self, user: CurrentUser) -> List[PortfolioRow]:
        with self._db._conn() as conn:
            rows = conn.execute(
                "SELECT p.id, p.name, p.version, p.updated_at, COUNT(h.instrument_key) AS holdings FROM portfolios p "
                "LEFT JOIN portfolio_holdings h ON h.portfolio_id = p.id WHERE p.owner = ? "
                "GROUP BY p.id ORDER BY p.created_at, p.id", (owner_of(user),)).fetchall()
        return [PortfolioRow(r["id"], r["name"], r["version"], r["holdings"], r["updated_at"]) for r in rows]

    def holdings(self, user: CurrentUser, portfolio_id: Optional[str] = None) -> List[Holding]:
        """One portfolio's holdings, or every portfolio's added up. Raises PortfolioNotFound for an unknown id."""
        with self._db._conn() as conn:
            if portfolio_id is not None:
                self._get(conn, user, portfolio_id)
            rows = conn.execute(
                "SELECT h.* FROM portfolio_holdings h JOIN portfolios p ON p.id = h.portfolio_id "
                "WHERE p.owner = ? AND (? IS NULL OR p.id = ?) ORDER BY h.name, h.instrument_key",
                (owner_of(user), portfolio_id, portfolio_id)).fetchall()
        merged: Dict[str, Holding] = {}
        for r in rows:
            old = merged.get(r["instrument_key"])
            quantity, cost = r["quantity"], r["cost"]
            if old is not None:
                quantity += old.quantity
                cost = None if cost is None or old.cost is None else cost + old.cost
            merged[r["instrument_key"]] = Holding(r["instrument_key"], r["kind"], r["name"], r["ticker"],
                                                  r["scheme_code"], quantity, cost)
        return list(merged.values())

    def create(self, user: CurrentUser, name: str, holdings: Sequence[Holding]) -> PortfolioRow:
        now, portfolio_id = utc_now_iso(), str(uuid.uuid4())
        with self._db._conn() as conn:
            self._begin(conn, user)
            count = conn.execute("SELECT COUNT(*) FROM portfolios WHERE owner = ?", (owner_of(user),)).fetchone()[0]
            if count >= MAX_PORTFOLIOS:
                raise PortfolioLimit()
            try:
                conn.execute("INSERT INTO portfolios (id, owner, name, name_key, version, created_at, updated_at) "
                             "VALUES (?, ?, ?, ?, 1, ?, ?)",
                             (portfolio_id, owner_of(user), name, name.casefold(), now, now))
            except sqlite3.IntegrityError:
                raise PortfolioNameTaken() from None
            self._insert_holdings(conn, portfolio_id, holdings)
        return PortfolioRow(portfolio_id, name, 1, len(holdings), now)

    def replace(self, user: CurrentUser, portfolio_id: str, version: int, holdings: Sequence[Holding]) -> PortfolioRow:
        now = utc_now_iso()
        with self._db._conn() as conn:
            self._begin(conn, user)
            row = self._get(conn, user, portfolio_id, version)
            conn.execute("UPDATE portfolios SET version = version + 1, updated_at = ? WHERE id = ?", (now, portfolio_id))
            conn.execute("DELETE FROM portfolio_holdings WHERE portfolio_id = ?", (portfolio_id,))
            self._insert_holdings(conn, portfolio_id, holdings)
        return PortfolioRow(portfolio_id, row["name"], version + 1, len(holdings), now)

    def rename(self, user: CurrentUser, portfolio_id: str, version: int, name: str) -> int:
        """The new version."""
        with self._db._conn() as conn:
            self._begin(conn, user)
            self._get(conn, user, portfolio_id, version)
            try:
                conn.execute("UPDATE portfolios SET name = ?, name_key = ?, version = version + 1, updated_at = ? "
                             "WHERE id = ?", (name, name.casefold(), utc_now_iso(), portfolio_id))
            except sqlite3.IntegrityError:
                raise PortfolioNameTaken() from None
        return version + 1

    def delete(self, user: CurrentUser, portfolio_id: str, version: int) -> None:
        with self._db._conn() as conn:
            self._begin(conn, user)
            self._get(conn, user, portfolio_id, version)
            conn.execute("DELETE FROM portfolios WHERE id = ?", (portfolio_id,))

    @staticmethod
    def _begin(conn: sqlite3.Connection, user: CurrentUser) -> None:
        """Take the write lock, and refuse if the account was deleted after this request signed in."""
        conn.execute("BEGIN IMMEDIATE")
        if not user.from_env and not conn.execute("SELECT 1 FROM users WHERE username = ?", (user.name,)).fetchone():
            raise StaleAccountError()

    @staticmethod
    def _get(conn: sqlite3.Connection, user: CurrentUser, portfolio_id: str,
             version: Optional[int] = None) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM portfolios WHERE id = ? AND owner = ?",
                           (portfolio_id, owner_of(user))).fetchone()
        if row is None:
            raise PortfolioNotFound()
        if version is not None and row["version"] != version:
            raise PortfolioChanged()
        return row

    @staticmethod
    def _insert_holdings(conn: sqlite3.Connection, portfolio_id: str, holdings: Sequence[Holding]) -> None:
        conn.executemany(
            "INSERT INTO portfolio_holdings (portfolio_id, instrument_key, kind, name, ticker, scheme_code, quantity, "
            "cost) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [(portfolio_id, h.key, h.kind, h.name, h.ticker, h.scheme_code, h.quantity, h.cost) for h in holdings])
