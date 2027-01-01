"""Read-side builders for Piotroski F-score and Magic Formula ranks.

Reads ``gold_piotroski_scores`` and ``gold_magic_formula_ranks`` through ``Warehouse`` with
projected columns and memoises the immutable result by table versions. Missing tables return
empty scores and ``reason: "no_data"`` without raising.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from types import MappingProxyType

import pandas as pd

from etl.build_stock_scores import STALE_MONTHS, excluded_sectors_for
from jobrunner.platform.calc import num, pct, round_value
from jobrunner.platform.company_financials import latest_profile_row, load_profiles_map
from jobrunner.platform.schemas import (
    MagicPoint,
    MagicScores,
    PiotroskiChecks,
    PiotroskiPoint,
    StockScoresResponse,
)
from jobrunner.platform.universe import Universe, find_stock
from jobrunner.platform.warehouse import Warehouse

PIOTROSKI_SOURCE = "gold_piotroski_scores"
MAGIC_SOURCE = "gold_magic_formula_ranks"
SCORES_SOURCE = "gold_piotroski_scores,gold_magic_formula_ranks"
SCORE_TABLES = (PIOTROSKI_SOURCE, MAGIC_SOURCE)
MAX_MAGIC_AGE_DAYS = 45

_MONTH_DAYS = (0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)


def _flag(value: object) -> bool | None:
    return None if value is None or pd.isna(value) else bool(value)


def _int(value: object) -> int | None:
    v = num(value)
    return None if v is None else int(v)


def _iso(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return text[:10] if len(text) >= 10 else None


def _add_months_iso(iso_date: str, months: int) -> str:
    year, month, day = int(iso_date[:4]), int(iso_date[5:7]), int(iso_date[8:10])
    total = month + months
    new_year = year + (total - 1) // 12
    new_month = (total - 1) % 12 + 1
    is_leap = (new_year % 4 == 0 and new_year % 100 != 0) or (new_year % 400 == 0)
    dim = 29 if (new_month == 2 and is_leap) else _MONTH_DAYS[new_month]
    return f"{new_year:04d}-{new_month:02d}-{min(day, dim):02d}"


def _days_between(older_iso: str, newer_iso: str) -> int:
    return (date.fromisoformat(newer_iso) - date.fromisoformat(older_iso)).days


@dataclass(frozen=True, eq=False)
class ScoresSnapshot:
    """Immutable, memoised score series per ticker. Never mutate."""

    versions: tuple
    piotroski: Mapping[str, tuple[PiotroskiPoint, ...]]
    magic: Mapping[str, tuple[MagicPoint, ...]]
    magic_dates: tuple[str, ...]  # ascending unique ranking dates present in the table
    magic_by_date: Mapping[str, Mapping[str, tuple[int, int]]]  # date -> ticker -> (rank, ranked)


def _build_scores_snapshot(pio_df: pd.DataFrame, magic_df: pd.DataFrame, *, versions: tuple) -> ScoresSnapshot:
    pio_map: dict[str, list[PiotroskiPoint]] = {}
    if pio_df is not None and not pio_df.empty and {"ticker", "period_end", "known_from"}.issubset(pio_df.columns):
        work = pio_df.copy()
        work["ticker"] = work["ticker"].astype(str).str.upper().str.strip()
        work["period_end"] = work["period_end"].map(_iso)
        work["known_from"] = work["known_from"].map(_iso)
        work = work.dropna(subset=["ticker", "period_end", "known_from"])
        work = work.drop_duplicates(subset=["ticker", "period_end"], keep="last").sort_values(["ticker", "period_end"])
        for row in work.to_dict("records"):
            point = PiotroskiPoint(
                period_end=row["period_end"],
                known_from=row["known_from"],
                known_from_estimated=bool(row.get("known_from_estimated")) if pd.notna(row.get("known_from_estimated")) else True,
                score=_int(row.get("score")),
                checks=PiotroskiChecks(
                    profit=_flag(row.get("profit")),
                    cash_flow=_flag(row.get("cash_flow")),
                    roa_up=_flag(row.get("roa_up")),
                    cash_over_profit=_flag(row.get("cash_over_profit")),
                    debt_down=_flag(row.get("debt_down")),
                    liquidity_up=_flag(row.get("liquidity_up")),
                    no_new_shares=_flag(row.get("no_new_shares")),
                    margin_up=_flag(row.get("margin_up")),
                    turnover_up=_flag(row.get("turnover_up")),
                ),
            )
            pio_map.setdefault(row["ticker"], []).append(point)

    magic_map: dict[str, list[MagicPoint]] = {}
    by_date: dict[str, dict[str, tuple[int, int]]] = {}
    dates: set[str] = set()
    if (
        magic_df is not None
        and not magic_df.empty
        and {"date", "ticker", "rank", "ranked", "earnings_yield", "return_on_capital"}.issubset(magic_df.columns)
    ):
        work = magic_df.copy()
        work["ticker"] = work["ticker"].astype(str).str.upper().str.strip()
        work["date"] = work["date"].map(_iso)
        work = work.dropna(subset=["ticker", "date"])
        work = work.drop_duplicates(subset=["date", "ticker"], keep="last").sort_values(["ticker", "date"])
        for row in work.to_dict("records"):
            rank = _int(row.get("rank"))
            ranked = _int(row.get("ranked"))
            ey = round_value(pct(row.get("earnings_yield")))
            roc = round_value(pct(row.get("return_on_capital")))
            if rank is None or ranked is None or ey is None or roc is None:
                continue
            d = row["date"]
            t = row["ticker"]
            dates.add(d)
            by_date.setdefault(d, {})[t] = (rank, ranked)
            magic_map.setdefault(t, []).append(MagicPoint(
                date=d,
                rank=rank,
                ranked=ranked,
                earnings_yield_pct=ey,
                return_on_capital_pct=roc,
            ))

    return ScoresSnapshot(
        versions=versions,
        piotroski=MappingProxyType({k: tuple(v) for k, v in pio_map.items()}),
        magic=MappingProxyType({k: tuple(v) for k, v in magic_map.items()}),
        magic_dates=tuple(sorted(dates)),
        magic_by_date=MappingProxyType({d: MappingProxyType(m) for d, m in by_date.items()}),
    )


def load_scores_snapshot(wh: Warehouse) -> ScoresSnapshot:
    """Load and memoise both score tables against their Delta versions."""
    return wh.derived(SCORE_TABLES, "scores_snapshot", _build_scores_snapshot, versioned=True)


def _latest_magic_day(scores: ScoresSnapshot, as_of: str | None) -> str | None:
    if not scores.magic_dates:
        return None
    if as_of is None:
        return scores.magic_dates[-1]
    eligible = [d for d in scores.magic_dates if d <= as_of]
    if not eligible:
        return None
    newest = eligible[-1]
    if _days_between(newest, as_of) > MAX_MAGIC_AGE_DAYS:
        return None
    return newest


def latest_scores_for(
    scores: ScoresSnapshot, ticker: str, as_of: str | None,
) -> tuple[int | None, int | None, int | None]:
    """Return ``(f_score, magic_rank, magic_ranked)`` for one stock row at ``as_of``."""
    f_score: int | None = None
    if as_of is not None:
        points = scores.piotroski.get(ticker, ())
        eligible = [
            p for p in points
            if p.known_from <= as_of and _add_months_iso(p.period_end, STALE_MONTHS) >= as_of
        ]
        if eligible:
            # Newest eligible financial year wins; if its score is null, do not borrow an older year.
            f_score = max(eligible, key=lambda p: (p.period_end, p.known_from)).score

    magic_rank: int | None = None
    magic_ranked: int | None = None
    magic_day = _latest_magic_day(scores, as_of)
    if magic_day is not None:
        pair = scores.magic_by_date.get(magic_day, {}).get(ticker)
        if pair is not None:
            magic_rank, magic_ranked = pair

    return f_score, magic_rank, magic_ranked


def _magic_reason(
    wh: Warehouse, scores: ScoresSnapshot, ticker: str, as_of: str | None,
) -> str | None:
    if not scores.magic_dates:
        return "no_data"
    magic_day = _latest_magic_day(scores, as_of)
    if magic_day is not None and ticker in scores.magic_by_date.get(magic_day, {}):
        return None
    profile = latest_profile_row(load_profiles_map(wh), ticker)
    sector = None if profile is None or pd.isna(profile.get("sector")) else str(profile.get("sector")).strip().lower()
    if sector and sector in excluded_sectors_for(wh.market.id):
        return "sector"
    return "no_data"


def build_stock_scores_response(
    wh: Warehouse, uni: Universe, symbol: str, as_of: str | None = None,
) -> StockScoresResponse | None:
    """The ``GET /api/stocks/{symbol}/scores`` body, or None if ``symbol`` isn't tracked."""
    stock = find_stock(uni, symbol, wh.market)
    if stock is None:
        return None
    scores = load_scores_snapshot(wh)
    piotroski = list(scores.piotroski.get(stock.ticker, ()))
    magic_points = list(scores.magic.get(stock.ticker, ()))
    reason = _magic_reason(wh, scores, stock.ticker, as_of)
    return StockScoresResponse(
        symbol=stock.symbol,
        source=SCORES_SOURCE,
        piotroski=piotroski,
        magic=MagicScores(reason=reason, points=magic_points),
    )
