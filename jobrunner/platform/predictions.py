"""Multi-horizon predictions leaderboard, latest guesses, and per-stock guess history.

Summary data is cached by version. Histories read from the matching Delta snapshots. Missing metrics stay
``None`` (never 0). No confidence or probability percentages are ever emitted.
"""

import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Mapping

import numpy as np
import pandas as pd
import pyarrow.compute as pc
from pyarrow.dataset import field

from config.markets import IN
from jobrunner.platform.calc import iso_dates, num, pct, round_price, round_value
from jobrunner.platform.logos import logos_for
from jobrunner.platform.schemas import (
    BoardModel,
    HorizonInfo,
    HorizonScores,
    LatestGuessRow,
    PredictionsBoard,
    PredictionsLatest,
    PreviousGuess,
    ScoreOut,
    StockForecast,
    StockGuessItem,
    StockPredictionsResponse,
)
from jobrunner.platform.universe import Universe, symbol_of
from jobrunner.platform.warehouse import COLUMNS, Warehouse, release_build_memory
from models.horizons import HORIZON_BY_ID, HORIZONS, add_weekdays
from models.registry import DEFAULT_MODEL_ID, ModelInfo, known_models

PREDICTION_TABLES = (
    "gold_prediction_guesses",
    "gold_prediction_outcomes",
    "gold_prediction_backtests",
)
PREDICTIONS_SOURCE = ",".join(PREDICTION_TABLES)
STOCK_HISTORY_LIMIT = 400


class UnknownPredictionParam(ValueError):
    """Raised when a caller requests an unknown model id or horizon id."""


@dataclass(frozen=True, eq=False)
class PredictionSnapshot:
    tables: Warehouse
    tickers: Mapping[str, list[str]]
    padded_ids: bool
    guesses: pd.DataFrame
    outcomes_by_guess: Mapping[str, dict]
    backtests: pd.DataFrame
    as_of: str | None
    models: tuple[ModelInfo, ...]
    live_scores: Mapping[tuple[str, str], ScoreOut]


def _opt_text(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return text if text else None


def _opt_bool(value: object) -> bool | None:
    if value is None or pd.isna(value):
        return None
    return bool(value)


def _direction(value: object, predicted_return: float | None = None) -> str:
    raw = str(value).upper() if value is not None and not pd.isna(value) else ""
    if raw in {"UP", "BULLISH"}:
        return "UP"
    if raw in {"DOWN", "BEARISH"}:
        return "DOWN"
    return "UP" if (predicted_return is not None and predicted_return >= 0.0) else "DOWN"


def _normalize(guesses: pd.DataFrame) -> pd.DataFrame:
    g = guesses.copy(deep=False)
    for name in ("as_of_date", "target_date_est"):
        if name in g and not g.empty:
            values = g[[name]].drop_duplicates()
            canonical = iso_dates(values, (name,))
            g[name] = g[name].map(dict(zip(values[name], canonical[name])))
    if not g.empty:
        for col in ("guess_id", "model_id", "ticker", "horizon"):
            g[col] = g[col].astype(str)
        g["ticker"] = g["ticker"].str.upper()
        g["as_of_date"] = g["as_of_date"].astype(str).str.slice(0, 10)
        if "issued_at" not in g:
            g["issued_at"] = None
    return g


_HEX_ID = re.compile("[0-9a-f]{32}").fullmatch


def _ids(series):
    # Pack each standard ID into 16 bytes. A separate prefix and a nonzero
    # terminator preserve arbitrary legacy IDs, including trailing NULs.
    return np.asarray([b"H" + bytes.fromhex(v) if _HEX_ID(v) else b"S" + v.encode() + b"!"
                       for v in series.astype(str)], dtype="S")


def _outcome_index(tables):
    """Temporary sorted lookup. Stable sort + rightmost match implements last row wins."""
    chunks = []
    padded_ids = False
    key = PREDICTION_TABLES[1]
    for o in tables.batches(key, ("guess_id", "counted", "right", "always_up_right", "abs_error")):
        if not padded_ids:
            raw = o.guess_id.dropna().astype(str)
            padded_ids = bool((raw.str.strip() != raw).any())
        counted = _flags(o.counted).fillna(False) & o.right.notna()
        flags = (counted.astype("uint8") + 2 * _flags(o.right).fillna(False).astype("uint8")
                 + 4 * _flags(o.always_up_right).fillna(False).astype("uint8"))
        chunks.append((_ids(o.guess_id), flags.to_numpy(), pd.to_numeric(o.abs_error, errors="coerce").to_numpy(float)))
    if not chunks:
        return None, False
    ids, flags, errors = (np.concatenate(parts) for parts in zip(*chunks))
    del chunks
    order = ids.argsort(kind="stable")
    return (ids[order], flags[order], errors[order]), padded_ids


def _facts(g, index, codes):
    """Only these numeric fields survive the batch, until live scores are reduced."""
    keys = _ids(g.guess_id)
    if index is None:
        scored = np.zeros(len(g), bool)
        flags = np.zeros(len(g), np.uint8)
        errors = np.full(len(g), np.nan)
    else:
        ids, status, error = index
        pos = ids.searchsorted(keys, side="right") - 1
        scored = ids[pos] == keys
        flags = np.where(scored, status[pos], 0)
        errors = error[pos]
    data = {}
    for name in ("ticker", "as_of_date"):
        pool = codes[name]
        values, distinct = pd.factorize(g[name], use_na_sentinel=False)
        data[name] = np.array([pool.setdefault(v, len(pool)) for v in distinct], np.int32)[values]
    data.update(_scored=scored, _counted=(flags & 1) != 0, _right=(flags & 2) != 0,
                _always_up=(flags & 4) != 0, _abs_error=errors,
                _said=np.fromiter((_direction(d, num(r)) == "UP" for d, r in zip(g.direction, g.predicted_return)),
                                  dtype=bool, count=len(g)))
    return pd.DataFrame(data, copy=False)


def _recent(frame):
    """Top two distinct dates per series. Keep the winning issue on each date."""
    series = ["model_id", "horizon", "ticker"]
    slot = series + ["as_of_date"]
    if frame.duplicated(slot).any():
        ordered = _sort_guesses_newest_first(frame)
    else:
        ordered = frame.sort_values("as_of_date", ascending=False, kind="stable")
    unique = ordered.drop_duplicates(slot)
    return unique.groupby(series, sort=False).head(2).reset_index(drop=True)


def _reduce_guesses(tables, tickers):
    index, padded_ids = _outcome_index(tables)
    groups = defaultdict(list)
    codes = {"ticker": {}, "as_of_date": {}}
    latest = pd.DataFrame()
    key = PREDICTION_TABLES[0]
    for batch in tables.batches(key, COLUMNS[key]):
        for ticker in batch.ticker.dropna().unique():
            tickers[ticker.upper()].add(ticker)
        g = _normalize(batch)
        facts = _facts(g, index, codes)
        for pair, positions in g.groupby(["model_id", "horizon"], sort=False).indices.items():
            groups[pair].append(facts.iloc[positions])
        latest = _recent(pd.concat([latest, g], ignore_index=True))
    del index
    scores = {}
    dates = list(codes["as_of_date"])
    while groups:
        pair, chunks = groups.popitem()
        rows = pd.concat(chunks, ignore_index=True)
        rows["as_of_date"] = pd.Categorical.from_codes(rows.as_of_date, dates).reorder_categories(sorted(dates), ordered=True)
        rows["_said"] = pd.Categorical.from_codes(rows._said.astype(int), ["DOWN", "UP"])
        rows["model_id"], rows["horizon"] = pair
        scores[pair] = _live_score(rows)
    return latest, scores, padded_ids


def _outcomes(tables, guesses, padded_ids):
    if guesses.empty:
        return pd.DataFrame(), {}
    key = PREDICTION_TABLES[1]
    ids = guesses.guess_id.tolist()
    filters = [("guess_id", "in", ids)]
    if padded_ids:
        # Display looked up stripped IDs, scoring matched the original strings.
        gid = field("guess_id")
        filters = gid.isin(ids) | pc.utf8_trim_whitespace(gid).isin(ids)
    outcomes = tables.rows(key, COLUMNS[key], filters)
    o = iso_dates(outcomes, ("target_date",))
    by_id = {}
    for row in o.to_dict("records"):
        gid = _opt_text(row.get("guess_id"))
        if gid is not None:
            by_id[gid] = row
    return o, by_id


def _history(snapshot, ticker, model, horizon):
    key = PREDICTION_TABLES[0]
    filters = [("ticker", "in", snapshot.tickers.get(ticker, [ticker])),
               ("model_id", "=", model), ("horizon", "=", horizon)]
    g = _normalize(snapshot.tables.rows(key, COLUMNS[key], filters))
    if g.empty:
        return g, {}
    o, by_id = _outcomes(snapshot.tables, g, snapshot.padded_ids)
    return _with_results(g, o), by_id


def _build_snapshot(tables: Warehouse) -> PredictionSnapshot:
    tickers = defaultdict(set)
    g, live_scores, padded_ids = _reduce_guesses(tables, tickers)
    # The temporary ID join and scoring arrays are no longer in use.
    release_build_memory()
    _, outcomes_by_guess = _outcomes(tables, g, padded_ids)
    backtests = tables.table(PREDICTION_TABLES[2])
    b = iso_dates(backtests, ("tested_from", "tested_to")) if not backtests.empty else pd.DataFrame()
    if not b.empty:
        b = b.copy()
        b["model_id"] = b["model_id"].astype(str)
        b["horizon"] = b["horizon"].astype(str)

    extra_ids: list[str] = []
    if not g.empty:
        extra_ids.extend(g["model_id"].dropna().unique().tolist())
    if not b.empty:
        extra_ids.extend(b["model_id"].dropna().unique().tolist())
    models = tuple(known_models(sorted(set(extra_ids))))

    as_of = None
    if not g.empty:
        valid_dates = g["as_of_date"].dropna()
        if not valid_dates.empty:
            as_of = str(valid_dates.max())[:10]

    return PredictionSnapshot(
        tables=tables,
        tickers={k: sorted(v) for k, v in tickers.items()},
        padded_ids=padded_ids,
        guesses=g,
        outcomes_by_guess=outcomes_by_guess,
        backtests=b,
        as_of=as_of,
        models=models,
        live_scores=live_scores,
    )


def load_prediction_snapshot(wh: Warehouse) -> PredictionSnapshot:
    tables = wh.pin(PREDICTION_TABLES)
    return wh.memo("predictions_snapshot", tables.versions(PREDICTION_TABLES), lambda: _build_snapshot(tables))


def _empty_score() -> ScoreOut:
    return ScoreOut.model_validate({
        "counted": 0,
        "right": 0,
        "right_pct": None,
        "always_up_pct": None,
        "up_said": 0,
        "up_right": 0,
        "down_said": 0,
        "down_right": 0,
        "mean_abs_error_pct": None,
        "pending": 0,
        "days": 0,
        "stocks": 0,
        "periods": None,
        "from": None,
        "to": None,
    })


def _flags(values: pd.Series) -> pd.Series:
    """Nullable booleans, whatever dtype the reader gave the column."""
    return values.map(_opt_bool).astype("boolean")


def _with_results(guesses: pd.DataFrame, outcomes: pd.DataFrame) -> pd.DataFrame:
    """Guesses with their outcome beside them, in the columns ``_live_score`` sums over."""
    said = [_direction(d, num(r)) for d, r in zip(guesses["direction"], guesses["predicted_return"])]
    g = guesses.assign(_said=said)
    results = pd.DataFrame({"guess_id": pd.Series(dtype=str)})
    if not outcomes.empty:
        results = pd.DataFrame({
            "guess_id": outcomes["guess_id"].astype(str),
            "_counted": _flags(outcomes["counted"]),
            "_right": _flags(outcomes["right"]),
            "_always_up": _flags(outcomes["always_up_right"]),
            "_abs_error": pd.to_numeric(outcomes["abs_error"], errors="coerce").astype(float),
        }).drop_duplicates(subset=["guess_id"], keep="last")
    g["_scored"] = g["guess_id"].isin(results["guess_id"])
    g = g.merge(results, on="guess_id", how="left")
    if outcomes.empty:
        g = g.assign(_counted=pd.NA, _right=pd.NA, _always_up=pd.NA, _abs_error=float("nan"))
    for col in ("_counted", "_right", "_always_up"):
        g[col] = g[col].astype("boolean")
    return g


def _live_score(rows: pd.DataFrame) -> ScoreOut:
    if rows.empty:
        return _empty_score()

    done = rows[rows["_counted"].fillna(False).astype(bool) & rows["_right"].notna()]
    counted = len(done)
    is_right = done["_right"].astype(bool)
    said_up = done["_said"] == "UP"
    right = int(is_right.sum())
    always_up_right = int(done["_always_up"].fillna(False).astype(bool).sum())
    mean_error = num(done["_abs_error"].mean()) if counted else None

    # Repeat runs on one day never count twice in results, so they wait as one guess too.
    slot = ["model_id", "ticker", "as_of_date", "horizon"]
    waiting = len(rows.loc[~rows["_scored"], slot].drop_duplicates())

    return ScoreOut.model_validate({
        "counted": counted,
        "right": right,
        "right_pct": round_value(right / counted * 100.0) if counted else None,
        "always_up_pct": round_value(always_up_right / counted * 100.0) if counted else None,
        "up_said": int(said_up.sum()),
        "up_right": int((said_up & is_right).sum()),
        "down_said": int((~said_up).sum()),
        "down_right": int((~said_up & is_right).sum()),
        "mean_abs_error_pct": round_value(pct(mean_error)),
        "pending": waiting,
        "days": int(done["as_of_date"].nunique()),
        "stocks": int(done["ticker"].nunique()),
        "periods": None,
        "from": done["as_of_date"].min() if counted else None,
        "to": done["as_of_date"].max() if counted else None,
    })


def _backtest_score(row: dict | None) -> ScoreOut | None:
    if row is None:
        return None
    n = int(num(row.get("n")) or 0)
    up_said = int(num(row.get("up_said")) or 0)
    up_right = int(num(row.get("up_right")) or 0)
    down_said = int(num(row.get("down_said")) or 0)
    down_right = int(num(row.get("down_right")) or 0)
    mae = num(row.get("mae"))
    periods_val = num(row.get("periods"))

    return ScoreOut.model_validate({
        "counted": n,
        "right": up_right + down_right,
        "right_pct": round_value(num(row.get("right_pct"))),
        "always_up_pct": round_value(num(row.get("always_up_pct"))),
        "up_said": up_said,
        "up_right": up_right,
        "down_said": down_said,
        "down_right": down_right,
        "mean_abs_error_pct": round_value(pct(mae)),
        "pending": 0,
        "days": None,
        "stocks": None,
        "periods": int(periods_val) if periods_val is not None else None,
        "from": _opt_text(row.get("tested_from")),
        "to": _opt_text(row.get("tested_to")),
    })


def _validate_model_horizon(
    snap: PredictionSnapshot,
    model: str | None,
    horizon: str | None,
) -> tuple[str, str]:
    chosen_model = (model or DEFAULT_MODEL_ID).strip()
    chosen_horizon = (horizon or "1D").strip().upper()
    valid_models = {m.id for m in snap.models}
    if chosen_model not in valid_models:
        raise UnknownPredictionParam(f"Unknown model: {chosen_model}")
    if chosen_horizon not in HORIZON_BY_ID:
        raise UnknownPredictionParam(f"Unknown horizon: {chosen_horizon}")
    return chosen_model, chosen_horizon


def _latest_backtest_map(
    backtests: pd.DataFrame,
    active_versions: Mapping[str, str] | None = None,
) -> dict[tuple[str, str], dict]:
    if backtests.empty:
        return {}
    df = backtests.copy()
    if active_versions and "model_version" in df.columns:
        df["_ver"] = df["model_version"].astype(str)
        df["_mid"] = df["model_id"].astype(str)
        # Never show an older version's backtest as if it belonged to an active model's current version.
        keep_mask = [
            (mid not in active_versions) or (not active_versions[mid]) or (ver == active_versions[mid])
            for mid, ver in zip(df["_mid"], df["_ver"])
        ]
        df = df.loc[keep_mask]
        if df.empty:
            return {}
    sort_cols = [c for c in ("created_at", "run_id") if c in df.columns]
    ordered = df.sort_values(sort_cols, kind="mergesort", na_position="first") if sort_cols else df
    out: dict[tuple[str, str], dict] = {}
    for row in ordered.to_dict(orient="records"):
        out[(str(row["model_id"]), str(row["horizon"]))] = row
    return out


def _target_date_for(guess_row: Mapping[str, object], outcome: dict | None, sessions: int) -> tuple[str, bool]:
    if outcome is not None:
        t_date = _opt_text(outcome.get("target_date"))
        if t_date is not None:
            return t_date[:10], True
    est = _opt_text(guess_row.get("target_date_est"))
    if est is not None:
        return est[:10], False
    return add_weekdays(str(guess_row["as_of_date"])[:10], sessions), False


def _sort_guesses_newest_first(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    tmp = df.copy()
    tmp["_issued_sort"] = tmp["issued_at"].fillna("").astype(str)
    tmp = tmp.sort_values(
        ["as_of_date", "_issued_sort", "guess_id"],
        ascending=[False, False, False],
    )
    return tmp.drop(columns=["_issued_sort"])


def get_board(wh: Warehouse) -> PredictionsBoard:
    snap = load_prediction_snapshot(wh)
    active_versions = {m.id: m.version for m in snap.models if m.active}
    bt_map = _latest_backtest_map(snap.backtests, active_versions=active_versions)

    models_out: list[BoardModel] = []
    for info in snap.models:
        scores: list[HorizonScores] = []
        for h in HORIZONS:
            scores.append(
                HorizonScores(
                    horizon=h.id,
                    live=snap.live_scores.get((info.id, h.id)) or _empty_score(),
                    backtest=_backtest_score(bt_map.get((info.id, h.id))),
                )
            )
        models_out.append(
            BoardModel(
                id=info.id,
                label=info.label,
                version=info.version,
                description=info.description if wh.market == IN else info.description_abroad or info.description,
                active=info.active,
                scores=scores,
            )
        )

    return PredictionsBoard(
        as_of=snap.as_of,
        source=PREDICTIONS_SOURCE,
        default_model=DEFAULT_MODEL_ID,
        horizons=[HorizonInfo(id=h.id, sessions=h.sessions, experimental=h.experimental) for h in HORIZONS],
        models=models_out,
    )


def get_latest(
    wh: Warehouse,
    uni: Universe,
    *,
    model: str | None = None,
    horizon: str | None = None,
) -> PredictionsLatest:
    snap = load_prediction_snapshot(wh)
    chosen_model, chosen_horizon = _validate_model_horizon(snap, model, horizon)
    h_sessions = HORIZON_BY_ID[chosen_horizon].sessions

    if snap.guesses.empty:
        return PredictionsLatest(
            as_of=None,
            source=PREDICTIONS_SOURCE,
            model=chosen_model,
            horizon=chosen_horizon,
            run_at=None,
            guesses=[],
        )

    sub = snap.guesses[(snap.guesses["model_id"] == chosen_model) & (snap.guesses["horizon"] == chosen_horizon)]
    if sub.empty:
        return PredictionsLatest(
            as_of=None,
            source=PREDICTIONS_SOURCE,
            model=chosen_model,
            horizon=chosen_horizon,
            run_at=None,
            guesses=[],
        )

    logos = logos_for(wh)
    rows_out: list[LatestGuessRow] = []
    run_ats: list[str] = []
    as_ofs: list[str] = []

    by_ticker = dict(tuple(_sort_guesses_newest_first(sub).groupby("ticker", sort=False)))
    for stock in sorted(uni.stocks, key=lambda s: s.symbol):
        ordered = by_ticker.get(stock.ticker)
        if ordered is None:
            continue
        newest = ordered.iloc[0]
        pred_ret = num(newest.get("predicted_return"))
        if pred_ret is None:
            continue

        as_of_s = str(newest["as_of_date"])[:10]
        as_ofs.append(as_of_s)
        issued_s = _opt_text(newest.get("issued_at"))
        if issued_s is not None:
            run_ats.append(issued_s)

        out = snap.outcomes_by_guess.get(str(newest["guess_id"]))
        target_date, _ = _target_date_for(newest, out, h_sessions)

        earlier = ordered[ordered["as_of_date"] < as_of_s]
        previous: PreviousGuess | None = None
        if not earlier.empty:
            prev_row = earlier.iloc[0]
            prev_ret = num(prev_row.get("predicted_return"))
            if prev_ret is not None:
                previous = PreviousGuess(
                    as_of_date=str(prev_row["as_of_date"])[:10],
                    direction=_direction(prev_row.get("direction"), prev_ret),
                    predicted_return_pct=round_value(pct(prev_ret)),
                )

        rows_out.append(
            LatestGuessRow(
                symbol=stock.symbol,
                name=stock.name,
                logo_url=logos.get(stock.ticker),
                as_of_date=as_of_s,
                target_date=target_date,
                direction=_direction(newest.get("direction"), pred_ret),
                predicted_return_pct=round_value(pct(pred_ret)),
                close=round_price(num(newest.get("origin_close"))),
                implied_close=round_price(num(newest.get("implied_close"))),
                previous=previous,
            )
        )

    return PredictionsLatest(
        as_of=max(as_ofs) if as_ofs else None,
        source=PREDICTIONS_SOURCE,
        model=chosen_model,
        horizon=chosen_horizon,
        run_at=max(run_ats) if run_ats else None,
        guesses=rows_out,
    )


def get_stock_predictions(
    wh: Warehouse,
    uni: Universe,
    symbol: str,
    *,
    model: str | None = None,
    horizon: str | None = None,
) -> StockPredictionsResponse | None:
    snap = load_prediction_snapshot(wh)
    chosen_model, chosen_horizon = _validate_model_horizon(snap, model, horizon)
    wanted = symbol_of(symbol.strip().upper())
    stock = next((s for s in uni.stocks if s.symbol == wanted), None)
    if stock is None:
        return None

    if snap.guesses.empty:
        return StockPredictionsResponse(
            symbol=stock.symbol,
            name=stock.name,
            model=chosen_model,
            horizon=chosen_horizon,
            source=PREDICTIONS_SOURCE,
            score=_empty_score(),
            guesses=[],
        )

    sub, outcomes = _history(snap, stock.ticker, chosen_model, chosen_horizon)
    if sub.empty:
        return StockPredictionsResponse(
            symbol=stock.symbol,
            name=stock.name,
            model=chosen_model,
            horizon=chosen_horizon,
            source=PREDICTIONS_SOURCE,
            score=_empty_score(),
            guesses=[],
        )

    score = _live_score(sub)
    ordered = _sort_guesses_newest_first(sub).iloc[:STOCK_HISTORY_LIMIT]
    h_sessions = HORIZON_BY_ID[chosen_horizon].sessions

    items: list[StockGuessItem] = []
    for _, row in ordered.iterrows():
        pred_ret = num(row.get("predicted_return"))
        if pred_ret is None:
            continue
        out = outcomes.get(str(row["guess_id"]))
        target_date, target_final = _target_date_for(row, out, h_sessions)
        if out is None:
            realized_pct = None
            result = "pending"
            reason = None
        else:
            realized_pct = round_value(pct(out.get("realized_return")))
            reason = _opt_text(out.get("reason"))
            counted = _opt_bool(out.get("counted"))
            if not counted:
                result = "not_counted"
            else:
                result = "right" if _opt_bool(out.get("right")) else "wrong"

        items.append(
            StockGuessItem(
                as_of_date=str(row["as_of_date"])[:10],
                issued_at=_opt_text(row.get("issued_at")),
                target_date=target_date,
                target_final=target_final,
                direction=_direction(row.get("direction"), pred_ret),
                predicted_return_pct=round_value(pct(pred_ret)),
                close=round_price(num(row.get("origin_close"))),
                implied_close=round_price(num(row.get("implied_close"))),
                realized_return_pct=realized_pct,
                result=result,
                reason=reason,
            )
        )

    return StockPredictionsResponse(
        symbol=stock.symbol,
        name=stock.name,
        model=chosen_model,
        horizon=chosen_horizon,
        source=PREDICTIONS_SOURCE,
        score=score,
        guesses=items,
    )


def forecasts_for(wh: Warehouse, ticker: str) -> list[StockForecast]:
    """Latest guess per horizon for the default model and one ticker ([] when none)."""
    snap = load_prediction_snapshot(wh)
    return wh.memo("stock_forecasts", (snap.tables.versions(PREDICTION_TABLES), ticker), lambda: _forecasts(snap, ticker))


def _forecasts(snap: PredictionSnapshot, ticker: str) -> list[StockForecast]:
    if snap.guesses.empty:
        return []
    sub = snap.guesses[
        (snap.guesses["model_id"] == DEFAULT_MODEL_ID)
        & (snap.guesses["ticker"] == ticker.upper())
    ]
    if sub.empty:
        return []

    out_list: list[StockForecast] = []
    for h in HORIZONS:
        h_rows = sub[sub["horizon"] == h.id]
        if h_rows.empty:
            continue
        newest = _sort_guesses_newest_first(h_rows).iloc[0]
        pred_ret = num(newest.get("predicted_return"))
        if pred_ret is None:
            continue
        outcome = snap.outcomes_by_guess.get(str(newest["guess_id"]))
        target_date, _ = _target_date_for(newest, outcome, h.sessions)
        out_list.append(
            StockForecast(
                horizon=h.id,
                sessions=h.sessions,
                experimental=h.experimental,
                as_of_date=str(newest["as_of_date"])[:10],
                target_date=target_date,
                direction=_direction(newest.get("direction"), pred_ret),
                predicted_return_pct=round_value(pct(pred_ret)),
                implied_close=round_price(num(newest.get("implied_close"))),
            )
        )
    return out_list
