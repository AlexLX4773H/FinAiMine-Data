"""Point-in-time shareholding and sector peer context shared across registered models.

All optional warehouse tables (``silver_shareholding`` and ``silver_company_profile``) are
loaded tolerantly: a missing or empty table yields an empty frame so ``pooled-gb`` still runs.

Shareholding joins strictly before the session date (``allow_exact_matches=False``), using the
first published version of each quarter, and never lets a late filing of an older quarter replace
a newer one. Sector peer features are leave-one-out group means (requiring at least two other
valid peers on the same date), falling back from ``sector`` to ``macro``.
"""

from dataclasses import dataclass
from datetime import timezone
import logging
from typing import Iterable, Mapping, Optional

import numpy as np
import pandas as pd

from config import settings
from config.markets import IN, Market
from config.settings import TABLE_PATHS, ticker_to_nse_symbol
from config.spark_config import read_delta_table
from models.features import FEATURE_COLS

logger = logging.getLogger(__name__)

FUNDS_GROUP = "Funds"
OTHER_GROUP = "Other"
MIN_SECTOR_GROUP_TICKERS = 4
MIN_MACRO_GROUP_TICKERS = 3
MIN_LOO_PEERS = 2

MARKET_COLS: tuple[str, ...] = tuple(c for c in FEATURE_COLS if c.startswith("mkt_"))
OWN_COLS: tuple[str, ...] = tuple(c for c in FEATURE_COLS if not c.startswith("mkt_"))

SHAREHOLDING_COLS: tuple[str, ...] = (
    "sh_prom",
    "sh_dii",
    "sh_fii",
    "sh_prom_d1",
    "sh_prom_d4",
    "sh_dii_d1",
    "sh_dii_d4",
    "sh_fii_d1",
    "sh_fii_d4",
)

SECTOR_LAGS: tuple[int, ...] = (1, 5, 21, 63, 126, 252)
SECTOR_REL_LAGS: tuple[int, ...] = (5, 21, 63, 252)


def _build_sector_cols() -> tuple[str, ...]:
    cols: list[str] = []
    for k in SECTOR_LAGS:
        cols.append(f"sec_{k}")
        if k in SECTOR_REL_LAGS:
            cols.append(f"secrel_{k}")
            cols.append(f"secmkt_{k}")
    return tuple(cols)


SECTOR_COLS: tuple[str, ...] = _build_sector_cols()


@dataclass(frozen=True)
class ModelContext:
    profiles: pd.DataFrame
    shareholding: pd.DataFrame

    @property
    def has_profiles(self) -> bool:
        return not self.profiles.empty

    @property
    def has_shareholding(self) -> bool:
        return not self.shareholding.empty


def _read_optional_table(table_key: str) -> pd.DataFrame:
    path = TABLE_PATHS.get(table_key)
    if not path:
        return pd.DataFrame()
    try:
        return read_delta_table(path)
    except Exception:
        logger.warning("Could not read optional table %s; continuing without it.", table_key, exc_info=True)
        return pd.DataFrame()


def load_model_context() -> ModelContext:
    """Load optional profile and shareholding Silver tables without failing if absent.

    The US ownership table holds other columns and no history, so no model reads it.
    """
    profiles = _read_optional_table("silver_company_profile")
    india = settings.MARKET_PROFILE == IN
    shareholding = _read_optional_table("silver_shareholding") if india else pd.DataFrame()
    return ModelContext(profiles=profiles, shareholding=shareholding)


def _published_timestamp_utc(series: pd.Series) -> pd.Series:
    """Parse ISO timestamps (or plain YYYY-MM-DD dates) as UTC timestamps."""
    out: list[pd.Timestamp] = []
    for raw in series:
        if raw is None or pd.isna(raw):
            out.append(pd.NaT)
            continue
        text = str(raw).strip()
        if not text:
            out.append(pd.NaT)
            continue
        if len(text) == 10 and text[4] == "-" and text[7] == "-":
            ts = pd.to_datetime(text, format="%Y-%m-%d", errors="coerce")
            out.append(ts.tz_localize(timezone.utc) if pd.notna(ts) else pd.NaT)
            continue
        ts = pd.to_datetime(text, utc=False, errors="coerce")
        if pd.isna(ts):
            out.append(pd.NaT)
            continue
        if getattr(ts, "tzinfo", None) is not None:
            out.append(ts.tz_convert(timezone.utc))
        else:
            out.append(ts.tz_localize(timezone.utc))
    return pd.Series(out, index=series.index, dtype="datetime64[ns, UTC]")


def build_shareholding_features(raw: pd.DataFrame, market: Market | None = None) -> pd.DataFrame:
    """Derive point-in-time shareholding levels and 1Q/4Q changes from ``silver_shareholding``.

    Expects at least ``quarter_end``, ``published_at``, ``promoters_pct``, ``dii_pct``, ``fii_pct``,
    and either ``ticker`` or ``sym``. Returns columns ``["ticker", "avail", *SHAREHOLDING_COLS]``
    with one row per ``(ticker, avail)`` in non-decreasing quarter order. ``avail`` is the publication day
    in the market's own time zone.
    """
    empty_cols = ["ticker", "avail", *SHAREHOLDING_COLS]
    if raw.empty:
        return pd.DataFrame(columns=empty_cols)

    df = raw.copy()
    if "ticker" in df.columns:
        df["ticker"] = df["ticker"].astype(str).str.upper().str.strip()
    elif "sym" in df.columns:
        df["ticker"] = df["sym"].astype(str).str.upper().str.strip().map(
            lambda s: s if (s.startswith("^") or s.endswith(".NS") or s.endswith(".BO")) else f"{s}.NS"
        )
    else:
        return pd.DataFrame(columns=empty_cols)

    if "quarter_end" not in df.columns or "published_at" not in df.columns:
        return pd.DataFrame(columns=empty_cols)

    q_dt = pd.to_datetime(df["quarter_end"].astype(str).str.slice(0, 10), errors="coerce")
    pub_ts = _published_timestamp_utc(df["published_at"])
    df["_q"] = q_dt
    df["_pub_ts"] = pub_ts

    for src, dst in (("promoters_pct", "sh_prom"), ("dii_pct", "sh_dii"), ("fii_pct", "sh_fii")):
        if src in df.columns:
            df[dst] = pd.to_numeric(df[src], errors="coerce").astype(float)
        elif dst in df.columns:
            df[dst] = pd.to_numeric(df[dst], errors="coerce").astype(float)
        else:
            df[dst] = np.nan

    valid = df["_q"].notna() & df["_q"].dt.is_quarter_end & df["_pub_ts"].notna()
    df = df.loc[valid].copy()
    if df.empty:
        return pd.DataFrame(columns=empty_cols)

    sort_cols = ["ticker", "_q", "_pub_ts"]
    for tie_col in ("revision", "filing_id"):
        if tie_col in df.columns:
            sort_cols.append(tie_col)
    # Keep the first published version of each quarter by full timestamp before deriving its local date.
    df = df.sort_values(sort_cols, na_position="first", kind="mergesort").drop_duplicates(
        subset=["ticker", "_q"], keep="first"
    )
    tz = (market or settings.MARKET_PROFILE).tz
    df["_pub"] = df["_pub_ts"].dt.tz_convert(tz).dt.tz_localize(None).dt.normalize()

    parts: list[pd.DataFrame] = []
    for ticker, grp in df.groupby("ticker", sort=True):
        g = grp.set_index("_q").sort_index()
        x = pd.DataFrame({
            "ticker": ticker,
            "avail": g["_pub"].to_numpy(),
            "sh_prom": g["sh_prom"].to_numpy(dtype=float),
            "sh_dii": g["sh_dii"].to_numpy(dtype=float),
            "sh_fii": g["sh_fii"].to_numpy(dtype=float),
        }, index=g.index)
        for col in ("prom", "dii", "fii"):
            base = x[f"sh_{col}"]
            for n in (1, 4):
                prev = base.copy()
                prev.index = prev.index + pd.offsets.QuarterEnd(n)
                prev_pub = x["avail"].copy()
                prev_pub.index = prev_pub.index + pd.offsets.QuarterEnd(n)
                # Only use a prior quarter's value if it was already published by this quarter's avail date.
                prior_val = prev.reindex(x.index)
                prior_known = prev_pub.reindex(x.index) <= x["avail"]
                x[f"sh_{col}_d{n}"] = (base - prior_val).where(prior_known, np.nan)
        parts.append(x.reset_index().rename(columns={"_q": "quarter_end"}))

    out = pd.concat(parts, ignore_index=True)
    out = out.sort_values(["ticker", "avail", "quarter_end"], kind="mergesort")
    # Never let a late filing of an older quarter replace a newer quarter already published.
    out = out.loc[out["quarter_end"] >= out.groupby("ticker")["quarter_end"].cummax()].copy()
    out = out.drop_duplicates(subset=["ticker", "avail"], keep="last")
    out["avail"] = pd.to_datetime(out["avail"]).dt.strftime("%Y-%m-%d")
    return out[empty_cols].reset_index(drop=True)


def normalise_shareholding_features(frame: pd.DataFrame) -> pd.DataFrame:
    """Normalise either raw ``silver_shareholding`` or precomputed ``shp_feat`` frames."""
    if frame.empty:
        return pd.DataFrame(columns=["ticker", "avail", *SHAREHOLDING_COLS])
    if "avail" in frame.columns and all(c in frame.columns for c in ("sh_prom", "sh_dii", "sh_fii")):
        out = frame.copy()
        if "ticker" in out.columns:
            out["ticker"] = out["ticker"].astype(str).str.upper().str.strip()
        elif "sym" in out.columns:
            out["ticker"] = out["sym"].astype(str).str.upper().str.strip().map(
                lambda s: s if (s.startswith("^") or s.endswith(".NS") or s.endswith(".BO")) else f"{s}.NS"
            )
        else:
            return pd.DataFrame(columns=["ticker", "avail", *SHAREHOLDING_COLS])
        for c in SHAREHOLDING_COLS:
            out[c] = pd.to_numeric(out[c], errors="coerce").astype(float) if c in out.columns else np.nan
        out["avail"] = out["avail"].astype(str).str.slice(0, 10)
        return out[["ticker", "avail", *SHAREHOLDING_COLS]].dropna(subset=["avail"]).reset_index(drop=True)
    return build_shareholding_features(frame)


def attach_shareholding_features(panel: pd.DataFrame, shareholding: pd.DataFrame) -> pd.DataFrame:
    """Merge shareholding columns onto ``panel`` strictly before each session date."""
    out = panel.copy()
    for c in SHAREHOLDING_COLS:
        out[c] = np.nan
    if out.empty or shareholding.empty:
        return out

    feat = normalise_shareholding_features(shareholding)
    if feat.empty:
        return out

    out["_orig_order"] = np.arange(len(out))
    out["_session_dt"] = pd.to_datetime(out["date"].astype(str).str.slice(0, 10), errors="coerce")
    feat = feat.copy()
    feat["_avail_dt"] = pd.to_datetime(feat["avail"], errors="coerce")
    feat = feat.dropna(subset=["_avail_dt"]).sort_values(["_avail_dt", "ticker"], kind="mergesort")

    # Drop placeholder NaN columns before merge_asof so merged values take their place cleanly.
    merged = pd.merge_asof(
        out.drop(columns=list(SHAREHOLDING_COLS)).sort_values(["_session_dt", "ticker"], kind="mergesort"),
        feat.drop(columns=["avail"]),
        left_on="_session_dt",
        right_on="_avail_dt",
        by="ticker",
        allow_exact_matches=False,
    )
    merged = merged.sort_values("_orig_order", kind="mergesort").drop(
        columns=["_orig_order", "_session_dt", "_avail_dt"]
    )
    return merged.reset_index(drop=True)


def _clean_text(value: object) -> Optional[str]:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return text if text else None


def _profile_lookup(profiles: pd.DataFrame) -> dict[str, tuple[str, str]]:
    """Map NSE symbol -> ``(macro, sector)``, collapsing ETFs and missing profiles to ``Funds``."""
    if profiles.empty:
        return {}
    df = profiles.copy()
    if "as_of_date" in df.columns:
        df = df.sort_values("as_of_date", kind="mergesort")
    if "ticker" in df.columns:
        df["_sym"] = df["ticker"].astype(str).str.upper().map(ticker_to_nse_symbol)
    elif "sym" in df.columns:
        df["_sym"] = df["sym"].astype(str).str.upper().str.strip()
    else:
        return {}

    df = df.drop_duplicates(subset=["_sym"], keep="last")
    lookup: dict[str, tuple[str, str]] = {}
    for row in df.to_dict(orient="records"):
        sym = str(row["_sym"])
        macro = _clean_text(row.get("macro"))
        sector = _clean_text(row.get("sector"))
        basic_industry = _clean_text(row.get("basic_industry"))
        if not macro or basic_industry == "Mutual Fund Scheme":
            lookup[sym] = (FUNDS_GROUP, FUNDS_GROUP)
        else:
            lookup[sym] = (macro, sector or macro)
    return lookup


def profile_lookup_from_mapping(raw: Mapping[str, Iterable[object] | None]) -> dict[str, tuple[str, str]]:
    """Convert ``proto/sector.json`` style ``{sym: [macro, sector, industry, basic_industry, ...]}``."""
    lookup: dict[str, tuple[str, str]] = {}
    for sym, entry in raw.items():
        vals = list(entry) if entry is not None else []
        macro = _clean_text(vals[0]) if len(vals) > 0 else None
        sector = _clean_text(vals[1]) if len(vals) > 1 else None
        basic_industry = _clean_text(vals[3]) if len(vals) > 3 else None
        if not macro or basic_industry == "Mutual Fund Scheme":
            lookup[sym.upper()] = (FUNDS_GROUP, FUNDS_GROUP)
        else:
            lookup[sym.upper()] = (macro, sector or macro)
    return lookup


def _loo_mean(df: pd.DataFrame, lag: int, group_col: str) -> pd.Series:
    x = df[f"ret_{lag}"].astype(float)
    grouped = df.assign(_x=x).groupby(["date", group_col], sort=False)["_x"]
    n_valid = grouped.transform("count")
    total = grouped.transform("sum")
    peer_count = n_valid - x.notna().astype(int)
    return (total - x.fillna(0.0)) / peer_count.where(peer_count >= MIN_LOO_PEERS)


def attach_sector_context(
    panel: pd.DataFrame,
    profiles: pd.DataFrame,
    *,
    lookup: Optional[dict[str, tuple[str, str]]] = None,
) -> pd.DataFrame:
    """Attach sector classification, ``sector_group``, and leave-one-out peer features.

    Note: Uses today's sector classification across history when only current snapshots exist.
    """
    out = panel.copy()
    if out.empty:
        out["sector_macro"] = pd.Series(dtype=object)
        out["sector_name"] = pd.Series(dtype=object)
        out["sector_group"] = pd.Series(dtype=object)
        for c in SECTOR_COLS:
            out[c] = pd.Series(dtype=float)
        return out

    mapping = lookup if lookup is not None else _profile_lookup(profiles)
    if not mapping:
        out["sector_macro"] = None
        out["sector_name"] = None
        out["sector_group"] = None
        for c in SECTOR_COLS:
            out[c] = np.nan
        return out

    syms = out["ticker"].astype(str).str.upper().map(ticker_to_nse_symbol)
    out["sector_macro"] = syms.map(lambda s: mapping.get(s, (FUNDS_GROUP, FUNDS_GROUP))[0])
    out["sector_name"] = syms.map(lambda s: mapping.get(s, (FUNDS_GROUP, FUNDS_GROUP))[1])

    for k in SECTOR_LAGS:
        sec_mean = _loo_mean(out, k, "sector_name")
        macro_mean = _loo_mean(out, k, "sector_macro")
        out[f"sec_{k}"] = sec_mean.where(sec_mean.notna(), macro_mean).astype(float)
        if k in SECTOR_REL_LAGS:
            out[f"secrel_{k}"] = (out[f"ret_{k}"] - out[f"sec_{k}"]).astype(float)
            out[f"secmkt_{k}"] = (out[f"sec_{k}"] - out[f"mkt_med_ret_{k}"]).astype(float)

    sector_counts = out.groupby("sector_name", sort=False)["ticker"].transform("nunique")
    candidate = out["sector_name"].where(sector_counts >= MIN_SECTOR_GROUP_TICKERS, out["sector_macro"])
    cand_counts = out.groupby(candidate, sort=False)["ticker"].transform("nunique")
    out["sector_group"] = candidate.where(cand_counts >= MIN_MACRO_GROUP_TICKERS, OTHER_GROUP)
    return out


def enrich_model_panel(panel: pd.DataFrame, context: ModelContext) -> pd.DataFrame:
    """Enrich the shared feature panel once with optional shareholding and sector features."""
    enriched = attach_sector_context(panel, context.profiles)
    enriched = attach_shareholding_features(enriched, context.shareholding)
    return enriched


def usable_feature_cols(X: np.ndarray) -> list[int]:
    """Column indices with at least two distinct finite values."""
    usable: list[int] = []
    for i in range(X.shape[1]):
        col = X[:, i]
        vals = col[np.isfinite(col)]
        if vals.size >= 2 and np.any(vals != vals[0]):
            usable.append(i)
    return usable


def feature_matrix(frame: pd.DataFrame, cols: Iterable[str]) -> np.ndarray:
    """Build a float feature matrix aligned to ``cols``, filling absent columns with ``NaN``."""
    arrays: list[np.ndarray] = []
    n = len(frame)
    for col in cols:
        if col in frame.columns:
            arrays.append(pd.to_numeric(frame[col], errors="coerce").to_numpy(dtype=float))
        else:
            arrays.append(np.full(n, np.nan, dtype=float))
    return np.column_stack(arrays) if arrays else np.empty((n, 0), dtype=float)
