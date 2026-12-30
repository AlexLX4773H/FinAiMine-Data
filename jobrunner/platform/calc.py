"""Pure calculation helpers shared by the platform API routes.

Missing data is always ``None`` (never 0). Return windows are calendar-based and measured
from the last non-NaN value on or before the window start.
"""

import html
import math
import re
from datetime import date, timedelta

import pandas as pd

from jobrunner.platform.schemas import MAP_RANGES, MapRange

_TAG_RE = re.compile(r"<[^>]*>")

SPARK_LENGTH = 30
PRICE_DP = 2  # prices, levels, money
VALUE_DP = 4  # percents, percentage points, ratios and indicators
MAX_BASE_AGE_DAYS = 10  # longest gap allowed before a return cutoff
LONG_RANGE_SLACK_DAYS = 7  # start-of-history slack allowed only for 1Y and longer


def num(x: object) -> float | None:
    """``x`` as a float, or None for None, NaN, +-inf and anything not numeric."""
    if x is None:
        return None
    try:
        value = float(x)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def pct(fraction: object) -> float | None:
    """A fraction (0.0125) as a percent number (1.25)."""
    value = num(fraction)
    return None if value is None else num(value * 100)


def dated(df: pd.DataFrame, value_col: str) -> pd.Series:
    """``value_col`` as a float series indexed by ``datetime.date``, ascending, NaN kept."""
    index = pd.to_datetime(df["date"]).dt.date
    series = pd.Series(df[value_col].astype(float).to_numpy(), index=pd.Index(index, dtype=object))
    return series.sort_index()


def iso_dates(frame: pd.DataFrame, columns: tuple[str, ...] = ("date",)) -> pd.DataFrame:
    """``frame`` with each of ``columns`` it has as canonical ``YYYY-MM-DD`` strings (unparseable -> null)."""
    present = [c for c in columns if c in frame.columns]
    if frame.empty or not present:
        return frame
    # per element, so mixed formats (strings, dates, timestamps) survive
    parsed = {c: pd.to_datetime(frame[c], format="ISO8601", errors="coerce") for c in present}
    return frame.assign(**{c: p.dt.strftime("%Y-%m-%d") for c, p in parsed.items()})


def _until(s: pd.Series, cutoff: date) -> pd.Series:
    """The part of a date-ordered series up to ``cutoff``, found without comparing every date."""
    return s.iloc[:s.index.searchsorted(cutoff, side="right")] if s.index.is_monotonic_increasing else s[s.index <= cutoff]


def _window_ends(s: pd.Series, days: int, months: int) -> tuple[float, float] | None:
    """(start, end) values for the window ending at the series' last point, or None."""
    if s.empty:
        return None
    end = num(s.iloc[-1])
    if end is None:
        return None
    last: date = s.index[-1]
    cutoff = (pd.Timestamp(last) - pd.DateOffset(days=days, months=months)).date()
    before = _until(s, cutoff).dropna()
    if before.empty:
        return None
    start = num(before.iloc[-1])
    if start is None or start <= 0:
        return None
    return start, end


def window_return_pct(s: pd.Series, *, days: int = 0, months: int = 0) -> float | None:
    """Percent change from the last value on or before (last date - window) to the last value."""
    ends = _window_ends(s, days, months)
    if ends is None:
        return None
    start, end = ends
    return num((end / start - 1) * 100)


def cagr_pct(s: pd.Series, years: int) -> float | None:
    """Compound annual growth rate, in percent, over ``years`` calendar years."""
    ends = _window_ends(s, 0, 12 * years)
    if ends is None:
        return None
    start, end = ends
    if end <= 0:
        return None
    return num(((end / start) ** (1 / years) - 1) * 100)


def excess_pts(a: object, b: object) -> float | None:
    """``a - b`` in percentage points; None if either is missing."""
    left, right = num(a), num(b)
    if left is None or right is None:
        return None
    return left - right


def spark(s: pd.Series, n: int = 30) -> list[float | None]:
    """The last ``n`` values, oldest first, with missing values as None."""
    return [num(v) for v in s.iloc[-n:]]


def snippet(text: str | None, limit: int = 200) -> str:
    """Text with tags stripped, entities decoded and whitespace collapsed, cut on a word at ``limit`` with an ellipsis."""
    if not text:
        return ""
    plain = " ".join(html.unescape(_TAG_RE.sub(" ", text)).split())
    if len(plain) <= limit:
        return plain
    cut = plain.rfind(" ", 0, limit + 1)
    return (plain[:cut] if cut > 0 else plain[:limit]) + "…"


def round_or_none(x: object, dp: int) -> float | None:
    value = num(x)
    return None if value is None else round(value, dp)


def round_price(x: object) -> float | None:
    return round_or_none(x, PRICE_DP)


def round_value(x: object) -> float | None:
    return round_or_none(x, VALUE_DP)


def spark_30(series: pd.Series) -> list[float | None]:
    """The last 30 points of a series, oldest first, always 30 long (None-padded on the left, None for gaps)."""
    values = spark(series, SPARK_LENGTH)
    return [None] * (SPARK_LENGTH - len(values)) + values


def prev_value(series: pd.Series) -> float | None:
    """The last known value before the series' last point (what a 1-day return compares with)."""
    earlier = series.iloc[:-1].dropna()
    return None if earlier.empty else num(earlier.iloc[-1])


def _pct_change(start: float | None, end: float | None) -> float | None:
    if start is None or end is None or start <= 0:
        return None
    return num((end / start - 1) * 100)


def _cutoff_return_pct(
    known: pd.Series,
    end: float,
    last: date,
    cutoff: date,
    *,
    max_base_age_days: int = MAX_BASE_AGE_DAYS,
    slack_days: int = 0,
) -> float | None:
    """Return from the last known value on or before ``cutoff`` to ``end``."""
    before = _until(known, cutoff)
    if not before.empty:
        base_date: date = before.index[-1]
        if (cutoff - base_date).days > max_base_age_days:
            return None
        start = num(before.iloc[-1])
    elif slack_days > 0:
        first_date: date = known.index[0]
        if first_date < last and (first_date - cutoff).days <= slack_days:
            start = num(known.iloc[0])
        else:
            return None
    else:
        return None
    return _pct_change(start, end)


def empty_returns() -> dict[MapRange, float | None]:
    """All 15 timeframe keys mapped to ``None``."""
    return {rng: None for rng in MAP_RANGES}


def returns_by_range(
    series: pd.Series,
    *,
    ret_1d: float | None = None,
    session_series: pd.Series | None = None,
) -> dict[MapRange, float | None]:
    """Unrounded percent price change for every ``MapRange`` key.

    ``ret_1d`` is passed through verbatim so callers keep their exact existing 1D calculation.
    ``session_series`` (when given) is used for ``2D`` so a null two sessions back stays ``None``.
    """
    out = empty_returns()
    if series.empty:
        return out
    end = num(series.iloc[-1])
    if end is None:
        return out
    known = series.dropna()
    if known.empty:
        return out
    last: date = series.index[-1]
    last_ts = pd.Timestamp(last)

    out["1D"] = num(ret_1d)

    sessions = series if session_series is None else session_series
    if len(sessions) >= 3:
        out["2D"] = _pct_change(num(sessions.iloc[-3]), end)

    out["1W"] = _cutoff_return_pct(known, end, last, last - timedelta(days=7))
    out["2W"] = _cutoff_return_pct(known, end, last, last - timedelta(days=14))
    out["1M"] = _cutoff_return_pct(known, end, last, (last_ts - pd.DateOffset(months=1)).date())
    out["2M"] = _cutoff_return_pct(known, end, last, (last_ts - pd.DateOffset(months=2)).date())
    out["3M"] = _cutoff_return_pct(known, end, last, (last_ts - pd.DateOffset(months=3)).date())
    out["6M"] = _cutoff_return_pct(known, end, last, (last_ts - pd.DateOffset(months=6)).date())
    out["YTD"] = _cutoff_return_pct(known, end, last, date(last.year - 1, 12, 31))

    for rng, years in (("1Y", 1), ("2Y", 2), ("3Y", 3), ("5Y", 5), ("10Y", 10)):
        cutoff = (last_ts - pd.DateOffset(years=years)).date()
        out[rng] = _cutoff_return_pct(known, end, last, cutoff, slack_days=LONG_RANGE_SLACK_DAYS)

    if len(known) >= 2:
        out["All"] = _pct_change(num(known.iloc[0]), end)
    return out


def round_returns(values: dict[MapRange, float | None]) -> dict[MapRange, float | None]:
    """Round every timeframe value at the API response boundary."""
    return {rng: round_value(values.get(rng)) for rng in MAP_RANGES}
