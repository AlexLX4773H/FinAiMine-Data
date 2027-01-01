"""Search over one country's indexes, enabled stocks and enabled funds, from the warehouse and nothing else.

``q`` is trimmed, lowercased and space-collapsed; a blank ``q`` finds nothing. Indexes are checked in registry order:
India matches label words, aliases ("nifty bank", "banknifty", "bse sensex"), ids and compact labels, keeping
``"NIFTY 50"`` for ``nifty50``. US matches ``"s&p 500"`` and ``"sp500"`` as before, with no funds. A stock matches on
a symbol prefix and a fund on a code prefix; both also match when ``q`` starts a word of the name (a multi-word ``q``
can span words). Results are matching indexes, then at most 8 stocks in ``/api/stocks`` order, then at most 8 funds
in ``/api/funds`` order. A missing price is ``None``, never 0.
"""

from config import indexes
from config.markets import IN, Market
from jobrunner.config import Settings
from jobrunner.platform.calc import num, round_price, round_value, window_return_pct
from jobrunner.platform.funds import build_funds_response
from jobrunner.platform.schemas import SearchResponse, SearchResult
from jobrunner.platform.stock_rows import Snapshot, load_snapshot, nifty_quote, on_calendar, rows_for
from jobrunner.platform.universe import Universe, as_stored
from jobrunner.platform.warehouse import Warehouse

MAX_PER_KIND = 8
_INDEX_ALIASES: dict[str, tuple[str, ...]] = {
    "niftybank": ("nifty bank", "banknifty"),
    "sensex": ("bse sensex",),
}
_INDEX_SEARCH_NAMES: dict[str, str] = {
    "nifty50": "NIFTY 50",
}


def _word_prefix(name: str, q: str) -> bool:
    """True when ``q`` starts a word of ``name``: "ban" and "bank" match "HDFC Bank", "ank" does not."""
    return f" {q}" in f" {name.lower()}"


def _matches_index(q: str, spec: indexes.Index, market: Market) -> bool:
    label, slug = spec.label.lower(), spec.id.lower()
    if market != IN:
        return (
            label.startswith(q)
            or q.startswith((label.split()[0], slug))
            or (len(q) > 1 and slug.startswith(q))
        )
    aliases = (label, *_INDEX_ALIASES.get(spec.id, ()))
    if any(_word_prefix(alias, q) for alias in aliases):
        return True
    compact = label.replace(" ", "")
    return (
        q.startswith(slug)
        or (len(q) > 1 and slug.startswith(q))
        or q.startswith(compact)
        or (len(q) > 1 and compact.startswith(q))
    )


def _index_quote(t: Snapshot, spec: indexes.Index, market: Market) -> tuple[float | None, float | None]:
    if spec.ticker == market.index_ticker:
        close, _ = nifty_quote(t)
        return close, round_value(t.nifty_ret_1d)
    frame = t.features.get(spec.ticker)
    if frame is None:
        return None, None
    series = on_calendar(frame, "close", t.calendar)
    raw_close = num(series.iloc[-1]) if len(series) else None
    close = round_price(raw_close) if raw_close is not None else None
    return close, round_value(window_return_pct(series, days=1))


def search(wh: Warehouse, uni: Universe, s: Settings, q: str | None) -> SearchResponse:
    """The ``GET /api/search`` body, built from one snapshot of the warehouse."""
    q = " ".join((q or "").lower().split())
    if not q:
        return SearchResponse(results=[])
    t = load_snapshot(wh)
    results: list[SearchResult] = []
    for spec in indexes.indexes_for(wh.market.id):
        if _matches_index(q, spec, wh.market):
            close, ret_1d_pct = _index_quote(t, spec, wh.market)
            name = _INDEX_SEARCH_NAMES.get(spec.id, spec.label) if wh.market == IN else spec.label
            results.append(
                SearchResult(kind="index", id=spec.id, name=name, last=close, ret_1d_pct=ret_1d_pct)
            )
    rows, _ = rows_for(wh, t, uni, s)
    prefix = as_stored(q, wh.market)
    stocks = [r for r in rows if r.symbol.lower().startswith(prefix) or _word_prefix(r.name, q)]
    results += [
        SearchResult(kind="stock", id=r.symbol, name=r.name, last=r.close, ret_1d_pct=r.ret_1d_pct)
        for r in stocks[:MAX_PER_KIND]
    ]
    if wh.market != IN:
        return SearchResponse(results=results)
    funds = [f for f in build_funds_response(wh, uni).funds if f.code.startswith(q) or _word_prefix(f.name, q)]
    results += [
        SearchResult(kind="fund", id=f.code, name=f.name, last=f.nav, ret_1d_pct=f.ret_1d_pct)
        for f in funds[:MAX_PER_KIND]
    ]
    return SearchResponse(results=results)
