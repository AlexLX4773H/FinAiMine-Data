"""Search over one country's index, enabled stocks and enabled funds, from the warehouse and nothing else.

``q`` is trimmed and lowercased; a blank ``q`` finds nothing. The index matches when ``"nifty"``
starts with ``q`` or ``q`` starts with ``"nifty"`` (for the US, "s&p 500" and "sp500" work the same way, and there
are no funds). A stock matches on a symbol prefix and a fund
on a code prefix; both also match when ``q`` starts a word of the name (a multi-word ``q`` can span
words). Results are the index, then at most 8 stocks in ``/api/stocks`` order, then at most 8 funds
in ``/api/funds`` order. A missing price is ``None``, never 0.
"""

from config.markets import IN, Market
from jobrunner.config import Settings
from jobrunner.platform.calc import round_value
from jobrunner.platform.funds import build_funds_response
from jobrunner.platform.schemas import SearchResponse, SearchResult
from jobrunner.platform.stock_rows import load_snapshot, nifty_quote, rows_for
from jobrunner.platform.universe import Universe, as_stored
from jobrunner.platform.warehouse import Warehouse

MAX_PER_KIND = 8
NIFTY_WORD = "nifty"


def _is_index(q: str, market: Market) -> bool:
    if market == IN:
        return NIFTY_WORD.startswith(q) or q.startswith(NIFTY_WORD)
    name, slug = market.index_name.lower(), market.index_slug
    return name.startswith(q) or q.startswith((name.split()[0], slug)) or (len(q) > 1 and slug.startswith(q))


def _word_prefix(name: str, q: str) -> bool:
    """True when ``q`` starts a word of ``name``: "ban" and "bank" match "HDFC Bank", "ank" does not."""
    return f" {q}" in f" {name.lower()}"


def search(wh: Warehouse, uni: Universe, s: Settings, q: str | None) -> SearchResponse:
    """The ``GET /api/search`` body, built from one snapshot of the warehouse."""
    q = (q or "").strip().lower()
    if not q:
        return SearchResponse(results=[])
    t = load_snapshot(wh)
    results: list[SearchResult] = []
    if _is_index(q, wh.market):
        close, _ = nifty_quote(t)
        name = "NIFTY 50" if wh.market == IN else wh.market.index_name
        results.append(
            SearchResult(kind="index", id=wh.market.index_slug, name=name, last=close,
                         ret_1d_pct=round_value(t.nifty_ret_1d))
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
