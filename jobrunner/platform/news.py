"""The news feed: tracked articles grouped by URL, filtered, paged and summarised.

``silver_news`` has one row per (ticker, article). Rows sharing a URL are one article linked to
several stocks. Only enabled tickers count. Times are in the time zone of the warehouse's
market: an article's day is the local date of its publication time (``Market.news_time_column``), parsed to
whole seconds so ordering and the cursor agree. The API's ``published_at_ist`` keeps its name for the US.
"""

import base64
import hashlib
import html
import json
import sqlite3
import tempfile
import threading
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass
from datetime import date, timedelta
from itertools import groupby
from typing import BinaryIO

import numpy as np
import pandas as pd

from config.markets import Market
from jobrunner.platform.calc import round_value, snippet
from jobrunner.platform.schemas import CoveredSymbol, DayCounts, NewsItem, NewsResponse, NewsSummary, Sentiment
from jobrunner.platform.universe import Universe
from jobrunner.platform.warehouse import Warehouse, release_build_memory

NEWS_SOURCE = "silver_news"
LABELS: tuple[Sentiment, ...] = ("bullish", "bearish", "neutral")
_LABEL_BY_TEXT: dict[str, Sentiment] = {label: label for label in LABELS}
DAILY_DAYS = 14
MOST_COVERED_LIMIT = 5
DEFAULT_WINDOW_DAYS = 7
# One packed buffer per version, with room for both countries and both sides of a swap.
TEXT_BYTES = 32_000_000
# Times outside this range are treated as unparseable: pandas can't sort them as nanoseconds, and before
# 1945 India's offset is not +05:30. Real news is far inside it.
_EARLIEST = pd.Timestamp("1970-01-01", tz="UTC")
_LATEST = pd.Timestamp("2200-01-01", tz="UTC")
_FIELDS = ("url", "when", "source", "headline", "content", "sentiment_label", "sentiment_compound")


def _columns(market: Market) -> tuple[str, ...]:
    return ("ticker", "headline", "source", "url", market.news_time_column, "content", "sentiment_label",
            "sentiment_compound")


class BadCursor(ValueError):
    """The ``cursor`` is not one this API issued."""


@dataclass(frozen=True)
class Article:
    id: str
    when: pd.Timestamp  # local time, whole seconds
    published: str
    day: date
    source: str
    headline: str
    url: str
    snippet: str
    symbols: tuple[str, ...]
    label: Sentiment | None
    compound: float | None


# ---- loading ---------------------------------------------------------------------------


def _label(raw: object) -> Sentiment | None:
    return _LABEL_BY_TEXT.get(raw.strip().lower()) if isinstance(raw, str) else None


def _text(raw: object) -> str:
    return raw if isinstance(raw, str) else ""


def _article(url: str, when: pd.Timestamp, source: object, headline: object, content: object,
             label: object, compound: object, symbols: tuple[str, ...]) -> Article:
    """One article from the fields of its first row (by ticker) and the sorted symbols of all its rows."""
    return Article(
        id=hashlib.sha1(url.encode("utf-8")).hexdigest(),
        when=when,
        published=when.isoformat(timespec="seconds"),
        day=when.date(),
        source=_text(source),
        headline=" ".join(html.unescape(_text(headline)).split()),
        url=url,
        snippet=snippet(_text(content)),
        symbols=symbols,
        label=_label(label),
        compound=round_value(compound),
    )


@dataclass(frozen=True)
class ArticleIndex:
    """The numbers and codes every news query needs, newest article first.

    ``links`` pairs an article's position with a position in ``symbols``. ``urls`` is a temporary file.
    """

    tables: Warehouse
    symbols: tuple[str, ...]
    sources: dict[str, int]
    facts: np.ndarray
    links: np.ndarray
    urls: BinaryIO
    lock: threading.Lock
    # Worker builds store display fields in the file instead of bare URLs. The newest
    # records live in a contiguous prefix in RAM. Older pages need only small file reads.
    recent: bytearray | None = None

    def page(self, positions: np.ndarray, symbol_of: dict[str, str]) -> list[Article]:
        """The articles at these positions, with their text, read from the version the index was built from."""
        if not len(positions):
            return []
        if self.recent is not None:
            return self._prepared_page(positions)
        urls = []
        with self.lock:
            for row in self.facts[positions]:
                self.urls.seek(int(row["offset"]))
                urls.append(self.urls.read(int(row["length"])).decode())
        # The table has a folder per ticker, so naming the page's tickers leaves the others unopened.
        linked = {self.symbols[i] for i in np.unique(self.links[np.isin(self.links[:, 0], positions), 1])}
        tickers = sorted(ticker for ticker, symbol in symbol_of.items() if symbol in linked)
        market = self.tables.market
        frame = self.tables.rows(NEWS_SOURCE, _columns(market), [("ticker", "in", tickers), ("url", "in", urls)])
        valid = _valid(frame, symbol_of, market).sort_values("ticker", kind="stable")
        symbols = {u: set() for u in urls}
        for url, ticker in zip(valid.url, valid.ticker):
            symbols[url].add(symbol_of[ticker])
        first = valid.drop_duplicates("url").set_index("url", drop=False).loc[urls]
        return [_article(*r, tuple(sorted(symbols[r.url]))) for r in first[list(_FIELDS)].itertuples(index=False)]

    def _prepared_page(self, positions: np.ndarray) -> list[Article]:
        linked = {i: [] for i in positions}
        for i, symbol in self.links[np.isin(self.links[:, 0], positions)]:
            linked[i].append(self.symbols[symbol])
        articles = []
        for i in positions:
            row = self.facts[i]
            offset, length = int(row["offset"]), int(row["length"])
            if offset < 0:  # negative offsets encode a position in the memory buffer
                raw = self.recent[~offset:~offset + length]
            else:
                with self.lock:
                    self.urls.seek(offset)
                    raw = self.urls.read(length)
            url, source, headline, excerpt, compound = json.loads(raw)
            when = pd.Timestamp(-int(row["time"]), tz=self.tables.market.tz)
            label = int(row["label"])
            articles.append(Article(row["id"].decode(), when, when.isoformat(timespec="seconds"), when.date(),
                                    source, headline, url, excerpt, tuple(sorted(linked[i])),
                                    LABELS[label] if label < len(LABELS) else None, compound))
        return articles


def _valid(frame: pd.DataFrame, symbol_of: dict[str, str], market: Market) -> pd.DataFrame:
    """The tracked rows with a URL and a sane time, which is added as ``when``."""
    tracked = frame.ticker.isin(symbol_of)
    frame = frame[tracked & frame.url.map(lambda u: isinstance(u, str) and bool(u.strip()))]
    parsed = pd.to_datetime(frame[market.news_time_column], utc=True, errors="coerce", format="ISO8601")
    sane = parsed.between(_EARLIEST, _LATEST, inclusive="left")
    # Rounded in UTC: pandas can't round a local time that a clock change makes ambiguous.
    return frame[sane].assign(when=parsed[sane].dt.floor("s").dt.tz_convert(market.tz))


def _metadata(tables: Warehouse, symbol_of: dict[str, str], sources: dict[str, int],
              text: BinaryIO | None) -> Iterator[tuple]:
    """Keep the external sort narrow, even when preparing display text. Fills ``sources`` with a code per source."""
    market = tables.market
    projection = ("ticker", "url", market.news_time_column, "source", "sentiment_label")
    if text is not None:
        projection = _columns(market)
    labels = {label: i for i, label in enumerate(LABELS)}
    ranks = {t: i for i, t in enumerate(sorted(symbol_of))}
    for frame in tables.batches(NEWS_SOURCE, projection, required=_columns(market)):
        valid = _valid(frame, symbol_of, market)
        for r in valid.itertuples(index=False):
            source = _text(r.source)
            offset = length = 0
            if text is not None:
                raw = json.dumps((r.url, source, " ".join(html.unescape(_text(r.headline)).split()),
                                  snippet(_text(r.content)), round_value(r.sentiment_compound)),
                                 ensure_ascii=False, separators=(",", ":")).encode()
                offset, length = text.tell(), text.write(raw)
            yield (r.url, ranks[r.ticker], r.when.value, r.when.date().toordinal(),
                   sources.setdefault(source, len(sources)), labels.get(_label(r.sentiment_label), 3), offset, length)


def _build_articles(tables: Warehouse, symbol_of: dict[str, str], prepare: bool) -> ArticleIndex:
    # External sort groups exact URLs across fragments. Only the URL lookup file
    # survives the build, closed automatically with the last reference to this version.
    symbols = tuple(sorted(set(symbol_of.values())))
    by_rank = [symbols.index(symbol_of[t]) for t in sorted(symbol_of)]
    sources = {}
    urls = tempfile.TemporaryFile(buffering=256 * 1024)
    dtype = [("time", "i8"), ("id", "S40"), ("day", "i4"), ("source", "i4"),
             ("label", "u1"), ("offset", "i8"), ("length", "i8")]
    with closing(sqlite3.connect("")) as db:
        db.execute("CREATE TABLE articles(url, ticker, time, day, source, label, offset, length)")
        db.executemany("INSERT INTO articles VALUES(?,?,?,?,?,?,?,?)",
                       _metadata(tables, symbol_of, sources, urls if prepare else None))
        n = db.execute("SELECT count(*) FROM articles").fetchone()[0]
        links = np.empty((n, 2), dtype=np.int32)
        rows = db.execute("SELECT * FROM articles ORDER BY url, ticker, rowid")

        def grouped():
            nonlocal used
            for i, (url, group) in enumerate(groupby(rows, key=lambda r: r[0])):
                first = next(group)
                linked = {by_rank[first[1]]}
                linked.update(by_rank[r[1]] for r in group)
                for symbol in linked:
                    links[used] = i, symbol
                    used += 1
                raw = url.encode()
                offset, length = first[6:]
                if not prepare:
                    offset, length = urls.tell(), urls.write(raw)
                yield (-first[2], hashlib.sha1(raw).hexdigest(), *first[3:6], offset, length)

        used = 0
        facts = np.fromiter(grouped(), dtype=dtype)
    order = np.lexsort((facts["id"], facts["time"]))
    inverse = np.empty(len(order), dtype=np.int32)
    inverse[order] = np.arange(len(order))
    links = links[:used]
    links[:, 0] = inverse[links[:, 0]]
    facts = facts[order]
    recent = None
    if prepare:
        recent = bytearray()
        # Choose by time, read in file order so a cold start does not seek
        # randomly for every article. The complement distinguishes RAM offsets.
        ends = np.cumsum(facts["length"])
        newest = facts[:ends.searchsorted(TEXT_BYTES, side="right")]
        for pos in np.argsort(newest["offset"]):
            row = newest[pos]
            offset = int(row["offset"])
            if urls.tell() != offset:
                urls.seek(offset)
            row["offset"] = ~len(recent)
            recent.extend(urls.read(int(row["length"])))
    return ArticleIndex(tables, symbols, sources, facts, links, urls, threading.Lock(), recent)


def load_articles(wh: Warehouse, uni: Universe, *, prepare: bool = False) -> ArticleIndex:
    symbol_of = {stock.ticker: stock.symbol for stock in uni.stocks}
    keys = (NEWS_SOURCE,)
    tables = wh.pin(keys)
    token = tables.versions(keys), tuple(sorted(symbol_of.items()))

    def build():
        articles = _build_articles(tables, symbol_of, prepare)
        release_build_memory()
        return articles

    return wh.memo("articles", token, build)


# ---- cursor ----------------------------------------------------------------------------


def encode_cursor(article: Article) -> str:
    raw = json.dumps([article.published, article.id]).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> tuple[int, str]:
    """The sort key a cursor stands for. Raises ``BadCursor`` for anything we didn't issue."""
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        parts = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
    except ValueError as exc:  # not base64, not ascii, not utf-8, not JSON
        raise BadCursor(cursor) from exc
    if not (isinstance(parts, list) and len(parts) == 2 and all(isinstance(p, str) for p in parts)):
        raise BadCursor(cursor)
    when = pd.to_datetime(parts[0], utc=True, errors="coerce", format="ISO8601")
    if pd.isna(when) or not _EARLIEST <= when < _LATEST:
        raise BadCursor(cursor)
    return (-when.floor("s").value, parts[1])


# ---- the query -------------------------------------------------------------------------


def _counts(labels: np.ndarray) -> dict[str, int]:
    return {label: int(labels[i]) for i, label in enumerate(LABELS)}


def _item(a: Article) -> NewsItem:
    return NewsItem(
        id=a.id,
        published_at_ist=a.published,
        source=a.source,
        headline=a.headline,
        url=a.url,
        snippet=a.snippet,
        symbols=list(a.symbols),
        sentiment_label=a.label,
        sentiment_compound=a.compound,
    )


def query_news(
    wh: Warehouse,
    uni: Universe,
    *,
    symbols: list[str],
    sentiment: str | None,
    source: str | None,
    start: date | None,
    end: date | None,
    cursor: str | None,
    limit: int,
    today: date,
) -> NewsResponse:
    sentiment, source = sentiment or None, source or None  # an empty param means no filter
    after = decode_cursor(cursor) if cursor else None  # an empty cursor is the first page
    index = load_articles(wh, uni)
    facts = index.facts
    article, symbol = index.links.T
    to = end if end is not None else today
    frm = start if start is not None else to - timedelta(days=DEFAULT_WINDOW_DAYS - 1)
    wanted = {s.strip().upper() for s in symbols if s.strip()}
    scoped = np.ones(len(facts), bool)
    if wanted:
        codes = [i for i, name in enumerate(index.symbols) if name in wanted]
        scoped[:] = False
        scoped[article[np.isin(symbol, codes)]] = True
    if sentiment:
        scoped &= facts["label"] == (LABELS.index(sentiment) if sentiment in LABELS else -1)
    in_window = scoped & (facts["day"] >= frm.toordinal()) & (facts["day"] <= to.toordinal())
    source_ids = set(np.unique(facts["source"][in_window]).tolist())
    sources = sorted(s for s, code in index.sources.items() if s and code in source_ids)
    if source:
        scoped &= facts["source"] == index.sources.get(source, -1)
    filtered = in_window & scoped
    covered = np.bincount(symbol[filtered[article]], minlength=len(index.symbols))
    ranked = sorted(((s, int(n)) for s, n in zip(index.symbols, covered) if n),
                    key=lambda kv: (-kv[1], kv[0]))[:MOST_COVERED_LIMIT]
    labels = np.bincount(facts["label"][filtered], minlength=4)
    first_day = to - timedelta(days=DAILY_DAYS - 1)
    daily = scoped & (facts["day"] >= first_day.toordinal()) & (facts["day"] <= to.toordinal())
    bins = (facts["day"][daily] - first_day.toordinal()) * 4 + facts["label"][daily]
    counts = np.bincount(bins, minlength=DAILY_DAYS * 4).reshape(-1, 4)
    if after is not None:
        when, aid = after
        left, right = facts["time"].searchsorted(when), facts["time"].searchsorted(when, side="right")
        filtered[:left] = False
        filtered[left:right] &= facts["id"][left:right] > aid.encode()
    remaining = np.flatnonzero(filtered)
    page = index.page(remaining[:limit], {s.ticker: s.symbol for s in uni.stocks})
    return NewsResponse(
        as_of=date.fromordinal(int(facts["day"][0])).isoformat() if len(facts) else None,
        source=NEWS_SOURCE,
        items=[_item(a) for a in page],
        next_cursor=encode_cursor(page[-1]) if len(remaining) > limit else None,
        summary=NewsSummary(
            total=int(labels.sum()),
            **_counts(labels),
            daily_14=[DayCounts(date=(first_day + timedelta(days=i)).isoformat(), **_counts(row))
                      for i, row in enumerate(counts)],
            most_covered=[CoveredSymbol(symbol=symbol, count=count) for symbol, count in ranked],
            sources=sources,
        ),
    )
