"""Read-only, version-checked access to the local Delta warehouse."""

import ctypes
import inspect
import sys
import threading
import time
from collections.abc import Callable, Hashable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

import numpy as np
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable
from pyarrow.dataset import Dataset, Expression, ParquetFileFragment, ParquetFragmentScanOptions, Scanner, field
from pyarrow.fs import LocalFileSystem, SubTreeFileSystem
from pyarrow.parquet import ParquetFile, filters_to_expression

from config.markets import IN, Market

TABLES: dict[str, str] = {
    "gold_stock_features": "gold/stock_features",
    "gold_sentiment_agg": "gold/sentiment_agg",
    "gold_predictions": "gold/predictions",
    "gold_prediction_guesses": "gold/prediction_guesses",
    "gold_prediction_outcomes": "gold/prediction_outcomes",
    "gold_prediction_backtests": "gold/prediction_backtests",
    "gold_piotroski_scores": "gold/piotroski_scores",
    "gold_magic_formula_ranks": "gold/magic_formula_ranks",
    "silver_news": "silver/news",
    "silver_fundamentals": "silver/fundamentals",
    "silver_mutual_funds": "silver/mutual_funds",
    "silver_company_logos": "silver/company_logos",
    "silver_shareholding": "silver/shareholding",
    "silver_financial_results": "silver/financial_results",
    "silver_company_profile": "silver/company_profile",
    "silver_fund_nav_cache": "silver/fund_nav_cache",
    "silver_fx_rates": "silver/fx_rates",
    "bronze_instruments": "bronze/instruments",
    "operations_stocks": "operations/stocks",
}

# Older supported Arrow releases lack the option to discard parquet metadata.
_SCAN_OPTIONS = {"cache_metadata": False} if "cache_metadata" in inspect.signature(Dataset.scanner).parameters else {}

_STREAM = ParquetFragmentScanOptions(pre_buffer=False, use_buffered_stream=True, buffer_size=256 * 1024)

HISTORY = (
    "ticker", "date", "open", "high", "low", "close", "volume", "delivery_pct",
    "delivery_spike", "avg_sentiment", "news_count",
)
_FILING = ("ticker", "filing_id", "published_at", "revision", "source", "coverage")
COLUMNS: dict[str, tuple[str, ...]] = {
    "gold_stock_features": HISTORY + (
        "delivery_qty", "week_52_high", "week_52_low", "dist_52w", "volatility_20d",
        "rsi_14", "macd", "macd_signal", "macd_hist", "sma_20", "sma_50", "sma_200", "atr_14",
    ),
    "gold_sentiment_agg": (
        "ticker", "date", "avg_sentiment", "news_count", "bullish_count", "bearish_count", "neutral_count",
    ),
    "gold_predictions": (
        "ticker", "as_of_date", "_predicted_at", "predicted_return", "baseline_return", "implied_close",
        "beats_baseline", "model_version", "horizon", "test_direction_accuracy", "baseline_direction_accuracy",
        "test_mae_return", "baseline_mae_return", "train_end_date",
    ),
    "gold_prediction_guesses": (
        "guess_id", "model_id", "ticker", "as_of_date", "horizon", "issued_at", "origin_close",
        "predicted_return", "implied_close", "direction", "target_date_est",
    ),
    "gold_prediction_outcomes": (
        "guess_id", "target_date", "realized_return", "right", "always_up_right", "abs_error", "counted", "reason",
    ),
    "gold_prediction_backtests": (
        "model_id", "model_version", "run_id", "horizon", "tested_from", "tested_to", "n", "right_pct",
        "always_up_pct", "up_said", "up_right", "down_said", "down_right", "mae", "periods", "created_at",
    ),
    "gold_piotroski_scores": (
        "ticker", "period_end", "known_from", "known_from_estimated", "score",
        "profit", "cash_flow", "roa_up", "cash_over_profit", "debt_down",
        "liquidity_up", "no_new_shares", "margin_up", "turnover_up",
    ),
    "gold_magic_formula_ranks": (
        "date", "ticker", "rank", "ranked", "earnings_yield", "return_on_capital",
    ),
    "silver_news": (
        "ticker", "headline", "source", "url", "published_at_ist", "content", "sentiment_label", "sentiment_compound",
    ),
    "silver_fundamentals": (
        "ticker", "period", "revenue", "net_income", "eps", "pe_ratio", "market_cap", "debt_to_equity",
        "pb_ratio", "dividend_yield", "profit_margin", "source",
    ),
    "silver_mutual_funds": ("scheme_code", "scheme_name", "date", "nav"),
    "silver_company_logos": ("ticker", "logo_url"),
    "silver_shareholding": _FILING + (
        "quarter_end", "promoters_pct", "dii_pct", "fii_pct", "public_pct", "mutual_funds_pct", "government_pct",
        "as_of_date", "insiders_pct", "institutions_pct",  # the US table's own columns
    ),
    "silver_financial_results": _FILING + (
        "period_start", "period_end", "period_type", "consolidated", "total_income", "profit",
        "face_value", "equity", "owners_equity", "total_debt",
    ),
    "silver_company_profile": (
        "ticker", "as_of_date", "_ingested_at", "sector", "industry", "basic_industry",
        "issued_shares", "face_value", "market_cap", "source",
    ),
    "silver_fund_nav_cache": ("scheme_code", "date", "nav", "source", "fetched_at", "_ingested_at"),
    "silver_fx_rates": ("rate_date", "base", "quote", "rate"),
    "operations_stocks": ("ticker", "indexes"),
    "bronze_instruments": ("source", "code", "kind", "symbol", "name", "isin", "isin_alt", "_ingested_at"),
}

T = TypeVar("T")


@dataclass
class _Cached:
    table: DeltaTable | None
    version: tuple[int, str] | None  # with the table's id, as a table made anew counts from 0 again; None: no table
    checked_at: float
    path: Path


@dataclass(frozen=True)
class _Memo:
    token: Hashable
    value: Any
    again: Callable[["Warehouse"], Any] | None = None  # builds it from another warehouse's tables


@dataclass(frozen=True)
class FeatureHistory:
    """Every history row and a reader for full rows on selected raw session dates."""
    rows: pd.DataFrame
    current: Callable[[list], pd.DataFrame]


def release_build_memory() -> None:
    """Return free pages after a large snapshot reduction, before the next scan.

    Arrow owns the decoder buffers. On glibc, NumPy/pandas also leave large
    free arenas behind after their temporary arrays go out of scope.
    """
    pa.default_memory_pool().release_unused()
    if sys.platform == "linux":
        trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
        if trim is not None:
            trim(ctypes.c_size_t(0))


class Warehouse:
    """Caches Delta snapshots and the dashboard values built from them.

    The Delta log is consulted at most once per ``recheck_s`` seconds per table. Values derived
    from the tables (``derived``, ``memo``) are cached beside them, one entry per name, and rebuilt
    when what they were built from changes. A cached value is shared by every caller: treat it as
    immutable.

    While it is held (``hold``), it stays on the versions it has. ``successor`` is the same warehouse on
    the newest ones, to be prepared while visitors still use this one (jobrunner.page_data).
    """

    def __init__(
        self,
        root: Path,
        market: Market = IN,
        recheck_s: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.root = Path(root)
        self.market = market
        self.recheck_s = recheck_s
        self._clock = clock
        self._pinned = False
        self._held_until = float("-inf")
        self._datasets: dict[str, Dataset] = {}  # of a pinned view, whose files can't change
        self._cache: dict[str, _Cached] = {}
        self._memos: dict[Hashable, _Memo] = {}
        self._lock = threading.Lock()
        self._build_locks: dict[Hashable, threading.Lock] = {}
        self._table_locks = {key: threading.Lock() for key in TABLES}

    def pin(self, keys: tuple[str, ...]) -> "Warehouse":
        """A read-only view that never rechecks its tables, even during a long request."""
        view = Warehouse(self.root, self.market)
        view._cache = {key: self._entry(key) for key in keys}
        view._pinned = True
        return view

    def hold(self, seconds: float) -> None:
        """Don't look for newer versions of the tables in use. It ends by itself, so a holder that stops can't freeze them."""
        self._held_until = self._clock() + seconds

    def release(self) -> None:
        self._held_until = float("-inf")

    def remembers(self, name: str) -> bool:
        """Whether a value of this name was asked for since the start."""
        return any(name in (key, key[-1] if isinstance(key, tuple) else None) for key in list(self._memos))

    def successor(self) -> "Warehouse | None":
        """A warehouse on the newest versions of the tables in use, or None if they are the same.

        It starts with this one's values. Those of changed tables are built again when they are asked for, or
        by ``rebuild``; this warehouse keeps its own.
        """
        old = dict(self._cache)
        new = {key: self._newest(key, entry, self._clock()) for key, entry in old.items()}
        if all(new[key].version == entry.version for key, entry in old.items()):
            return None
        after = Warehouse(self.root, self.market, self.recheck_s, self._clock)
        after._cache, after._memos = new, dict(self._memos)
        return after

    def adopt(self, before: "Warehouse") -> None:
        """Take over what visitors had ``before`` build since this successor was made."""
        for key, entry in list(before._cache.items()):
            self._cache.setdefault(key, entry)
        for name, memo in list(before._memos.items()):
            self._memos.setdefault(name, memo)

    def rebuild(self) -> None:
        """Bring every value made by ``derived`` up to date."""
        for memo in list(self._memos.values()):
            if memo.again is not None:
                memo.again(self)

    def _dataset(self, key: str, table: DeltaTable) -> Dataset:
        # Use native local streams for bounded reads without crossing the Python
        # filesystem bridge on every buffer refill. Delta still selects fragments.
        dataset = self._datasets.get(key)
        if dataset is None:
            root = self.root / (self.market.db_prefix + TABLES[key])
            fs = SubTreeFileSystem(root.resolve().as_posix(), LocalFileSystem())
            dataset = table.to_pyarrow_dataset(filesystem=fs)
            if self._pinned:  # listing a table of many files takes longer than reading a page of it
                self._datasets[key] = dataset
        return dataset

    @staticmethod
    def _fragments(dataset: Dataset, predicate: Expression | None = None) -> Iterator[ParquetFileFragment]:
        """The files that can hold matching rows. Copies, so a kept dataset never collects the metadata of files read."""
        for fragment in dataset.get_fragments(filter=predicate):
            yield dataset.format.make_fragment(fragment.path, fragment.filesystem, fragment.partition_expression)

    def rows(self, key: str, columns: tuple[str, ...], filters: list[tuple] | Expression) -> pd.DataFrame:
        """Project matching rows of this version. Predicates use Arrow's typed DNF format."""
        entry = self._entry(key)
        if entry.table is None:
            return pd.DataFrame()
        dataset = self._dataset(key, entry.table)
        projection = [c for c in columns if c in dataset.schema.names]
        predicate = filters
        if not isinstance(filters, Expression):
            predicate = filters_to_expression(filters) if filters else None
        # Decode a single row group at a time. Parallel column decoding
        # speeds up the wide guess history without prefetching whole files.
        pieces = []
        for fragment in self._fragments(dataset, predicate):
            for group in fragment.split_by_row_group():
                scanner = group.scanner(schema=dataset.schema, columns=projection, filter=predicate,
                                        batch_size=16384, fragment_scan_options=_STREAM,
                                        fragment_readahead=1, batch_readahead=1,
                                        use_threads=key == "gold_prediction_guesses", **_SCAN_OPTIONS)
                result = scanner.to_table()
                if len(result):
                    pieces.append(result)
                del scanner, result
                # Decoder pages otherwise accumulate across successive scans.
                pa.default_memory_pool().release_unused()
        if not pieces:
            return dataset.schema.empty_table().select(projection).to_pandas()
        return pa.concat_tables(pieces).to_pandas(split_blocks=True, use_threads=False)

    def batches(self, key: str, columns: tuple[str, ...], *, required: tuple[str, ...] = ()) -> Iterator[pd.DataFrame]:
        """Bound conversion to pandas to one batch, in the same order as table()."""
        entry = self._entry(key)
        if entry.table is None:
            return
        dataset = self._dataset(key, entry.table)
        if not set(required).issubset(dataset.schema.names):
            return
        projection = [c for c in columns if c in dataset.schema.names]
        if key == "silver_news":
            # Hundreds of small ticker partitions otherwise each pay for a pandas
            # conversion, timestamp parser and validity masks. Preserve scan order.
            pending = []
            size = rows = 0
            scanner = dataset.scanner(columns=projection, batch_size=4096, fragment_scan_options=_STREAM,
                                      fragment_readahead=1, batch_readahead=1, use_threads=False, **_SCAN_OPTIONS)
            for batch in scanner.to_batches():
                if not len(batch):
                    continue
                pending.append(batch)
                rows += len(batch)
                size += batch.nbytes
                if rows >= 8192 or size >= 4_000_000:
                    yield pa.Table.from_batches(pending).to_pandas(split_blocks=True, use_threads=False)
                    pending.clear()
                    size = rows = 0
            if pending:
                yield pa.Table.from_batches(pending).to_pandas(split_blocks=True, use_threads=False)
            release_build_memory()
            return
        for fragment in self._fragments(dataset):
            # Dataset scanners may decode a whole row group ahead of the
            # consumer. Stream each Delta-selected file directly when its
            # physical schema matches. Let Arrow restore partition columns
            # and resolve schema evolution for all other fragments.
            with ParquetFile(fragment.path, filesystem=dataset.filesystem, pre_buffer=False,
                             buffer_size=256 * 1024) as parquet:
                schema = parquet.schema_arrow
                if all(c in schema.names and schema.field(c).type == dataset.schema.field(c).type
                       for c in projection):
                    batches = parquet.iter_batches(columns=projection, batch_size=16384, use_threads=False)
                else:
                    batches = fragment.to_batches(schema=dataset.schema, columns=projection,
                                                  batch_size=16384, use_threads=False)
                for batch in batches:
                    if len(batch):
                        yield batch.to_pandas(split_blocks=True, use_threads=False)
                    del batch
        release_build_memory()

    def table(self, key: str) -> pd.DataFrame:
        """Return the table as a DataFrame, or an empty frame when it is missing.

        Raises KeyError for a key that is not in ``TABLES``. Every call owns its frame.
        """
        return _read(key, self._entry(key))

    def _entry(self, key: str) -> _Cached:
        """Pin the Delta version, without retaining raw frames alongside derived values."""
        if self._pinned:
            return self._cache[key]
        with self._table_locks[key]:
            now = self._clock()
            entry = self._cache.get(key)
            if entry is not None and (now - entry.checked_at < self.recheck_s or now < self._held_until):
                return entry
            entry = self._cache[key] = self._newest(key, entry, now)
            return entry

    def _newest(self, key: str, entry: _Cached | None, now: float) -> _Cached:
        """The table as it is on disk now; ``entry``'s own table object if the version is the same."""
        path = self.root / (self.market.db_prefix + TABLES[key])
        version: tuple[int, str] | None = None
        table: DeltaTable | None = None
        if DeltaTable.is_deltatable(str(path)):
            table = DeltaTable(str(path))
            version = table.version(), str(table.metadata().id)
        if entry is not None and entry.version == version:
            table = entry.table
        return _Cached(table=table, version=version, checked_at=now, path=path)

    def memo(self, name: Hashable, token: Hashable, build: Callable[[], T],
             again: Callable[["Warehouse"], T] | None = None) -> T:
        """``build()``, cached under ``name`` until it is asked for with a different ``token``.

        A separate lock per name serializes builds and releases waiters even on failure.
        No caller waits for a build under the registry lock or a table lock.
        """
        with self._lock:
            lock = self._build_locks.setdefault(name, threading.Lock())
        with lock:
            hit = self._memos.get(name)
            if hit is not None and hit.token == token:
                return hit.value
            value = build()
            self._memos[name] = _Memo(token=token, value=value, again=again)
            return value

    def versions(self, keys: tuple[str, ...]) -> tuple:
        """The Delta versions of these tables, to use in a ``memo`` token."""
        return tuple(self._entry(key).version for key in keys)

    def derived(
        self, keys: tuple[str, ...], name: str, builder: Callable[..., T], extra: Hashable = (),
        *, feature_history: bool = False, versioned: bool = False,
    ) -> T:
        """``builder(*frames)`` over the tables ``keys``, cached until any of their versions (or ``extra``) changes.

        Only the winning builder reads frames. It owns them, and its result is shared.
        The versions in the token are those of the very frames the builder is given.
        With feature_history, the builder gets a FeatureHistory for gold_stock_features. With versioned, it also
        gets the tables' versions as ``versions``, to put in what it builds: a memo of something worked out from
        that value can then use them in its token instead of the value, which would keep an old one alive.
        """
        entries = [self._entry(key) for key in keys]
        versions = tuple(entry.version for entry in entries)
        token = (versions, extra, feature_history)

        def build():
            frames = []
            for key, entry in zip(keys, entries):
                if feature_history and key == "gold_stock_features":
                    frames.append(_feature_history(entry))
                else:
                    frames.append(_read(key, entry))
            return builder(*frames, versions=versions) if versioned else builder(*frames)

        def again(wh: "Warehouse"):
            return wh.derived(keys, name, builder, extra, feature_history=feature_history, versioned=versioned)

        return self.memo((keys, name), token, build, again)


def _feature_history(entry: _Cached) -> FeatureHistory:
    """Bind the second projection to the very same Delta version as the history."""
    def read(dates: list) -> pd.DataFrame:
        return _read("gold_stock_features", entry, dates=dates)

    return FeatureHistory(_read("gold_stock_features", entry, HISTORY), read)


def _read(
    key: str, entry: _Cached, projection: tuple[str, ...] | None = None, dates: list | None = None,
) -> pd.DataFrame:
    if entry.table is None:
        return pd.DataFrame()
    fs = SubTreeFileSystem(entry.path.resolve().as_posix(), LocalFileSystem())
    dataset = entry.table.to_pyarrow_dataset(filesystem=fs)
    columns = [c for c in (projection or COLUMNS[key]) if c in dataset.schema.names]
    # Bound parquet prefetch while scanning the ticker partitions.
    predicate = field("date").isin(dates) if dates is not None else None
    scanner = dataset.scanner(columns=columns, filter=predicate, fragment_readahead=1,
                              batch_readahead=1, use_threads=False, **_SCAN_OPTIONS)
    if key == "gold_stock_features" and dates is None:
        frame = _features(scanner)
    elif key == "bronze_instruments":
        frame = scanner.to_table().to_pandas(types_mapper=pd.ArrowDtype)
    else:
        frame = scanner.to_table().to_pandas(split_blocks=True, use_threads=False)
    if "ticker" in frame:
        frame["ticker"] = frame["ticker"].astype("category")
    return frame


def _features(scanner: Scanner) -> pd.DataFrame:
    """Stream the wide numeric columns into their final arrays, one parquet batch at a time.

    Leave non-string, non-double schema variants to Arrow for normal pandas
    conversion. This avoids holding all Arrow and pandas numeric buffers together.
    """
    schema = scanner.projected_schema
    numeric = [field.name for field in schema if pa.types.is_float64(field.type)]
    strings = [field.name for field in schema if pa.types.is_string(field.type)]
    other = [name for name in schema.names if name not in numeric + strings]
    size = scanner.count_rows()
    arrays = {name: np.empty(size, dtype=np.float64) for name in numeric}
    # Reuse session and symbol strings across ticker partitions on pandas 2.
    text = {name: np.empty(size, dtype=object) for name in strings}
    pool = {}
    chunks = []
    start = 0
    for batch in scanner.to_batches():
        end = start + len(batch)
        for name, values in arrays.items():
            values[start:end] = batch.column(name).to_numpy(zero_copy_only=False)
        for name, values in text.items():
            values[start:end] = [pool.setdefault(v, v) for v in batch.column(name).to_numpy(zero_copy_only=False)]
        if other:
            chunks.append(batch.select(other))
        start = end
    if start != size:
        raise ValueError("Delta snapshot row count changed during scan")
    data = {**text, **arrays}
    if other:
        rest = pa.Table.from_batches(chunks, schema=pa.schema([schema.field(name) for name in other]))
        data.update(rest.to_pandas(split_blocks=True, use_threads=False).items())
    return pd.DataFrame(data, columns=schema.names, copy=False)
