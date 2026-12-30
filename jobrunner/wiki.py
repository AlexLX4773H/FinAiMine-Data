"""Reader-facing documentation for the warehouse, workflows and notebooks."""

import json
import re
from collections import defaultdict
from dataclasses import asdict
from functools import lru_cache
from pathlib import Path, PurePosixPath
from urllib.parse import urlencode

from markupsafe import Markup

from workspace.catalog import workspace_paths
from config import settings as cfg
from config.markets import IN
from etl.run_state import bootstrap_tables
from etl.table_ddl import medallion_ddls
from jobrunner import notebooks
from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.jobs import PIPELINE_GROUP, available_jobs, pipeline_steps
from jobrunner.nbrender import markdown_html
from jobrunner.tables import Column, table_schema
from workspace.catalog import LAYERS, layer_of, sql_name

KINDS = {
    "guide": "Guide", "model": "Prediction models", "table": "Tables", "source": "Sources",
    "notebook": "Notebooks", "job": "Jobs", "pipeline": "Pipelines", "schedule": "Schedules",
}

MODEL_PAGES: tuple[tuple[str, str, str], ...] = (
    ("overview", "How to read a prediction",
     "What a prediction means, how to read one guess, the eight horizons, the three active models, and honest limits."),
    ("learning", "How the models learn",
     "Labels, capping extremes, removing usual drift, decision trees, boosting, tree settings, and why models refit from zero."),
    ("pooled-gb", "Market-wide model (pooled-gb)",
     "How pooled-gb v3.0 shares one fit across all non-index stocks, why guesses cluster on one day, and the retired per-stock model."),
    ("stock-gb", "Stock-specific model (stock-gb)",
     "How stock-gb v1.0 fits one small model per stock, adds nine shareholding inputs from 3M, and shrinks long-horizon guesses."),
    ("sector-gb", "Sector peers model (sector-gb)",
     "How sector-gb v1.0 uses leave-one-out peer returns, chooses training groups, and applies the latest sector labels."),
    ("inputs", "Every data point the models use",
     "Data lineage, close versus adjusted close, the market calendar, all 20 shared inputs, model matrix, and unused tables."),
    ("backtesting", "How the models are tested on the past",
     "Expanding walk-forward folds, the purge gap, direction and MAE baselines, overlapping periods, and published results."),
    ("scoring", "How live guesses are scored",
     "Target dates, realised returns, exclusion reasons, repeat runs, leaderboard rules, and where outcomes are stored."),
)
_MODEL_PAGE_SLUGS = frozenset(slug for slug, _, _ in MODEL_PAGES)
_MODEL_PAGES_DIR = Path(__file__).resolve().parent / "wiki_pages" / "prediction_models"
ALLOWED_WIKI_DIAGRAMS = frozenset({
    "overview-flow.svg",
    "decision-tree.svg",
    "boosting-loop.svg",
    "pooled-fit.svg",
    "shareholding-timeline.svg",
    "peer-mean-loo.svg",
    "sector-group-choice.svg",
    "data-lineage.svg",
    "walk-forward-timeline.svg",
    "scoring-flow.svg",
})
_MODEL_LINKS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "overview": (
        ("gold_prediction_guesses", "gold_prediction_outcomes", "gold_prediction_backtests", "gold_predictions"),
        ("train_models", "score_predictions"),
    ),
    "learning": (
        ("gold_stock_features", "gold_prediction_guesses", "gold_prediction_outcomes"),
        ("train_models",),
    ),
    "pooled-gb": (
        ("gold_stock_features", "gold_prediction_guesses", "gold_predictions"),
        ("train_models",),
    ),
    "stock-gb": (
        ("gold_stock_features", "silver_shareholding", "gold_prediction_guesses"),
        ("train_models",),
    ),
    "sector-gb": (
        ("gold_stock_features", "silver_company_profile", "gold_prediction_guesses"),
        ("train_models",),
    ),
    "inputs": (
        ("gold_stock_features", "silver_shareholding", "silver_company_profile"),
        ("train_models",),
    ),
    "backtesting": (
        ("gold_prediction_backtests", "gold_stock_features"),
        ("train_models",),
    ),
    "scoring": (
        ("gold_prediction_guesses", "gold_prediction_outcomes", "gold_prediction_backtests", "gold_predictions"),
        ("score_predictions",),
    ),
}
_DIAGRAM_LINE = re.compile(r"^!\[([^\]]*)\]\(\.\./\.\./static/wiki/([a-z0-9_-]+\.svg)\)$")
_FENCE_LINE = re.compile(r"^\s*(`{3,}|~{3,})")
_TABLE_BLOCK = re.compile(r"<table\b[^>]*>.*?</table>", re.S)

# Each row documents the grain, processing, inputs and primary producer of a table.
TABLE_DOCS = {
    "bronze_prices": (
        "Daily OHLCV and corporate actions per ticker and session",
        "Loads unadjusted bars, adjusted close, dividends and splits. Today's daily price is stored only after 15:45 IST. The ingestion can fill missing Nifty 50 closes from the official NSE index archive.",
        ("source:yahoo_finance", "source:nse_index"), "ingest_prices",
    ),
    "bronze_prices_intraday": (
        "5-minute OHLCV bars per ticker, interval and bar start (partitioned by IST session_date)",
        "Written only through etl/intraday_store.py (deltalake merge with an inter-process lock; newer _ingested_at wins per bar). "
        "A finished session (ingested after 15:45 IST) is loaded once and not fetched again, except once when its first answer was "
        "cut short (a same-evening answer whose last bar starts before 15:00 IST), and after a share split (that evening and once more the next day). "
        "When the market is closed, opening a chart fetches only sessions the table lacks. "
        "Finished live bars flush every 5 minutes even with no further viewer requests. "
        "Index volume is stored as null. No silver copy: read directly with session_date and ticker filters. "
        "Retention drops partitions older than sources.intraday.retention_days (default 365).",
        ("source:yahoo_finance", "table:bronze_prices"), "ingest_intraday",
    ),
    "bronze_bhavcopy": (
        "Official NSE end-of-day trade and delivery figures per symbol, series and session",
        "Keeps NSE price and trade totals plus delivery quantity and percentage. ISINs are stored in bronze.instruments, not here.",
        ("source:nse_bhavcopy",), "ingest_bhavcopy",
    ),
    "bronze_news": (
        "Raw market and company articles linked to tickers",
        "Stores headline, URL, publisher, text when available and publication times in UTC and IST. Rows use a URL key when available and a headline-based key otherwise.",
        ("source:news_feeds", "source:yahoo_finance", "source:newsapi"), "ingest_news",
    ),
    "bronze_fundamentals": (
        "Raw company fundamentals per ticker, reporting period and provider",
        "Includes revenue, net income, earnings per share, valuation multiples, market cap, leverage and dividend yield. "
        "When a company reports its accounts in another currency (such as USD for INFY and HCLTECH), revenue and net income "
        "(and EPS from FMP) are converted to INR using the 12-month average daily exchange rate from Yahoo Finance; "
        "if the currency is unknown or the rate is unavailable or incomplete, those fields are stored as null.",
        ("source:fmp", "source:yahoo_finance"), "ingest_fundamentals",
    ),
    "bronze_mutual_funds": (
        "Raw daily NAV observations per AMFI scheme code",
        "Stores scheme code and name, date and NAV. Ingestion supports latest observations and historical backfill.",
        ("source:amfi",), "ingest_mutual_funds",
    ),
    "bronze_instruments": (
        "Every listed stock, ETF and mutual fund, one row per official list and code",
        "Keeps the exchange symbol or scheme code, name and ISIN from the NSE, BSE and AMFI lists. Use this table whenever you need an ISIN: join tracked tickers in price tables by symbol with source LIKE 'nse_%', and mutual funds by AMFI scheme_code with source = 'amfi'. A list that can't be loaded keeps its rows from the last good load.",
        ("source:instrument_lists",), "ingest_instruments",
    ),
    "silver_prices": (
        "Clean daily equity and index bars per ticker and session",
        "Types prices, deduplicates ticker/date, repairs unadjusted share-split breaks using listed splits "
        "(recording the divisor in split_factor, 1.0 when untouched), computes daily return and price change, "
        "and joins NSE delivery statistics by symbol and date.",
        ("table:bronze_prices", "table:bronze_bhavcopy"), "transform_silver",
    ),
    "silver_news": (
        "Deduplicated ticker headlines with VADER sentiment scores",
        "Normalizes ticker and text fields, keeps one row per ticker and headline, and labels combined headline and article sentiment Bullish, Bearish or Neutral.",
        ("table:bronze_news",), "transform_silver",
    ),
    "silver_fundamentals": (
        "Clean company financial metrics per ticker, reporting period and provider",
        "Types financial metrics, deduplicates snapshots and derives profit margin from net income and revenue. "
        "Currency conversion to INR happens in bronze.fundamentals, and profit margin stays null when revenue or net income is missing or revenue is not positive.",
        ("table:bronze_fundamentals",), "transform_silver",
    ),
    "silver_mutual_funds": (
        "Clean daily NAV history per AMFI scheme",
        "Normalizes scheme and NAV fields, deduplicates per scheme and date, and derives daily NAV change within each scheme.",
        ("table:bronze_mutual_funds",), "transform_silver",
    ),
    "silver_company_logos": (
        "Link to each tracked company's logo or ETF fund house icon, one row per ticker",
        "Looks up Wikidata's logo image first, then the confirmed Wikipedia article's lead image, then a matching logo file used inside that article, and finally the official website icon (from Yahoo Finance, or the fund house site for ETFs). Stores the link and the page it came from, never the image. Stocks without a logo are checked on every run; found ones are rechecked after 30 days. A null link means no confirmed logo.",
        ("source:wikimedia", "source:company_websites", "table:bronze_instruments"), "ingest_logos",
    ),
    "bronze_shareholding": (
        "Raw NSE quarterly shareholding filing rows and XBRL aggregates",
        "Stores promoters, DII, FII, public, mutual fund and government percentages per ticker, quarter_end and filing_id, with publication timestamps and revision status. Typed-member holder rows are never stored.",
        ("source:nse_filings",), "ingest_nse_filings",
    ),
    "silver_shareholding": (
        "Normalized NSE quarterly shareholding history (revisions preserved)",
        "Four-category split: promoters, DIIs, FIIs and residual public (100 - promoters - DII - FII). FII/DII splits come from XBRL documents from Sep 2022 onward; older quarters keep master-list promoters and public. Models join strictly before session date using the first published version of each quarter.",
        ("table:bronze_shareholding",), "ingest_nse_filings",
    ),
    "bronze_financial_results": (
        "Raw NSE quarterly and annual financial results filings",
        "Stores income, profit, EPS, equity, face value and paid-up capital from integrated filing results (Mar 2025 on) and corporate financial results (through Dec 2024). Consolidated first, standalone only when no consolidated filings exist.",
        ("source:nse_filings",), "ingest_nse_filings",
    ),
    "silver_financial_results": (
        "Cleaned NSE quarterly and annual financial results",
        "Standardized revenue (total income), profit (total profit for the period), EPS and balance-sheet equity in rupees, keeping revisions and reporting scope.",
        ("table:bronze_financial_results",), "ingest_nse_filings",
    ),
    "bronze_company_profile": (
        "Raw NSE company classification, share count and valuation snapshots",
        "Stores macro, sector, industry, basic industry, issued shares, face value and market cap per snapshot date.",
        ("source:nse_filings",), "ingest_nse_filings",
    ),
    "silver_company_profile": (
        "Latest and historical NSE company profile snapshots",
        "Provides sector/macro classification for sector-gb and issued shares and face value for stock fundamentals. Note: sector-gb applies today's sector classification across history when older snapshots do not exist.",
        ("table:bronze_company_profile",), "ingest_nse_filings",
    ),
    "bronze_fx_rates": (
        "Daily USD/INR exchange rate observations from Yahoo Finance",
        "Stores one USD/INR close per finished day (rate_date before today in Europe/London) keyed by (rate_date, base, quote). "
        "Invalid rates (null, non-finite, or outside 20 to 300) are dropped and logged, never zero-filled. "
        "USD/INR is stored once per finished day; INR/USD is one divided by it.",
        ("source:yahoo_finance",), "ingest_fx_rates",
    ),
    "silver_fx_rates": (
        "Daily USD/INR exchange rates for currency conversion",
        "Mirrors valid finished USD/INR closes from bronze.fx_rates keyed by (rate_date, base, quote) with no transform step. "
        "If Silver lacks rows Bronze already has, the next run fills them. "
        "USD/INR is stored once per finished day; INR/USD is one divided by it.",
        ("table:bronze_fx_rates",), "ingest_fx_rates",
    ),
    "silver_fund_nav_cache": (
        "On-demand mutual fund NAV cache for the Funds Calculator",
        "Independent of tracked funds and scheduled ingestion. Stores public AMFI scheme NAVs fetched from mfapi.in with bounded timeouts and rate limits; never stores user amounts or account IDs. Written by the web app when someone uses the calculator, not by a job.",
        ("source:mfapi",), None,  # written by the web app on demand, not by a job
    ),
    "gold_sentiment_agg": (
        "Daily article counts and mean sentiment per ticker",
        "Groups scored articles by ticker and publication date in IST when available and counts Bullish, Bearish and Neutral labels.",
        ("table:silver_news",), "transform_gold",
    ),
    "gold_stock_features": (
        "Session-level stock features, indicators and market context per ticker",
        "Combines cleaned OHLCV, moving averages, MACD, Bollinger Bands, RSI, ATR, volatility, delivery spikes, Nifty-relative returns and daily news sentiment.",
        ("table:silver_prices", "table:gold_sentiment_agg"), "transform_gold",
    ),
    "gold_predictions": (
        "Default model's 1D return predictions and per-ticker walk-forward evaluation",
        "Projects the default active model's 1D guesses into the legacy schema: as-of dates, predicted return, "
        "implied close, direction (BULLISH/BEARISH), model version, walk-forward MAE vs zero return, and "
        "direction accuracy vs always-up.",
        ("table:gold_stock_features",), "train_models",
    ),
    "gold_prediction_guesses": (
        "Append-only multi-horizon prediction guesses from every registered model run",
        "Stores guess_id, model_id, model_version, run_id, ticker, as_of_date, horizon (1D through 1Y), "
        "horizon_sessions, issued_at, origin_close, predicted_return, implied_close, direction (UP/DOWN), "
        "train_end_date and estimated target date. Legacy gold_predictions rows are imported once as per-stock-gb. "
        "Active models: Market-wide (pooled-gb v3.0), Stock-specific (stock-gb v1.0), and Sector peers (sector-gb v1.0). "
        "The Market-wide model (pooled-gb) uses both individual share prices and measures shared by the whole market, "
        "so it can give nearly every stock the same direction on a particular day. Adjusting for the usual rise in "
        "prices does not guarantee a mix of up and down guesses in a single run. Stock-specific fits one small model "
        "per stock (>= 250 labelled rows) and adds quarterly promoter/DII/FII shareholding at 3M to 1Y. Sector peers "
        "fits one model per sector group (>= 250 labelled rows) on own, leave-one-out peer and market features, using "
        "today's sector classification across history and no shareholding. Both scale each guess toward zero by how "
        "many separate periods of history stand behind it, which changes its size but never its direction. Missing optional tables never break pooled-gb: "
        "stock-gb runs with NaN shareholding columns when silver.shareholding is absent, and sector-gb is skipped when "
        "silver.company_profile is absent.",
        ("table:gold_stock_features",), "train_models",
    ),
    "gold_prediction_outcomes": (
        "Insert-only scored outcomes for matured prediction guesses",
        "Records the true market-calendar target_date, realized_return from adj_close, right, always_up_right, "
        "abs_error, counted flag and exclusion reason (late, repeat, no_price, price_break). Never modified once written.",
        ("table:gold_prediction_guesses", "table:gold_stock_features"), "score_predictions",
    ),
    "gold_prediction_backtests": (
        "Walk-forward backtest summaries per model, version, run and horizon",
        "Stores tested date range, sample count n, right_pct, always_up_pct, UP/DOWN said and right counts, "
        "MAE, zero-return baseline MAE, and non-overlapping period count. "
        "Because the Market-wide model (pooled-gb) uses measures shared by the whole market, it can give nearly "
        "every stock the same direction on a particular day, and adjusting for the usual rise in prices does not "
        "guarantee a mix of up and down guesses. Direction accuracy measures how often the sign was right. It does "
        "not establish that the model can pick which stocks will perform best. "
        "Published walk-forward tests (73 instruments; always up = saying up every time): "
        "1D 51.2% / 50.0% / 50.1% (always up 50.4%); 2D 49.4% / 49.9% / 49.6% (51.1%); "
        "1W 49.2% / 49.7% / 49.4% (52.7%); 2W 49.6% / 50.1% / 49.6% (53.6%); "
        "1M 48.5% / 50.1% / 50.0% (55.3%); 3M 48.4% / 52.7% / 48.4% (59.0%); "
        "6M 45.2% / 56.8% / 46.5% (65.5%); 1Y 45.1% / 61.0% / 50.0% (72.2%) for pooled-gb / stock-gb / sector-gb. "
        "Only market-wide 1D beat always up, and by under one point; stock-specific and sector models tell stocks apart "
        "(mixed up and down on the same day) and shareholding helped stock-specific for 3M-1Y; long periods overlap so "
        "they rest on few independent cases. The leaderboard's live scores come from real saved guesses and "
        "gold_prediction_outcomes, and its backtest figures come from this table.",
        ("table:gold_stock_features",), "train_models",
    ),
    "gold_portfolio_summary": (
        "Latest feature snapshot and daily-return rank per ticker",
        "Keeps the latest full row per ticker, adds the summary date and ranks by daily return.",
        ("table:gold_stock_features",), "transform_gold",
    ),
}

SOURCES = {
    "yahoo_finance": ("Yahoo Finance", "Yfinance supplies daily prices and corporate actions, news and fallback fundamentals."),
    "nse_index": ("NSE index close archive", "Official NSE index closes supply missing Nifty 50 sessions."),
    "nse_bhavcopy": ("NSE Bhavcopy", "Official NSE daily files supply trade totals and delivery statistics."),
    "news_feeds": ("News RSS feeds", "Economic Times and Moneycontrol feeds supply headlines. Google News ticker feeds can contribute additional articles when enabled."),
    "newsapi": ("NewsAPI", "Adds ticker-related articles when configured and available."),
    "fmp": ("Financial Modeling Prep", "Fundamentals are fetched from FMP when configured and available. The job falls back to yfinance."),
    "instrument_lists": ("NSE, BSE and AMFI lists", "Official lists of shares, trusts, ETFs and mutual fund schemes with their ISINs."),
    "wikimedia": ("Wikidata and Wikipedia", "Supply links to company logos from Wikidata, article lead images, and logo files inside confirmed articles."),
    "company_websites": ("Company and fund house websites", "Fallback source for logo icons when Wikidata and Wikipedia have no confirmed logo. Browsers load these links directly."),
    "amfi": ("AMFI NAVs via mftool", "AMFI supplies current and historical mutual fund NAVs for tracked schemes."),
    "nse_filings": ("NSE corporate filings", "Official NSE shareholding patterns, quarterly and annual financial results, and company profiles (macro, sector, industry, issued shares, face value). One request at a time with pacing, timeouts and retries; permanent missing documents are retried after 30 days; individual holder rows are never stored."),
    "mfapi": ("mfapi.in mutual fund NAV API", "On-demand fallback source for the Funds Calculator when a scheme is not covered by silver.mutual_funds or silver.fund_nav_cache (10 s timeout, one retry, rate-limited)."),
}

API_READERS = {
    "silver_news": "News feed and article sentiment.",
    "silver_fundamentals": "Stock snapshots and stock detail.",
    "silver_mutual_funds": "Fund snapshots, detail and NAV history.",
    "silver_company_logos": "Logos on stock rows and in portfolios.",
    "bronze_instruments": "Matching the holdings of an uploaded file.",
    "bronze_prices_intraday": "Intraday 1/2/5-session charts with live refresh during market hours.",
    "gold_sentiment_agg": "Stock snapshots and stock detail.",
    "gold_stock_features": "Market overview, stock snapshots, stock history and index history.",
    "gold_predictions": "Stock snapshots and stock detail.",
    "gold_prediction_guesses": "Predictions leaderboard, latest guesses, stock guess history and StockDetail forecasts.",
    "gold_prediction_outcomes": "Predictions leaderboard and stock guess history.",
    "gold_prediction_backtests": "Predictions leaderboard backtest comparisons.",
}

REPO_NOTEBOOKS = {
    "00_verify_pyspark_delta.ipynb": (
        "Verify PySpark, Delta Lake and JupyterLab",
        "Creates sample equity data in a scratch Delta table, tests append/version history, and displays the results.",
        (),
    ),
    "04_delta_explorer.ipynb": (
        "Explore Gold tables locally",
        "Uses deltalake to inspect transaction history, portfolio snapshots, stock features, sentiment and predictions.",
        ("gold_stock_features", "gold_sentiment_agg", "gold_predictions", "gold_portfolio_summary"),
    ),
}
GETTING_STARTED = (
    "Getting started",
    "Workspace tutorial for Spark, %%sql catalog queries and parameterized DataFrames.",
    ("silver_prices",),
)

# Match recognized operations and configured table names only. Never serialize code, prose or outputs.
_SQL_TABLE = re.compile(
    r"\b(?P<verb>from|join|(?:insert\s+(?:into|overwrite)|merge\s+into|update|"
    r"delete\s+from|(?:create|replace|drop|alter|truncate)\s+table)(?:\s+if\s+(?:not\s+)?exists)?)"
    r"\s+`?(?P<layer>bronze|silver|gold|backup|operations)`?\s*\.\s*`?(?P<table>[a-z_][a-z0-9_]*)`?",
    re.IGNORECASE,
)
_PY_TABLE = re.compile(
    r"""\b(?:(?P<reader>spark\.table|read_delta_table)|(?P<writer>upsert_delta_table|write_delta_table|saveAsTable))"""
    r"""\s*\([^\n]*?(?:TABLE_PATHS\s*\[\s*)?['"](?P<table>(?:bronze|silver|gold|backup|operations)[._][a-z_][a-z0-9_]*)['"]""",
    re.IGNORECASE,
)
_NOTEBOOK_SCAN_LIMIT = 2 * 1024 * 1024


def _inspect_notebook(path: Path, keys: set[str]) -> tuple[set[str], set[str], str]:
    reads: set[str] = set()
    writes: set[str] = set()
    try:
        with path.open("rb") as stream:
            raw = stream.read(_NOTEBOOK_SCAN_LIMIT + 1)
        if len(raw) > _NOTEBOOK_SCAN_LIMIT:
            return reads, writes, "Static inspection unavailable for large notebooks."
        cells = json.loads(raw)["cells"]
        if not isinstance(cells, list):
            raise ValueError("invalid cells")
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return reads, writes, "Static inspection unavailable for this notebook."
    for cell in cells:
        if not isinstance(cell, dict) or cell.get("cell_type") != "code":
            continue
        source = cell.get("source", "")
        if isinstance(source, list):
            source = "".join(line for line in source if isinstance(line, str))
        if not isinstance(source, str):
            continue
        for match in _SQL_TABLE.finditer(source):
            key = f"{match['layer']}_{match['table']}".lower()
            if key in keys:
                (reads if match["verb"].lower() in {"from", "join"} else writes).add(key)
        for match in _PY_TABLE.finditer(source):
            key = match["table"].lower().replace(".", "_", 1)
            if key in keys:
                (reads if match["reader"] else writes).add(key)
    return reads, writes, "Inferred from explicit table references. Dynamic reads and writes may be absent."


def _schema(path: str, spec) -> tuple[str, list[dict]]:
    if (Path(path) / "_delta_log").is_dir():
        try:
            return "Live Delta schema", [asdict(column) for column in table_schema(path)]
        except Exception:
            status = "Delta schema unavailable"
    else:
        status = "Delta table not created"
    if spec is None:
        return status, []
    return f"Declared schema ({status.lower()})", [
        asdict(Column(name, kind, True, name in spec.partition_by))
        for name, kind in spec.columns
    ]


def _id(kind: str, key: str) -> str:
    return f"{kind}:{key}"


def wiki_href(entry_id: str, **filters: str) -> str:
    return "/wiki?" + urlencode({"entry": entry_id, **{key: value for key, value in filters.items() if value}})


@lru_cache(maxsize=None)
def _read_model_markdown(slug: str) -> str:
    if slug not in _MODEL_PAGE_SLUGS:
        raise ValueError(f"Unknown model wiki page: {slug}")
    return (_MODEL_PAGES_DIR / f"{slug}.md").read_text(encoding="utf-8")


def _render_prose(text: str) -> Markup:
    rendered = str(markdown_html(text))
    wrapped = _TABLE_BLOCK.sub(lambda m: f'<div class="table-scroll">{m.group(0)}</div>', rendered)
    return Markup(wrapped)


def render_wiki_markdown(source: str) -> Markup:
    """Render wiki markdown via nbrender, keeping only fixed local SVG diagram lines."""
    parts: list[Markup] = []
    prose_lines: list[str] = []
    fence_marker: str | None = None

    def flush_prose() -> None:
        if prose_lines:
            parts.append(_render_prose("\n".join(prose_lines)))
            prose_lines.clear()

    for line in source.splitlines():
        fence = _FENCE_LINE.match(line)
        if fence:
            marker = fence.group(1)
            if fence_marker is None:
                fence_marker = marker[0] * len(marker)
            elif marker[0] == fence_marker[0] and len(marker) >= len(fence_marker):
                fence_marker = None
            prose_lines.append(line)
            continue
        if fence_marker is None:
            match = _DIAGRAM_LINE.match(line.strip())
            if match and match.group(2) in ALLOWED_WIKI_DIAGRAMS:
                flush_prose()
                alt, filename = match.group(1), match.group(2)
                parts.append(
                    Markup('<figure class="wiki-figure"><img src="/static/wiki/{}" alt="{}" loading="lazy"></figure>')
                    .format(filename, alt)
                )
                continue
        prose_lines.append(line)
    flush_prose()
    return Markup("\n").join(parts)


def render_model_page(slug: str) -> Markup | None:
    """Return rendered HTML for a registered prediction-model wiki page, or None."""
    if slug not in _MODEL_PAGE_SLUGS:
        return None
    return render_wiki_markdown(_read_model_markdown(slug))


def build_catalog(settings: Settings, db: Db) -> list[dict]:
    entries: dict[str, dict] = {}
    edges: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))

    def add(entry_id: str, title: str, summary: str, details: str = "", **fields) -> None:
        kind, _, key = entry_id.partition(":")
        entries[entry_id] = dict(id=entry_id, key=key, kind=kind, title=title, summary=summary,
                                 details=details, href=wiki_href(entry_id), **fields)

    def link(origin: str, label: str, destination: str) -> None:
        if destination not in edges[origin][label]:
            edges[origin][label].append(destination)

    def flow(upstream: str, downstream: str) -> None:
        link(downstream, "Sources" if upstream.startswith("source:") else "Upstream tables", upstream)
        link(upstream, "Downstream tables", downstream)

    def access(operation: str, reads=(), writes=()) -> None:
        for key in reads:
            link(operation, "Reads tables", _id("table", key))
            link(_id("table", key), "Read by", operation)
        for key in writes:
            link(operation, "Writes tables", _id("table", key))
            link(_id("table", key), "Written by", operation)

    add("guide:warehouse", "Warehouse and data flow",
        "External feeds enter Bronze. Silver standardizes the data. Gold builds features, sentiment, predictions and a portfolio snapshot.",
        "Follow a table to its sources, schema, consumers and the workflows that read or update it. Backup tables are recovery mirrors. "
        "Workflow links describe possible reads and writes. A specific run may skip work based on its parameters or available data. "
        "New installs fetch 10 years of daily stock and fund history (backfill_years in ingestion.json). "
        "ISINs for every NSE/BSE stock, ETF and AMFI fund live in bronze.instruments. "
        "On the Runs page, Refresh sits beside the filters and updates both the list and the status next to the title. "
        "On the Tables page, Preview, Schema, History and CREATE toggle open and closed. "
        "Uploaded user portfolios are not warehouse tables: they are stored encrypted in the workspace SQLite database using a key only the web app holds "
        "(JOBRUNNER_PORTFOLIO_KEY, or JOBRUNNER_SECRET_KEY when that is unset), owned by permanent account IDs and gated by a startup key check and cleanup check. "
        "In the dashboard, tiles on Markets and My Portfolio can be minimised with the arrow at a tile's top right, and each account's choices are remembered. "
        "On My Portfolio, the map lets you choose between \"Price change\" and \"My profit or loss\", which compares what a holding is worth now with the user's own buy price. "
        "The \"Invested\" figure shows what was paid for holdings that have both a price and a known cost; it excludes unpriced holdings and positions with unknown cost (including merged positions where any contributing cost is unknown). "
        "On Predictions, a model picker switches between Market-wide (pooled-gb), Stock-specific (stock-gb) and Sector peers (sector-gb), with retired models listed separately. Latest guesses shows a plain note when at least 90% of 20 or more displayed guesses point the same way. "
        "Stock details include NSE-sourced Shareholding (four-category split: promoters, DIIs, FIIs and residual public = 100 - promoters - DII - FII; first published revision per quarter, strict pre-session date join for models), Fundamentals (TTM EPS, P/E, P/B, ROE, Book value, Face value, Sector P/E as the middle P/E of the profitable tracked companies in the same NSE sector, shown when there are at least three, Dividend yield, Debt to equity, Market cap; missing values stay null, negative earnings produce null P/E), and Financial performance (Quarterly/Yearly total income and total profit, period-over-period change, consolidated first with standalone fallback). "
        "The Funds Calculator offers Past performance (SIP or lump sum, Direct/Regular sibling switch, stamp duty 0.005% from 1 Jul 2020, XIRR for SIP, CAGR for lump sum, exit loads/taxes/IDCW excluded; young funds start at their first NAV) and Expected return (no fund needed; monthly SIP rate = annual/12, start-of-month instalment). "
        "The Train models and predict pipeline (pipeline_models, run_pipeline.py --models-only) runs score_predictions, train_models and qa_checks on stored data with no downloads, and exits non-zero if Gold is unusable or any model that should have run fails. "
        "New tables are created on first write without running destructive create_*_tables jobs. Provider outages (NSE filings or mfapi.in) keep earlier stored data usable and do not stop the full pipeline.")
    for slug, title, summary in MODEL_PAGES:
        add(_id("model", slug), title, summary, "")
    for idx, (slug, _, _) in enumerate(MODEL_PAGES):
        entry_id = _id("model", slug)
        if idx + 1 < len(MODEL_PAGES):
            link(entry_id, "Read next", _id("model", MODEL_PAGES[idx + 1][0]))
        table_keys, job_ids = _MODEL_LINKS[slug]
        for key in table_keys:
            table_id = _id("table", key)
            link(entry_id, "Related tables", table_id)
            link(table_id, "Explained in", entry_id)
        for job_id in job_ids:
            target_id = _id("job", job_id)
            link(entry_id, "Related jobs", target_id)
            link(target_id, "Explained in", entry_id)
    for key, (title, summary) in SOURCES.items():
        add(_id("source", key), title, summary)
        link("guide:warehouse", "External sources", _id("source", key))

    paths = workspace_paths()
    specs = {spec.key: spec for layer in LAYERS for spec in medallion_ddls(layer)}
    for key, path in paths.items():
        entry_id = _id("table", key)
        layer = layer_of(key)
        original = key.removeprefix("backup_")
        schema_status, columns = _schema(path, specs.get(original))
        if layer == "backup":
            title = sql_name(original)
            summary = f"Recovery mirror of {title}"
            details = "The backup job replaces this mirror from the active table. The restore job reads it and aligns columns by name before overwriting active rows."
            flow(_id("table", original), entry_id)
        elif key == "operations_tracking_requests":
            summary = "Tracking requests from the dashboard, one row per account and Yahoo Finance symbol."
            details = ("Data validates symbols via yfinance. Request IDs hide account names; when an account is deleted, "
                       "its rows are re-keyed to random IDs so a recreated same-name account sees none while the anonymous "
                       "request stays in the review queue. Workspace readers can still see requested symbols and timestamps. "
                       "A contributor or admin can enable, reject or hold requests in Tracking requests. Enabling updates "
                       "universe.json for future ingestion. Rejected and on_hold are kept in review_status with a reviewed_at "
                       "time, and enabling clears them. "
                       "Configured status and UTC timestamps reflect the last configuration check. "
                       "Market pipelines do not populate or reset this table.")
            link(entry_id, "Sources", "source:yahoo_finance")
        elif key in TABLE_DOCS:
            summary, details, inputs, producer = TABLE_DOCS[key]
            for source in inputs:
                flow(source, entry_id)
            if producer:
                producer_id = _id("job", producer)
                link(entry_id, "Primary producer", producer_id)
                access(producer_id, [source.split(":", 1)[1] for source in inputs if source.startswith("table:")], [key])
        else:
            summary, details = "Configured Delta table", "The live schema is shown when the Delta log is readable."
        if key in API_READERS:
            details += " Platform uses this table for " + API_READERS[key].lower()
        extra = {}
        if key == "bronze_instruments":
            extra["sql_examples"] = [
                ("Join a tracked NSE stock or ETF to its ISIN:",
                 "SELECT p.ticker, p.date, p.close, i.isin, i.name\n"
                 "FROM silver.prices p\n"
                 "JOIN bronze.instruments i\n"
                 "  ON i.source LIKE 'nse_%' AND i.symbol = p.symbol\n"
                 "WHERE p.ticker = 'RELIANCE.NS'\n"
                 "ORDER BY p.date DESC\n"
                 "LIMIT 10"),
                ("Join mutual fund NAVs to their AMFI ISIN:",
                 "SELECT f.scheme_code, f.date, f.nav, i.isin, i.isin_alt, i.name\n"
                 "FROM silver.mutual_funds f\n"
                 "JOIN bronze.instruments i\n"
                 "  ON i.source = 'amfi' AND i.code = f.scheme_code\n"
                 "ORDER BY f.date DESC\n"
                 "LIMIT 10"),
            ]
        add(entry_id, sql_name(key), summary, details, layer=layer, schema_status=schema_status, columns=columns,
            open_url="/sql?" + urlencode({"q": f"SELECT * FROM {sql_name(key)} LIMIT 100"}), open_label="Open in SQL editor",
            **extra)
        link("guide:warehouse", layer.title() + " tables", entry_id)

    for layer in LAYERS:
        active = [key for key in cfg.TABLE_PATHS if layer_of(key) == layer]
        backups = [f"backup_{key}" for key in active]
        create = _id("job", f"create_{layer}_tables")
        access(create, [*active, *backups], [*active, *backups])
        access(_id("job", f"backup_{layer}_tables"), active, backups)
        access(_id("job", f"restore_{layer}_tables"), backups, active)
    tables = bootstrap_tables(IN)
    access("job:rebuild_state", [spec[0] for spec in tables.values()])
    for source in ("yahoo_finance", "nse_bhavcopy", "news_feeds", "newsapi", "fmp", "amfi"):
        link("job:check_sources", "External sources", _id("source", source))
        link(_id("source", source), "Source checks", "job:check_sources")
    for source, (key, _, _) in tables.items():
        access(_id("job", f"ingest_{source}"), [key])
    access("job:qa_checks", ["silver_prices", "silver_fundamentals", "gold_stock_features", "gold_predictions", "gold_prediction_guesses", "gold_prediction_outcomes"])
    access("job:delta_maintenance", cfg.TABLE_PATHS, cfg.TABLE_PATHS)
    for key, (summary, _, sources, producer) in TABLE_DOCS.items():
        for source in sources:
            if producer and source.startswith("source:"):
                link(_id("job", producer), "External sources", source)
                link(source, "Ingestion jobs", _id("job", producer))

    def workflow(entry_id: str, steps: list[str], *, label: str = "Steps") -> None:
        reads, writes = [], []
        for step in steps:
            if step in entries:
                link(entry_id, label, step)
                link(step, "Used by pipelines" if label == "Steps" else "Schedules", entry_id)
            reads.extend(table.split(":", 1)[1] for table in edges[step]["Reads tables"])
            writes.extend(table.split(":", 1)[1] for table in edges[step]["Writes tables"])
        access(entry_id, reads, writes)

    built_ins = []
    for spec in available_jobs(settings.repo_dir):
        entry_id = _id("job", spec.id)
        is_pipeline = spec.group == PIPELINE_GROUP
        if is_pipeline:
            entry_id = _id("pipeline", spec.id)
            built_ins.append(spec.id)
        details = ""
        if spec.id.startswith("create_"):
            details = "Recreates the active schema. Reads active tables and writes mirrors with backup_before. Reads mirrors and restores active rows with restore_after."
        if spec.id == "delta_maintenance":
            details = "Reads file metadata and compacts or removes physical files while retaining the current logical table contents."
        add(entry_id, spec.title, spec.description, details, group=spec.group, timeout_min=spec.timeout_min,
            open_url=f"/jobs/{spec.id}/notebook", open_label="View job notebook")
    for key in built_ins:
        steps = [spec.id for spec in pipeline_steps(key)]
        workflow(_id("pipeline", key), [_id("job", step) for step in steps])

    for key, (title, summary, reads) in REPO_NOTEBOOKS.items():
        entry_id = _id("notebook", "repo/" + key)
        add(entry_id, title, summary, "Repository notebook", path=f"notebooks/{key}")
        access(entry_id, reads)

    def is_tutorial(rel: str, path: Path) -> bool:
        if rel != notebooks.EXAMPLE_NOTEBOOK.name:
            return False
        example = notebooks.EXAMPLE_NOTEBOOK.read_bytes()
        with path.open("rb") as stream:
            return stream.read(len(example) + 1) == example

    def notebook_entry(rel: str, path: Path | None) -> None:
        entry_id = _id("notebook", rel)
        title = PurePosixPath(rel).stem
        reads, writes, details = set(), set(), "Seeded workspace tutorial."
        if path is None or is_tutorial(rel, path):
            title, summary, reads = GETTING_STARTED
        else:
            reads, writes, details = _inspect_notebook(path, set(paths))
            if writes:
                summary = "Notebook with detected warehouse table writes."
            elif reads:
                summary = "Notebook with detected warehouse analysis or queries."
            else:
                summary = "Workspace notebook. Its purpose has not been documented."
        fields = {"path": rel}
        if path is not None:
            fields.update(open_url="/notebooks", open_label="Browse workspace notebooks")
        add(entry_id, title, summary, details, **fields)
        access(entry_id, sorted(reads), sorted(writes))

    for rel in notebooks.list_notebooks(settings.notebooks_dir):
        try:
            notebook_entry(rel, notebooks.resolve_notebook(settings.notebooks_dir, rel))
        except (OSError, notebooks.NotebookPathError):
            continue
    if _id("notebook", notebooks.EXAMPLE_NOTEBOOK.name) not in entries:
        notebook_entry(notebooks.EXAMPLE_NOTEBOOK.name, None)

    for pipeline in db.list_pipelines():
        entry_id = _id("pipeline", str(pipeline.id))
        steps = [_id(step.kind, step.target) for step in db.get_steps(pipeline.id)]
        add(entry_id, pipeline.name, f"Custom pipeline with {len(steps)} configured steps.",
            "Steps run in the configured order. Table access is derived from documented jobs and recognized notebook references.",
            open_url=f"/pipelines/{pipeline.id}", open_label="View pipeline")
        existing = [step if step in entries else step.replace("job:", "pipeline:", 1) for step in steps]
        workflow(entry_id, existing)
        entries[entry_id]["steps"] = [
            {"position": position, "id": step, "title": entries[step]["title"], "href": entries[step]["href"]}
            if step in entries else {"position": position, "title": "Unavailable target"}
            for position, step in enumerate(existing, 1)
        ]

    for schedule in db.list_schedules():
        entry_id = _id("schedule", str(schedule.id))
        state = "Enabled" if schedule.enabled else "Paused"
        add(entry_id, schedule.name, f"{state} schedule for a configured run target.",
            f"Schedule in {settings.tz}.", cron=schedule.cron, enabled=schedule.enabled,
            open_url="/schedules", open_label="View schedules")
        target = schedule.job_id
        if ":" not in target:
            target = _id("pipeline" if target in built_ins else "job", target)
        workflow(entry_id, [target], label="Run target")

    for entry_id, entry in entries.items():
        if entry["kind"] == "table":
            # Follow production data flow to find workflows affected indirectly. Recovery mirrors have
            # their own explicit jobs and don't imply that a normal pipeline touches a backup.
            visited = {entry_id}
            stack = list(edges[entry_id]["Downstream tables"])
            direct = set(edges[entry_id]["Read by"] + edges[entry_id]["Written by"])
            while stack:
                downstream = stack.pop(0)
                if downstream in visited or downstream.startswith("table:backup_"):
                    continue
                visited.add(downstream)
                stack.extend(edges[downstream]["Downstream tables"])
                for operation in edges[downstream]["Read by"] + edges[downstream]["Written by"]:
                    if operation not in direct:
                        link(entry_id, "Indirect downstream workflows", operation)
        links = {
            label: [{key: entries[target][key] for key in ("id", "title", "href")}
                    for target in destinations if target in entries]
            for label, destinations in edges[entry_id].items()
        }
        entry["links"] = {label: destinations for label, destinations in links.items() if destinations}
        text = [entry["title"], entry["summary"], entry["details"]]
        if entry["kind"] == "model":
            text.append(_read_model_markdown(entry["key"]))
        text.extend(entry[key] for key in ("path", "schema_status", "cron") if key in entry)
        if entry.get("sql_examples"):
            text.extend(f"{title}\n{sql}" for title, sql in entry["sql_examples"])
        if entry.get("columns"):
            text.append("Columns: " + ", ".join(f"{col['name']} {col['type']}" for col in entry["columns"]))
        text.extend(label + ": " + ", ".join(link["title"] for link in destinations)
                    for label, destinations in entry["links"].items())
        entry["text"] = "\n".join(part for part in text if part)
    return list(entries.values())
