"""Reader-facing documentation for the warehouse, workflows and notebooks."""

import re
from collections import defaultdict
from dataclasses import asdict
from functools import lru_cache
from pathlib import Path, PurePosixPath
from urllib.parse import urlencode

from markupsafe import Markup

from workspace.catalog import workspace_paths
from config import settings as cfg
from config.markets import IN, US
from etl.run_state import bootstrap_tables
from etl.table_ddl import medallion_ddls
from jobrunner import notebooks
from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.jobs import US_PREFIX, available_jobs, pipeline_steps
from jobrunner.nbrender import markdown_html
from jobrunner.tables import Column, table_schema
from jobrunner.us_access import UsRules, job_side
from jobrunner.wiki_roles import ROLES_ENTRY, ROLES_SUMMARY, ROLES_TITLE, roles_text
from workspace.catalog import BACKUP_LAYERS, LAYERS, layer_of, market_of, sql_name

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
US_MODEL_PAGES: tuple[tuple[str, str, str], ...] = (
    ("us-overview", "US stocks: how to read a prediction",
     "What a US prediction means, what 0.0% means, the eight horizons, tables, minimums, and honest limits."),
    ("us-models", "US stocks: how the models work",
     "The three active US models, their inputs (no ownership, no delivery), centering, size shrinking, and tree settings."),
    ("us-testing", "US stocks: testing and scoring",
     "Expanding walk-forward tests, survivorship bias, the 30 December 2026 results on 502 stocks, and New York scoring rules."),
)
_US_MODEL_PAGE_SLUGS = frozenset(slug for slug, _, _ in US_MODEL_PAGES)
_ALL_MODEL_PAGE_SLUGS = _MODEL_PAGE_SLUGS | _US_MODEL_PAGE_SLUGS
_US_MODEL_LINKS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "us-overview": (
        ("us_gold_prediction_guesses", "us_gold_prediction_outcomes", "us_gold_prediction_backtests", "us_gold_predictions"),
        ("us_train_models", "us_score_predictions"),
    ),
    "us-models": (
        ("us_gold_stock_features", "us_silver_company_profile", "us_gold_prediction_guesses"),
        ("us_train_models",),
    ),
    "us-testing": (
        ("us_gold_prediction_backtests", "us_gold_prediction_outcomes", "us_gold_stock_features"),
        ("us_train_models", "us_score_predictions"),
    ),
}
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
_STOCK_DETAILS = (
    "Each run replaces the rows from universe.json, including disabled stocks. The dashboard reads map membership "
    "from indexes. An empty list means no match and null means no list has loaded. Each list is checked again after "
    "seven days. Download errors and implausible counts leave its previous list in use. To add an index, add an "
    "Index entry in config/indexes.py with its ID, label, country, source, URL, minimum and maximum counts, and price ticker. "
)
TABLE_DOCS = {
    "operations_stocks": (
        "Tracked Indian stocks and their index memberships",
        _STOCK_DETAILS
        + "Use IN and nifty for an NSE index constituent CSV (nifty50, niftybank), or bse for a BSE Indices JSON list (sensex). "
        "BSE lists cache raw scrip codes and map them on each run through bronze_instruments (NSE row with the same ISIN as .NS, otherwise BSE symbol as .BO); unmapped codes are logged and skipped.",
        ("source:nifty_lists", "source:bse_indices", "table:bronze_instruments", "table:silver_company_profile"), "update_stock_list",
    ),
    "bronze_prices": (
        "Daily OHLCV and corporate actions per ticker and session",
        "Loads unadjusted bars, adjusted close, dividends and splits. Today's daily price is stored only after 15:45 IST. The ingestion can fill missing Nifty 50 closes from the official NSE index archive. "
        "After a dividend Yahoo lowers all earlier adjusted closes. When a stock's stored adj_close no longer agrees with "
        "its closes and dividends, the job asks for the stock's history again and corrects adj_close only. If Yahoo's "
        "answer doesn't agree either, nothing changes and the next run tries again. "
        "If Yahoo answers with a blank close for a day that already has one, the stored row is kept.",
        ("source:yahoo_finance", "source:nse_index"), "ingest_prices",
    ),
    "bronze_prices_intraday": (
        "5-minute OHLCV bars per ticker, interval and bar start (partitioned by IST session_date)",
        "Written only through etl/intraday_store.py (deltalake merge with an inter-process lock; newer _ingested_at wins per bar). "
        "A finished session (ingested after 15:45 IST) is loaded once and not fetched again, except once when its first answer was "
        "cut short (a same-evening answer whose last bar starts before 15:00 IST), and after a share split (that evening and once more the next day). "
        "When the market is closed, opening a chart fetches only sessions the table lacks. "
        "When a batch of two or more tickers is empty, the job checks ^NSEI for the same dates. "
        "If the index has bars, the job continues and retries the missing tickers next run. Otherwise it waits "
        "30, 60 and 120 seconds before successive retries. "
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
    "bronze_annual_statements": (
        "Annual income statement, balance sheet and cash flow lines from Yahoo Finance",
        "Keyed by (ticker, period_end), storing only the lines needed by Piotroski F-score and the Magic Formula "
        "in the currency they were reported in (using Yahoo's statement currency code per period before falling back "
        "to financialCurrency; conflicting codes stay null). Prefers Operating Revenue when Total Revenue is absent, "
        "lease-inclusive long-term and current debt lines, combined cash and short-term investments, and Ordinary Shares "
        "Number. Drops years with neither net income nor total assets, and empty or failed answers never overwrite stored "
        "rows. Follows the fundamentals switch; re-asks a stock when never asked, asked over 7 days ago, or after a split. "
        "Uses at most 4 threads with shared rate-limit pauses.",
        ("source:yahoo_finance", "table:bronze_prices"), "ingest_annual_statements",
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
    "gold_piotroski_scores": (
        "Yearly Piotroski F-score (0 to 9) and all nine checks per ticker and year",
        "Rebuilt in full after transform_gold. Compares year t against t-1 only when the two year ends are 350 to 380 days "
        "apart; otherwise the six comparing checks stay null. score is null unless all nine checks are known (so banks "
        "have no score). known_from is the earliest published_at of that year's result in silver.financial_results, or "
        "year end + 60 days (known_from_estimated = true). Stock rows show the newest score with known_from on or before "
        "as_of and not older than 18 months.",
        ("table:bronze_annual_statements", "table:silver_financial_results"), "build_stock_scores",
    ),
    "gold_magic_formula_ranks": (
        "Point-in-time Greenblatt Magic Formula ranks per ranking day and ticker",
        "Rebuilt in full after transform_gold over today's tracked stocks (so stocks that left the list are missing from "
        "past ranking days). Excludes Financial Services, Power utilities, ETFs, stocks without a known sector, missing "
        "figures (minority interest may be missing), non-positive capital or EV, missing exchange rates for foreign "
        "reporting currencies (average rate for EBIT, year-end rate for balances), and stocks whose shares times latest "
        "close differs from warehouse market cap by more than a factor of 2. Emits the last session of each month and the "
        "latest session whenever at least 10 stocks qualify, each at its close on that day or up to a week before, "
        "using only statements with known_from on or before the day "
        "and not older than 18 months. Ties break by higher earnings yield, then ticker.",
        (
            "table:bronze_annual_statements",
            "table:silver_financial_results",
            "table:gold_stock_features",
            "table:silver_company_profile",
            "table:silver_fundamentals",
            "table:silver_fx_rates",
            "table:operations_stocks",
        ),
        "build_stock_scores",
    ),
}

SOURCES = {
    "nifty_lists": ("Nifty index members", "NSE Indices publishes constituent symbols in ind_nifty50list.csv and ind_niftybanklist.csv at niftyindices.com."),
    "bse_indices": ("BSE index members", "BSE Indices publishes SENSEX scrip codes as JSON at bseindices.com (with Referer header). Codes are mapped via bronze.instruments on each run."),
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
    "gold_piotroski_scores": "Stock list F-score column and stock score history.",
    "gold_magic_formula_ranks": "Stock list Magic rank column and stock score history.",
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

US_TABLE_DOCS = {
    "us_operations_stocks": (
        "Tracked US stocks and their index memberships",
        _STOCK_DETAILS + "Use US and wikipedia for a constituents table. The S&P 500 uses sp500.",
        ("source:us_sp500", "table:us_bronze_instruments", "table:us_silver_company_profile"), "us_update_stock_list",
    ),
    "us_bronze_prices": (
        "Daily OHLCV and corporate actions per US ticker and session",
        "Loads unadjusted bars, adjusted close, dividends, splits and close_source (yfinance when close is present, null otherwise) "
        "from Yahoo Finance in batches of 50 with ^GSPC first (etl/ingest_prices.py). Today's daily price is stored only after 16:15 New York time "
        "(America/New_York, DST-aware). Because Yahoo rescales a stock's full history after a dividend, split or spin-off, any stock with one of those "
        "in its answer is held back while older stored rows are missing from the response: nothing is written until its full history arrives "
        "(clearing only a tiny share, at most max(1, 1%), of old-scale days Yahoo no longer returns). Retries rate limits and handles empty batches "
        "using a ^GSPC probe so missing tickers do not block the rest. No official index archive fallback.",
        ("source:us_yahoo_finance",), "us_ingest_prices",
    ),
    "us_bronze_prices_intraday": (
        "5-minute OHLCV bars per US ticker, interval and bar start (partitioned by New York session_date)",
        "Written only through etl/intraday_store.py (deltalake merge with an inter-process lock; newer _ingested_at wins per bar). "
        "A finished session (ingested strictly after 16:15 New York time) is loaded once and not fetched again, except once when its first answer "
        "was cut short (same-evening answer whose last bar starts before 15:30 New York time), and after a share split (that evening and once more "
        "the next day). Live dashboard refresh runs only while the US market is open (09:30 to 16:00 New York time); nothing is fetched while closed. "
        "Index volume is stored as null. No silver copy: read with session_date and ticker filters. "
        "Retention drops partitions older than sources.intraday.retention_days (default 365). Yahoo only serves the last 60 sessions.",
        ("source:us_yahoo_finance", "table:us_bronze_prices"), "us_ingest_intraday",
    ),
    "us_bronze_news": (
        "Raw US market and company articles linked to tickers",
        "Stores headline, URL, publisher, summary text, publication time in UTC (published_at) and in New York time "
        "(published_at_local, America/New_York, DST-aware) from Yahoo Finance, CNBC and MarketWatch RSS feeds, Google News US search "
        "(while sources.news.google_news_rss is on, as it is by default), and yfinance news fetched with 4 threads (30 s throttle pause, stopping after 3 throttles). "
        "Undated items are dropped so they are not re-inserted on every run. Ambiguous ticker names require explicit ticker forms or the full "
        "legal name, and banks quoted only as analyst sources are skipped when another company is named. Rows key on (ticker, url) when a URL "
        "exists, else (ticker, headline, published_at). External news API keys are not used for US news.",
        ("source:us_news_feeds", "source:us_yahoo_finance"), "us_ingest_news",
    ),
    "us_bronze_fundamentals": (
        "Raw US company fundamentals per ticker, reporting period (TTM) and provider",
        "Loaded solely from Yahoo Finance Ticker.info using 4 threads (etl/ingest_fundamentals.py; no paid or keyed fundamentals API is used for the US). "
        "The same Yahoo answer also populates us_bronze/us_silver company_profile and shareholding, so each stock is requested once. "
        "Missing financialCurrency is never assumed to be USD (a US-listed share may trade in USD and report accounts in another currency); "
        "foreign-currency revenue and net income are converted to USD using the 12-month average daily exchange rate from Yahoo Finance "
        "(at least 200 valid closes), or left null when unavailable. pb_ratio is cleared when below 0.02 or when reporting and quote currencies differ.",
        ("source:us_yahoo_finance",), "us_ingest_fundamentals",
    ),
    "us_bronze_instruments": (
        "Listed US stocks, ADRs, ordinary partnership/trust units and ETFs from Nasdaq Trader symbol lists",
        "Loads nasdaqlisted.txt (source = 'nasdaq_listed') and otherlisted.txt (source = 'nasdaq_other') via etl/ingest_instruments.py. "
        "Drops test issues, warrants, rights, preferred shares, non-ordinary units and debt/notes; replaces dots with hyphens in tickers (for example BRK-B). "
        "Validates the trailing File Creation Time line to catch truncated downloads. Contains no ISINs (isin and isin_alt are always null). "
        "A list that fails or drops below its minimum size keeps its rows from the last good load.",
        ("source:us_nasdaq_lists",), "us_ingest_instruments",
    ),
    "us_bronze_shareholding": (
        "Dated US ownership percentage snapshots per ticker and as_of_date",
        "Stores insiders_pct and institutions_pct from Yahoo Finance Ticker.info (heldPercentInsiders and heldPercentInstitutions multiplied by 100), "
        "keyed by (ticker, as_of_date) in New York time (etl/us_profile.py). Values may exceed 100% because Yahoo figures are never clamped. "
        "No free historical archive exists, so history builds up from the first run. Filled by the same Yahoo call as us_ingest_fundamentals "
        "(or alone via us_ingest_profile). No quarterly holder-category breakdown is available.",
        ("source:us_yahoo_finance",), "us_ingest_fundamentals",
    ),
    "us_bronze_financial_results": (
        "Raw quarterly and yearly US financial results from SEC EDGAR 10-K and 10-Q filings",
        "Reads USD us-gaap values from SEC companyfacts JSON (etl/ingest_sec_filings.py). Revenue is the first of these that a company "
        "reports: its total (Revenues, RevenuesNetOfInterestExpense, RegulatedAndUnregulatedOperatingRevenue), for a bank net interest "
        "income plus noninterest income, for a landlord its rents (OperatingLeaseLeaseIncome) where they are above its other sales, then "
        "sales to customers (RevenueFromContractWithCustomerExcludingAssessedTax or IncludingAssessedTax, SalesRevenueNet). "
        "A yearly total below the sales is ignored if the quarterly reports don't have it, and yearly figures come from yearly reports only. "
        "Hasbro, Republic Services and Ares use their sales to customers where they give them, because their total isn't the revenue they report. "
        "The quarters use the same kind of revenue and profit as their fiscal year (etl/sec_facts.py). "
        "Profit is the owners' share: NetIncomeLoss, else ProfitLoss less minority interests if that explains the profit for common "
        "shareholders, else the profit for common shareholders. "
        "Revenue stays null if none fits (for example Synchrony and APA, whose revenue has no standard tag). "
        "It is the revenue a company reports, so it can differ from Yahoo's, for example for Visa, Philip Morris and Marriott. "
        "A fourth quarter comes from a report that gives the year and all its quarters, if there is one. Otherwise the company's own figure is used "
        "if it adds up with the year, and else it is derived as year minus nine months. A calculated fourth quarter is marked "
        "revision = 'derived'. It uses the figures known on the year's first filing date, unless later reports show that a restatement fits better. "
        "After a restatement (for example a sold division) four quarters can still differ from their year. "
        "Quarters of 16 or 17 weeks (Costco, Kroger, AutoZone, PepsiCo, Domino's) are included; a changeover of four months to another fiscal year isn't. "
        "Fiscal quarters may end on any weekday (not only calendar month ends). Dual share classes sharing one CIK download once. "
        "EPS, equity, debt, paid-up capital and face value remain null. Re-downloads only after a new 10-K or 10-Q; missing filings retry after 7 days. "
        "After a move to a new holding company with a new SEC number, older results come from the former number (FORMER_CIKS, ExxonMobil); "
        "until those can be read, the company is skipped and tried again on the next run. "
        "Stocks without a cik in us/universe.json are skipped while SEC_CONTACT_EMAIL is empty.",
        ("source:us_sec_edgar",), "us_ingest_sec_filings",
    ),
    "us_bronze_company_profile": (
        "US company sector, industry, share count and market cap snapshot from Yahoo Finance",
        "Keyed by ticker (etl/us_profile.py). Stores sector (also copied into macro so model context does not classify operating companies as funds), "
        "industry, issued_shares (preferring impliedSharesOutstanding across all share classes over sharesOutstanding), and market_cap. "
        "Filled by the same Yahoo call as us_ingest_fundamentals (or alone via us_ingest_profile). "
        "basic_industry, face_value, book_value, roe_pct, debt_to_equity, dividend_yield_pct, trailing_eps, trailing_pe and price_to_book remain null.",
        ("source:us_yahoo_finance",), "us_ingest_fundamentals",
    ),
    "us_bronze_fx_rates": (
        "Daily USD/INR exchange rate observations from Yahoo Finance for the US warehouse",
        "Stores one USD/INR close per finished day (rate_date before today in Europe/London) keyed by (rate_date, base, quote) "
        "from USDINR=X (etl/ingest_fx_rates.py). Invalid rates (null, non-finite, or outside 20 to 300) are dropped and never zero-filled. "
        "First run backfills 10 years; later runs fetch a 7-day overlap. Stored separately from India's copy so the two countries share no database. "
        "The reverse rate (INR/USD) is one divided by the stored rate.",
        ("source:us_yahoo_finance",), "us_ingest_fx_rates",
    ),
    "us_bronze_annual_statements": (
        "Annual US income statement, balance sheet and cash flow lines from Yahoo Finance",
        "Keyed by (ticker, period_end) in us_bronze/annual_statements, storing only the lines needed by Piotroski F-score "
        "and the Magic Formula in the currency they were reported in (using Yahoo's per-period statement currency code "
        "before falling back to financialCurrency; conflicting codes stay null). Drops years with neither net income nor "
        "total assets, and empty or failed answers never overwrite stored rows. Follows the fundamentals switch; re-asks "
        "a stock when never asked, asked over 7 days ago, or after a split. Uses at most 4 threads with shared rate-limit pauses.",
        ("source:us_yahoo_finance", "table:us_bronze_prices"), "us_ingest_annual_statements",
    ),
    "us_silver_prices": (
        "Clean daily US equity and index bars per ticker and session",
        "Types OHLCV, deduplicates (ticker, date) keeping latest _ingested_at, repairs unadjusted share-split breaks (divisor recorded in split_factor, "
        "1.0 when untouched; odd_ratios disabled for US), preserves close_source, and computes daily_return and price_change "
        "(etl/transform_silver.py). Contains no delivery columns.",
        ("table:us_bronze_prices",), "us_transform_silver",
    ),
    "us_silver_news": (
        "Deduplicated US ticker headlines with VADER sentiment scores",
        "Normalizes ticker and text, keeps one row per (ticker, headline), and scores combined headline and content with VADER "
        "(Bullish >= 0.05, Bearish <= -0.05, else Neutral; etl/transform_silver.py). Reuses stored scores for unchanged articles on later runs. "
        "Keeps published_at_local in New York time.",
        ("table:us_bronze_news",), "us_transform_silver",
    ),
    "us_silver_fundamentals": (
        "Clean US company financial metrics per ticker, period and provider",
        "Types numeric columns, keeps one row per (ticker, period), and derives profit_margin = net_income / revenue * 100 "
        "(null when revenue is missing or not positive; etl/transform_silver.py).",
        ("table:us_bronze_fundamentals",), "us_transform_silver",
    ),
    "us_silver_company_logos": (
        "Link to each tracked US company's logo, one row per ticker",
        "Stores links only, never images (etl/ingest_logos.py). Lookup order: Wikidata item matched by 10-digit SEC CIK (P5531) logo image (P154, "
        "preferring filenames without 'white'), English Wikipedia article lead image, matching logo file inside that article, and finally the "
        "official website icon from Yahoo Finance (apple-touch-icon, SVG, or largest icon >= 48 px, falling back to /apple-touch-icon.png). "
        "Checks Wikipedia matches against the company's official website host. Rechecks found logos after 30 days and missing ones every run. "
        "logo_url in us/universe.json always wins. No ISIN lookup and no fund house sites.",
        ("source:us_wikimedia", "source:us_company_websites", "source:us_yahoo_finance", "table:us_bronze_instruments"), "us_ingest_logos",
    ),
    "us_silver_shareholding": (
        "Dated US ownership percentage snapshots (insiders % and institutions %)",
        "Mirrors us_bronze.shareholding keyed by (ticker, as_of_date) in New York time (etl/us_profile.py). Percentages may exceed 100% and are "
        "never clamped. History builds from the first run only; US prediction models do not read this table.",
        ("table:us_bronze_shareholding",), "us_ingest_fundamentals",
    ),
    "us_silver_financial_results": (
        "Cleaned SEC EDGAR quarterly and yearly US financial results",
        "Converted from us_bronze.financial_results by bronze_to_silver_results (etl/ingest_sec_filings.py). Consolidated USD values, keeping "
        "revision = 'derived' for fourth quarters calculated from year minus nine months, and fiscal quarters ending on any weekday. "
        "Missing EPS, equity, debt and face value remain null.",
        ("table:us_bronze_financial_results",), "us_ingest_sec_filings",
    ),
    "us_silver_company_profile": (
        "US company sector, industry, share count and market cap snapshot",
        "Mirrors us_bronze.company_profile keyed by ticker (etl/us_profile.py). Provides sector and macro classification for sector-gb and "
        "issued_shares for company fundamentals. Today's sector classification is applied across history.",
        ("table:us_bronze_company_profile",), "us_ingest_fundamentals",
    ),
    "us_silver_fx_rates": (
        "Daily USD/INR exchange rates for cross-country conversion in the US warehouse",
        "Mirrors valid finished USD/INR closes from us_bronze.fx_rates keyed by (rate_date, base, quote) with no transform step "
        "(etl/ingest_fx_rates.py). If Silver lacks rows Bronze already has, the next run fills them. INR/USD is one divided by the stored rate.",
        ("table:us_bronze_fx_rates",), "us_ingest_fx_rates",
    ),
    "us_gold_sentiment_agg": (
        "Daily US article counts and mean sentiment per ticker",
        "Groups scored articles from us_silver.news by ticker and New York calendar date derived from published_at_local (DST-aware; "
        "etl/transform_gold.py), counting Bullish, Bearish and Neutral labels and rounding avg_sentiment to 3 decimals.",
        ("table:us_silver_news",), "us_transform_gold",
    ),
    "us_gold_stock_features": (
        "Session-level US stock features, indicators and market context per ticker",
        "Combines cleaned OHLCV, SMA 20/50/200, EMA 12/26, MACD, Bollinger Bands, RSI 14, ATR 14, 52-week range, 20-day volatility, "
        "S&P 500 (^GSPC) relative returns, and daily news sentiment (etl/transform_gold.py). The legacy column name nifty_return holds "
        "the S&P 500 daily return in this table. Contains no delivery columns.",
        ("table:us_silver_prices", "table:us_gold_sentiment_agg"), "us_transform_gold",
    ),
    "us_gold_predictions": (
        "Default US model's 1D return predictions and per-ticker walk-forward stats",
        "Projects the default active model's (pooled-gb) 1D guesses into the legacy schema: as-of date, predicted_return, implied_close, "
        "direction (BULLISH/BEARISH), model_version, walk-forward MAE vs zero return, and direction accuracy vs always-up (models/train.py).",
        ("table:us_gold_stock_features",), "us_train_models",
    ),
    "us_gold_prediction_guesses": (
        "Append-only multi-horizon US prediction guesses from every registered model run",
        "Stores guess_id, model_id, model_version, run_id, ticker, as_of_date, horizon (1D through 1Y), horizon_sessions, issued_at, "
        "origin_close, predicted_return, implied_close, direction (UP/DOWN), train_end_date and target_date_est (models/train.py). "
        "Active models: pooled-gb v3.0 (20 shared inputs), stock-gb v1.0 (20 shared inputs only; no ownership, no delivery), and sector-gb v1.0 "
        "(34 inputs using us_silver.company_profile). A guess of 0.0% means no difference from the usual move it is stored and "
        "scored as UP, while the dashboard and the Assistant call it \"No change\"; "
        "in the first training on 30 December 2026, pooled-gb's 1D guess was 0.0% for 454 of 502 stocks.",
        ("table:us_gold_stock_features", "table:us_silver_company_profile"), "us_train_models",
    ),
    "us_gold_prediction_outcomes": (
        "Insert-only scored outcomes for matured US prediction guesses",
        "Evaluates pending guesses against current us_gold.stock_features adj_close on the S&P 500 (^GSPC) market calendar "
        "(etl/score_predictions.py). A session is final strictly after 16:15 New York time. Records target_date, realized_return, right, "
        "always_up_right, abs_error, counted flag and exclusion reason (late if issued at or after 09:30 New York time on the next session, "
        "repeat, no_price after 10 sessions, price_break outside -35% / +50%). Never modified once written.",
        ("table:us_gold_prediction_guesses", "table:us_gold_stock_features"), "us_score_predictions",
    ),
    "us_gold_prediction_backtests": (
        "Walk-forward backtest summaries for US models per version, run and horizon",
        "Stores tested_from, tested_to, sample count n, right_pct, always_up_pct, UP/DOWN said and right counts, MAE, zero-return baseline_mae, "
        "and non-overlapping periods count (models/train.py). Testing today's S&P 500 members on past years flatters results because companies "
        "that dropped out are missing. In the first full US training (30 December 2026, 502 stocks, from 28 December 2021), no model beat "
        "always-up at any horizon.",
        ("table:us_gold_stock_features", "table:us_silver_company_profile"), "us_train_models",
    ),
    "us_gold_portfolio_summary": (
        "Latest US feature snapshot and daily-return rank per ticker",
        "Keeps the latest full row per ticker from us_gold.stock_features, adds summary_date in New York time, and ranks by daily_return "
        "(etl/transform_gold.py). Legacy column nifty_return holds the S&P 500 daily return. Contains no delivery columns.",
        ("table:us_gold_stock_features",), "us_transform_gold",
    ),
    "us_gold_piotroski_scores": (
        "Yearly US Piotroski F-score (0 to 9) and all nine checks per ticker and year",
        "Rebuilt in full after us_transform_gold. Compares year t against t-1 only when the two year ends are 350 to 380 days "
        "apart; otherwise the six comparing checks stay null. score is null unless all nine checks are known (so banks "
        "have no score). known_from is the earliest published_at of that year's result in us_silver.financial_results, or "
        "year end + 90 days (known_from_estimated = true). Stock rows show the newest score with known_from on or before "
        "as_of and not older than 18 months.",
        ("table:us_bronze_annual_statements", "table:us_silver_financial_results"), "us_build_stock_scores",
    ),
    "us_gold_magic_formula_ranks": (
        "Point-in-time US Greenblatt Magic Formula ranks per ranking day and ticker",
        "Rebuilt in full after us_transform_gold over today's tracked US stocks (so stocks that left the list are missing "
        "from past ranking days). Excludes Financial Services, Utilities, ETFs, stocks without a known sector, missing "
        "figures (minority interest may be missing), non-positive capital or EV, missing exchange rates for foreign "
        "reporting currencies (average rate for EBIT, year-end rate for balances), and stocks whose shares times latest "
        "close differs from warehouse market cap by more than a factor of 2. Emits the last session of each month and the "
        "latest session whenever at least 10 stocks qualify, each at its close on that day or up to a week before, "
        "using only statements with known_from on or before the day "
        "and not older than 18 months. Ties break by higher earnings yield, then ticker.",
        (
            "table:us_bronze_annual_statements",
            "table:us_silver_financial_results",
            "table:us_gold_stock_features",
            "table:us_silver_company_profile",
            "table:us_silver_fundamentals",
            "table:us_silver_fx_rates",
            "table:us_operations_stocks",
        ),
        "us_build_stock_scores",
    ),
}

US_SOURCES = {
    "us_sp500": ("S&P 500 members", "Wikipedia's List of S&P 500 companies supplies the symbols. Class shares such as BRK.B are stored as BRK-B."),
    "us_yahoo_finance": (
        "Yahoo Finance (US)",
        "Free, unofficial source via yfinance for daily prices, splits and dividends, 5-minute intraday bars, news, fundamentals, "
        "company profiles, ownership snapshots, daily exchange rates (USDINR=X), and official website URLs for logo lookup. "
        "Rate-limited; jobs batch or run 4 threads with throttle pauses and stop early to preserve already-loaded data.",
    ),
    "us_sec_edgar": (
        "SEC EDGAR",
        "Free public JSON API on data.sec.gov (submissions and companyfacts) and www.sec.gov (company_tickers.json) for 10-K and 10-Q "
        "financial results (etl/sec_client.py, etl/ingest_sec_filings.py). HTTPS only, redirects refused, paced to at most 5 requests per second "
        "(below the SEC limit of 10), and stops for the run on HTTP 403 or 429. SEC_CONTACT_EMAIL is optional, sent only to sec.gov hosts in "
        "the User-Agent header, and never logged. While it is empty, the 503 starting stocks (which already carry a cik in us/universe.json) "
        "still download results; newly added stocks without a cik are skipped because ticker-to-CIK lookup is not attempted.",
    ),
    "us_nasdaq_lists": (
        "Nasdaq Trader symbol lists",
        "Free public files nasdaqlisted.txt and otherlisted.txt on www.nasdaqtrader.com/dynamic/SymDir/ listing US equities, ADRs, "
        "ordinary partnership/trust units and ETFs (etl/ingest_instruments.py). Filters out test issues, warrants, rights, preferreds, "
        "non-ordinary units and notes. Checks the trailing File Creation Time line to catch truncated downloads. Contains no ISINs.",
    ),
    "us_news_feeds": (
        "US news RSS feeds",
        "Free Yahoo Finance S&P 500 RSS, CNBC (top news and finance) and MarketWatch top stories feeds, plus Google News US search "
        "(hl=en-US&gl=US&ceid=US:en, on unless switched off by sources.news.google_news_rss in us/ingestion.json; etl/ingest_news.py).",
    ),
    "us_wikimedia": (
        "Wikidata and Wikipedia (US logos)",
        "Supplies links to US company logos from Wikidata (matched by 10-digit SEC CIK property P5531 for logo image P154), "
        "English Wikipedia lead images, and logo files used inside confirmed articles (etl/ingest_logos.py). "
        "One polite request at a time with pacing and Retry-After handling.",
    ),
    "us_company_websites": (
        "US company websites (logo fallback)",
        "Fallback source for logo icons (apple-touch-icon, SVG, or largest icon >= 48 px, falling back to /apple-touch-icon.png) "
        "from the company's official website listed on Yahoo Finance when Wikidata and Wikipedia have no confirmed logo (etl/ingest_logos.py). "
        "Plain public HTTPS only; browsers load these links directly.",
    ),
}

US_API_READERS = {
    "us_silver_news": "The dashboard shows these headlines and their sentiment in the US news feed.",
    "us_silver_fundamentals": "The dashboard shows these figures in the US stock list and on a stock's page.",
    "us_silver_company_logos": "The dashboard shows these logos beside US stocks.",
    "us_silver_company_profile": "The dashboard shows the sector and works out per-share figures from the issued shares.",
    "us_silver_financial_results": "The dashboard shows these results on a US stock's page and adds up its last four quarters from them.",
    "us_silver_shareholding": "The dashboard shows the newest snapshot on a US stock's page.",
    "us_silver_fx_rates": "The Assistant converts between dollars and rupees with these rates; the dashboard doesn't read them.",
    "us_bronze_prices_intraday": "The dashboard draws its US 1, 2 and 5 session charts from these bars and adds live ones while the market is open.",
    "us_gold_sentiment_agg": "The dashboard shows the sentiment in the US stock list and on a stock's page.",
    "us_gold_stock_features": "The dashboard's US market overview, stock list, stock pages and S&P 500 chart read this table.",
    "us_gold_predictions": "The dashboard shows these guesses in the US stock list and on a stock's page.",
    "us_gold_prediction_guesses": "The dashboard's US Predictions page and stock pages read this table.",
    "us_gold_prediction_outcomes": "The dashboard's US Predictions page and stock pages read this table.",
    "us_gold_prediction_backtests": "The dashboard's US Predictions page compares the models with these results.",
    "us_gold_piotroski_scores": "The dashboard shows the latest F-score in the US stock list and full check history on stock pages.",
    "us_gold_magic_formula_ranks": "The dashboard shows the latest Magic rank in the US stock list and rank history on stock pages.",
}

_US_GUIDE_DETAILS = (
    "US stocks live in separate databases (us_bronze, us_silver, us_gold, us_operations, us_backup), separate config files "
    "(us/universe.json, us/ingestion.json, us/scoring.json), separate run state (us/state/) and history (us/.history/), and separate "
    "us_* jobs, pipelines and schedules. Only Reader+, Writer, Contributor and Admin accounts may see US data; Viewers and Readers see only India. "
    "That rule is fixed in code with no setting to change it. In this workspace it covers tables, SQL, storage folders, jobs, "
    "pipelines, runs and their logs, schedules, notebooks and the wiki: a Reader gets the same answer as for something that "
    "doesn't exist. A pipeline, notebook or run counts as US as soon as one part of it does. "
    "The starting list holds 503 S&P 500 share classes (500 companies; three have two classes) plus the ^GSPC index, stored in a fixed "
    "repository file (config/defaults/us/universe.json) originally built once from Wikipedia (scripts/build_us_universe.py). It does not "
    "follow index changes automatically: add or remove stocks on the US Config page (/config?market=us&tab=universe) or by approving "
    "US Tracking requests (/tracking-requests?market=us). "
    "All US sources are free and require no paid API key. SEC_CONTACT_EMAIL is optional and sent only to sec.gov hosts. "
    "US regular trading hours are 09:30 to 16:00 America/New_York, with daily prices treated as final strictly after 16:15 America/New_York; "
    "daylight saving is handled automatically via ZoneInfo. "
    "First-time setup: run us_backfill (takes hours for 503 stocks and 10 years of history), then run us_pipeline_models "
    "(or us_train_models) to score and train the three US models, and finally switch on the three US schedules on the Schedules page "
    "(they are created switched off: US daily refresh, US daily retrain, US weekly maintenance). "
    "Cross-country conversion uses us_bronze.fx_rates and us_silver.fx_rates, which store one finished day of USD/INR from Yahoo Finance "
    "(USDINR=X). The reverse rate (rupees to dollars) is one divided by the stored rate. A price is converted at the rate of its own date "
    "or the latest earlier date; if that rate is more than 7 days older than the price, nothing is converted and the original currency is shown."
)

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


def entry_market(entry: dict) -> str:
    """Country of a wiki entry: 'in', 'us' or 'both'. One that can't be placed counts as 'us', so it stays hidden."""
    if entry.get("market") in ("in", "us", "both"):
        return entry["market"]
    kind, _, key = str(entry.get("id") or "").partition(":")
    if kind in ("job", "pipeline"):
        return job_side(key) or "us"
    elif kind == "table":
        indian = key in workspace_paths() and market_of(key) == IN
    elif kind == "source":
        indian = key in SOURCES
    elif kind == "model":
        indian = key in _MODEL_PAGE_SLUGS
    else:
        indian = entry.get("id") == "guide:warehouse"
    return "in" if indian else "us"


def wiki_href(entry_id: str, **filters: str) -> str:
    return "/wiki?" + urlencode({"entry": entry_id, **{key: value for key, value in filters.items() if value}})


@lru_cache(maxsize=None)
def _read_model_markdown(slug: str) -> str:
    if slug not in _ALL_MODEL_PAGE_SLUGS:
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
    if slug not in _ALL_MODEL_PAGE_SLUGS:
        return None
    return render_wiki_markdown(_read_model_markdown(slug))


def build_catalog(settings: Settings, db: Db) -> list[dict]:
    entries: dict[str, dict] = {}
    rules = UsRules(db, settings)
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
        "Runs can be searched across job/pipeline/notebook titles, target ids, run ids, triggers and who started them (including a pipeline's name when it ran), updating automatically 300 ms after typing stops (from 2 characters, or when cleared). "
        "Opening a pipeline run (built-in or your own) starts on its jobs table showing which job is running; clicking a started job opens its own log section. "
        "List pages (Jobs, Pipelines, Schedules, Users, Tracking requests, Notebooks, Notebook files, Tables, and Config run state — not Warehouse files or the SQL editor) share a right-aligned search bar in the page head that filters from 2 characters, hides non-matching groups/cards, opens matching folders (restoring them when cleared), and clears with Escape or the × button. "
        "On the SQL editor, Clear History removes everyone's saved queries for the admin and only your own queries for other accounts. "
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
        "New tables are created on first write without running destructive create_*_tables jobs. Provider outages (NSE filings or mfapi.in) keep earlier stored data usable and do not stop the full pipeline.",
        market="in")
    for slug, title, summary in MODEL_PAGES:
        add(_id("model", slug), title, summary, "", market="in")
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
    add("guide:us-warehouse", "US stocks: warehouse and data flow",
        "Free US feeds enter us_bronze. us_silver cleans and scores the data. us_gold builds features, sentiment, a snapshot and return models.",
        _US_GUIDE_DETAILS, market="us")
    add(ROLES_ENTRY, ROLES_TITLE, ROLES_SUMMARY, roles_text(settings), market="both")
    for slug, title, summary in US_MODEL_PAGES:
        add(_id("model", slug), title, summary, "", market="us")
    for idx, (slug, _, _) in enumerate(US_MODEL_PAGES):
        entry_id = _id("model", slug)
        if idx + 1 < len(US_MODEL_PAGES):
            link(entry_id, "Read next", _id("model", US_MODEL_PAGES[idx + 1][0]))
        table_keys, job_ids = _US_MODEL_LINKS[slug]
        for key in table_keys:
            table_id = _id("table", key)
            link(entry_id, "Related tables", table_id)
            link(table_id, "Explained in", entry_id)
        for job_id in job_ids:
            target_id = _id("job", job_id)
            link(entry_id, "Related jobs", target_id)
            link(target_id, "Explained in", entry_id)
    for key, (title, summary) in SOURCES.items():
        add(_id("source", key), title, summary, market="in")
        link("guide:warehouse", "External sources", _id("source", key))
    for key, (title, summary) in US_SOURCES.items():
        add(_id("source", key), title, summary, market="us")
        link("guide:us-warehouse", "External sources", _id("source", key))

    paths = workspace_paths()
    specs = {spec.key: spec for layer in BACKUP_LAYERS for spec in medallion_ddls(layer)}
    for key, path in paths.items():
        entry_id = _id("table", key)
        is_us_table = market_of(key) == US
        layer = layer_of(key)
        base_layer = layer.removeprefix(US_PREFIX)
        original = key.removeprefix("us_backup_") if key.startswith("us_backup_") else key.removeprefix("backup_")
        if key.startswith("us_backup_"):
            original = US_PREFIX + original
        spec_key = original.removeprefix(US_PREFIX)
        schema_status, columns = _schema(path, specs.get(spec_key))
        if base_layer == "backup":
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
        elif key == "us_operations_tracking_requests":
            summary = "US tracking requests from the dashboard, one row per account and Yahoo Finance symbol."
            details = ("Data validates symbols via yfinance. Stored in its own Delta table with the same accounts, secret and SQLite write lock "
                       "as India's tracking table. When an account is deleted, its US rows are re-keyed to random IDs too. "
                       "Only Reader+, Writer, Contributor and Admin accounts may see US requests; a contributor or admin enables, rejects or holds "
                       "them on Tracking requests (?market=us), updating us/universe.json for future US runs. "
                       "US pipelines do not populate or reset this table.")
            link(entry_id, "Sources", "source:us_yahoo_finance")
        elif key in TABLE_DOCS:
            summary, details, inputs, producer = TABLE_DOCS[key]
            for source in inputs:
                flow(source, entry_id)
            if producer:
                producer_id = _id("job", producer)
                link(entry_id, "Primary producer", producer_id)
                access(producer_id, [source.split(":", 1)[1] for source in inputs if source.startswith("table:")], [key])
        elif key in US_TABLE_DOCS:
            summary, details, inputs, producer = US_TABLE_DOCS[key]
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
        elif key in US_API_READERS:
            details += " " + US_API_READERS[key]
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
            market="us" if is_us_table else "in",
            open_url="/sql?" + urlencode({"q": f"SELECT * FROM {sql_name(key)} LIMIT 100"}), open_label="Open in SQL editor",
            **extra)
        if is_us_table:
            link("guide:us-warehouse", base_layer.title() + " tables", entry_id)
        else:
            link("guide:warehouse", layer.title() + " tables", entry_id)

    for layer in BACKUP_LAYERS:
        active = [key for key in cfg.TABLE_PATHS if layer_of(key) == layer]
        backups = [f"backup_{key}" for key in active]
        create = _id("job", f"create_{layer}_tables")
        if layer in LAYERS:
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

    us_tables_all = [US_PREFIX + k for k in cfg.table_paths_for(US)]
    for layer in BACKUP_LAYERS:
        us_active = [key for key in us_tables_all if layer_of(key) == f"us_{layer}"]
        us_backups = [f"us_backup_{key.removeprefix(US_PREFIX)}" for key in us_active]
        if layer in LAYERS:
            access(_id("job", f"us_create_{layer}_tables"), [*us_active, *us_backups], [*us_active, *us_backups])
        access(_id("job", f"us_backup_{layer}_tables"), us_active, us_backups)
        access(_id("job", f"us_restore_{layer}_tables"), us_backups, us_active)
    us_boot = bootstrap_tables(US)
    access("job:us_rebuild_state", [US_PREFIX + spec[0] for spec in us_boot.values()])
    for source in ("us_yahoo_finance", "us_sec_edgar", "us_nasdaq_lists", "us_news_feeds"):
        link("job:us_check_sources", "External sources", _id("source", source))
        link(_id("source", source), "Source checks", "job:us_check_sources")
    for source, (key, _, _) in us_boot.items():
        access(_id("job", f"us_ingest_{source}"), [US_PREFIX + key])
    access("job:us_ingest_profile", [], [
        "us_bronze_company_profile", "us_silver_company_profile", "us_bronze_shareholding", "us_silver_shareholding",
    ])
    link("job:us_ingest_profile", "External sources", "source:us_yahoo_finance")
    link("source:us_yahoo_finance", "Ingestion jobs", "job:us_ingest_profile")
    access("job:us_qa_checks", [
        "us_silver_prices", "us_silver_fundamentals", "us_gold_stock_features",
        "us_gold_predictions", "us_gold_prediction_guesses", "us_gold_prediction_outcomes",
    ])
    us_maintained = [*us_tables_all, "us_operations_tracking_requests"]
    access("job:us_delta_maintenance", us_maintained, us_maintained)
    for key, (_, _, sources, producer) in US_TABLE_DOCS.items():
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
        if spec.is_pipeline:
            entry_id = _id("pipeline", spec.id)
            built_ins.append(spec.id)
        details = ""
        script = spec.id.removeprefix(US_PREFIX)
        if script.startswith("create_"):
            details = "Recreates the active schema. Reads active tables and writes mirrors with backup_before. Reads mirrors and restores active rows with restore_after."
        if script == "delta_maintenance":
            details = "Reads file metadata and compacts or removes physical files while retaining the current logical table contents."
        add(entry_id, spec.title, spec.description, details, group=spec.group, timeout_min=spec.timeout_min,
            market=entry_market({"id": entry_id}), open_url=f"/jobs/{spec.id}/notebook", open_label="View job notebook")
    for key in built_ins:
        steps = [spec.id for spec in pipeline_steps(key)]
        workflow(_id("pipeline", key), [_id("job", step) for step in steps])

    for key, (title, summary, reads) in REPO_NOTEBOOKS.items():
        entry_id = _id("notebook", "repo/" + key)
        nb_market = "us" if any(market_of(r) == US for r in reads) else ("in" if reads else "both")
        add(entry_id, title, summary, "Repository notebook", path=f"notebooks/{key}", market=nb_market)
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
            nb_market = "in"
        else:
            reads, writes, details, nb_market = rules.inspect(path)
            if rules.notebook(rel) == "us":  # its name counts too
                nb_market = "us"
            if writes:
                summary = "Notebook with detected warehouse table writes."
            elif reads:
                summary = "Notebook with detected warehouse analysis or queries."
            else:
                summary = "Workspace notebook. Its purpose has not been documented."
        fields = {"path": rel, "market": nb_market}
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

    custom_mixed: set[str] = set()
    for pipeline in db.list_pipelines():
        entry_id = _id("pipeline", str(pipeline.id))
        steps = [_id(step.kind, step.target) for step in db.get_steps(pipeline.id)]
        existing = [step if step in entries else step.replace("job:", "pipeline:", 1) for step in steps]
        p_market = rules.only(f"pipeline:{pipeline.id}")
        if p_market == "us" and any(step in entries and entry_market(entries[step]) != "us" for step in existing):
            custom_mixed.add(entry_id)
        add(entry_id, pipeline.name, f"Custom pipeline with {len(steps)} configured steps.",
            "Steps run in the configured order. Table access is derived from documented jobs and recognized notebook references.",
            market=p_market, open_url=f"/pipelines/{pipeline.id}", open_label="View pipeline")
        workflow(entry_id, existing)
        entries[entry_id]["steps"] = [
            {"position": position, "id": step, "title": entries[step]["title"], "href": entries[step]["href"]}
            if step in entries else {"position": position, "title": "Unavailable target"}
            for position, step in enumerate(existing, 1)
        ]

    for schedule in db.list_schedules():
        entry_id = _id("schedule", str(schedule.id))
        state = "Enabled" if schedule.enabled else "Paused"
        target = schedule.job_id
        if ":" not in target:
            target = _id("pipeline" if target in built_ins else "job", target)
        s_market = rules.only(schedule.job_id, schedule.params)
        if s_market == "us" and target in entries and entry_market(entries[target]) != "us":
            custom_mixed.add(entry_id)
        add(entry_id, schedule.name, f"{state} schedule for a configured run target.",
            f"Schedule in {settings.tz}.", cron=schedule.cron, enabled=schedule.enabled,
            market=s_market, open_url="/schedules", open_label="View schedules")
        workflow(entry_id, [target], label="Run target")

    # Keep countries strictly separated in links. Only mixed custom pipelines and schedules keep
    # forward links to the Indian/both entries they touch; those entries never link back.
    for entry_id, entry in entries.items():
        if entry["kind"] == "table":
            # Follow production data flow to find workflows affected indirectly. Recovery mirrors have
            # their own explicit jobs and don't imply that a normal pipeline touches a backup.
            visited = {entry_id}
            stack = list(edges[entry_id]["Downstream tables"])
            direct = set(edges[entry_id]["Read by"] + edges[entry_id]["Written by"])
            while stack:
                downstream = stack.pop(0)
                if downstream in visited or downstream.startswith(("table:backup_", "table:us_backup_")):
                    continue
                visited.add(downstream)
                stack.extend(edges[downstream]["Downstream tables"])
                for operation in edges[downstream]["Read by"] + edges[downstream]["Written by"]:
                    if operation not in direct:
                        link(entry_id, "Indirect downstream workflows", operation)
        origin_market = entry["market"]
        links = {}
        for label, destinations in edges[entry_id].items():
            kept = []
            for target in destinations:
                if target not in entries:
                    continue
                dest_market = entries[target]["market"]
                if origin_market in ("in", "both") and dest_market == "us":
                    continue
                if origin_market == "us" and dest_market != "us" and entry_id not in custom_mixed:
                    continue
                kept.append({key: entries[target][key] for key in ("id", "title", "href")})
            if kept:
                links[label] = kept
        entry["links"] = links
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
