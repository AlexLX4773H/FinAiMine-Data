"""
The job catalog (India's jobs, then their US twins) and strict parameter validation.

Jobs run as argument lists (never through a shell), wrapped in flock on the shared writer lock.
"""

import re
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from config import store
from config.markets import MARKETS, MarketId

LOCK_BUSY_EXIT_CODE = 75  # flock --conflict-exit-code: another write job holds the lock
PIPELINE_GROUP = "Pipelines"  # shown on the Pipelines tab, not the Jobs page
SCHEMA_GROUP = "Schema"
US_PREFIX = "us_"  # of a US job's id; its group is India's with "US " in front


@dataclass(frozen=True)
class JobSpec:
    id: str
    group: str
    title: str
    description: str
    argv: Tuple[str, ...]
    params: Tuple[str, ...]
    timeout_min: float
    needs_module: Optional[str] = None
    market: MarketId = "IN"  # the country it works for: the runner sets MARKET from it

    @property
    def is_pipeline(self) -> bool:
        return self.group.removeprefix("US ") == PIPELINE_GROUP

    @property
    def recreates_tables(self) -> bool:
        return self.group.removeprefix("US ") == SCHEMA_GROUP


_PIPELINE = ("python", "run_pipeline.py")

_INDIA_JOBS = (
    JobSpec("pipeline_daily", "Pipelines", "Full pipeline (incremental)",
            "Bronze → Silver → Gold → QA for the tracked tickers; prices continue from each ticker's "
            "last loaded date.",
            _PIPELINE, ("tickers", "skip_news", "period"), 120),
    JobSpec("pipeline_train", "Pipelines", "Full pipeline + train models",
            "The full pipeline, then retrain the return models and append predictions.",
            _PIPELINE + ("--train",), ("tickers", "skip_news"), 180),
    JobSpec("pipeline_models", "Pipelines", "Train models and predict",
            "Score past guesses, train all three models and check the results. Uses stored data.",
            _PIPELINE + ("--models-only",), (), 240),
    JobSpec("backfill_5y", "Pipelines", "Backfill (configured years)",
            "The full pipeline, fetching every stock and fund from backfill_years in ingestion.json.",
            _PIPELINE + ("--backfill",), ("tickers", "skip_news"), 240),
    JobSpec("ingest_prices", "Ingest", "Prices (yfinance)",
            "Daily OHLCV for the tracked tickers into bronze/prices.",
            ("python", "-m", "etl.ingest_prices"), (), 30),
    JobSpec("ingest_intraday", "Ingest", "Intraday prices (5-minute)",
            "5-minute OHLCV bars for the tracked tickers into bronze/prices_intraday (last 60 days, kept up to retention).",
            ("python", "-m", "etl.ingest_intraday"), (), 30),
    JobSpec("ingest_bhavcopy", "Ingest", "Bhavcopy + delivery % (NSE)",
            "Official NSE end-of-day file with delivery % into bronze/bhavcopy.",
            ("python", "-m", "etl.ingest_bhavcopy"), (), 30),
    JobSpec("ingest_news", "Ingest", "News (RSS + yfinance)",
            "Economic Times / Moneycontrol RSS, Google News and yfinance news into bronze/news.",
            ("python", "-m", "etl.ingest_news"), (), 30),
    JobSpec("ingest_fundamentals", "Ingest", "Fundamentals (yfinance)",
            "Revenue, net income, EPS, P/E and more into bronze/fundamentals.",
            ("python", "-m", "etl.ingest_fundamentals"), (), 30),
    JobSpec("ingest_annual_statements", "Ingest", "Annual statements (yfinance)",
            "Annual income statement, balance sheet and cash flow lines into bronze/annual_statements. "
            "Refetches each stock after 7 days or a split.",
            ("python", "-m", "etl.ingest_annual_statements"), (), 30),
    JobSpec("ingest_nse_filings", "Ingest", "NSE filings (shareholding, results, profile)",
            "Shareholding patterns, quarterly and yearly results, and company profiles from NSE.",
            ("python", "-m", "etl.ingest_nse_filings"), (), 30),
    JobSpec("ingest_mutual_funds", "Ingest", "Mutual fund NAVs (mftool)",
            "Latest NAV for the tracked AMFI schemes into bronze/mutual_funds.",
            ("python", "-m", "etl.ingest_mutual_funds"), (), 15),
    JobSpec("ingest_instruments", "Ingest", "Instrument lists (NSE, BSE, AMFI)",
            "Every listed stock, ETF and mutual fund with its ISIN into bronze/instruments. Uploaded holdings are "
            "matched against it.",
            ("python", "-m", "etl.ingest_instruments"), (), 15),
    JobSpec("update_stock_list", "Ingest", "Update stock list",
            "Refresh tracked stocks and check Nifty 50 membership when the last list is over seven days old.",
            ("python", "-m", "etl.update_stock_list"), (), 5),
    JobSpec("ingest_logos", "Ingest", "Company logos (Wikidata, Wikipedia, websites)",
            "A link to each tracked company's logo into silver/company_logos. Looks a stock up again after 30 days, "
            "or on every run if it has no logo yet.",
            ("python", "-m", "etl.ingest_logos"), (), 15),
    JobSpec("ingest_fx_rates", "Ingest", "Exchange rate USD/INR (yfinance)",
            "One US dollar in rupees per finished day into bronze/fx_rates and silver/fx_rates.",
            ("python", "-m", "etl.ingest_fx_rates"), (), 10),
    JobSpec("transform_silver", "Transform", "Build Silver tables",
            "Clean, type and de-duplicate Bronze; score news sentiment.",
            ("python", "-m", "etl.transform_silver"), (), 30),
    JobSpec("transform_gold", "Transform", "Build Gold tables",
            "Technical features, sentiment aggregates and the portfolio summary.",
            ("python", "-m", "etl.transform_gold"), (), 30),
    JobSpec("build_stock_scores", "Transform", "Build stock scores",
            "Piotroski F-score and Magic Formula ranks into gold/piotroski_scores and gold/magic_formula_ranks.",
            ("python", "-m", "etl.build_stock_scores"), (), 15),
    JobSpec("score_predictions", "Model", "Score past predictions",
            "Score matured prediction guesses against current Gold prices (insert-only).",
            ("python", "-m", "etl.score_predictions"), (), 15),
    JobSpec("train_models", "Model", "Train models + predictions",
            "Fit registered multi-horizon return models, backtest, and append guesses.",
            ("python", "-m", "models.train"), (), 120),
    JobSpec("qa_checks", "Checks", "Data quality checks",
            "Duplicate keys, impossible prices, zero-filled values, prediction dates.",
            ("python", "-m", "etl.qa"), (), 10),
    JobSpec("check_sources", "Checks", "Check data sources",
            "Is every data source reachable? API keys show SKIP until they're set.",
            ("python", "-m", "scripts.check_sources"), (), 10, "scripts/check_sources.py"),
    JobSpec("spark_smoke_test", "Checks", "Spark smoke test",
            "Write, MERGE and read back a tiny Delta table through the Spark cluster.",
            ("python", "-m", "scripts.spark_smoke_test"), (), 10, "scripts/spark_smoke_test.py"),
    JobSpec("delta_maintenance", "Maintenance", "Delta maintenance (OPTIMIZE + VACUUM)",
            "Compact small files, then remove files older than 7 days.",
            ("python", "-m", "scripts.delta_maintenance"), (), 60, "scripts/delta_maintenance.py"),
    JobSpec("reset_state", "Maintenance", "Reset last loaded dates",
            "Forget the last loaded date of some stocks or funds; the next run fetches them from the configured "
            "start.", ("python", "-m", "scripts.run_state", "reset"), ("source", "keys"), 5),
    JobSpec("rebuild_state", "Maintenance", "Rebuild run state from tables",
            "Read the first and last date of every stock and fund from the Bronze tables into the run state.",
            ("python", "-m", "scripts.run_state", "rebuild"), ("source",), 30),
    JobSpec("create_bronze_tables", "Schema", "Create Bronze tables (Spark SQL)",
            "Drop and recreate all Bronze Delta tables with their Spark SQL schema.",
            ("python", "-m", "etl.create_bronze_tables"), ("backup_before", "restore_after"), 15),
    JobSpec("create_silver_tables", "Schema", "Create Silver tables (Spark SQL)",
            "Drop and recreate all Silver Delta tables with their Spark SQL schema.",
            ("python", "-m", "etl.create_silver_tables"), ("backup_before", "restore_after"), 15),
    JobSpec("create_gold_tables", "Schema", "Create Gold tables (Spark SQL)",
            "Drop and recreate all Gold Delta tables with their Spark SQL schema.",
            ("python", "-m", "etl.create_gold_tables"), ("backup_before", "restore_after"), 15),
    JobSpec("backup_bronze_tables", "Backup", "Backup Bronze tables",
            "Mirror all Bronze tables into backup.bronze_* Delta tables.",
            ("python", "-m", "etl.backup_tables", "--layer", "bronze"), (), 30),
    JobSpec("backup_silver_tables", "Backup", "Backup Silver tables",
            "Mirror all Silver tables into backup.silver_* Delta tables.",
            ("python", "-m", "etl.backup_tables", "--layer", "silver"), (), 30),
    JobSpec("backup_gold_tables", "Backup", "Backup Gold tables",
            "Mirror all Gold tables into backup.gold_* Delta tables.",
            ("python", "-m", "etl.backup_tables", "--layer", "gold"), (), 30),
    JobSpec("backup_operations_tables", "Backup", "Back up stock list", "Save a copy of the stock list.",
            ("python", "-m", "etl.backup_tables", "--layer", "operations"), (), 30),
    JobSpec("restore_bronze_tables", "Backup", "Restore Bronze tables",
            "Restore rows from backup.bronze_* back into Bronze tables (column-aligned).",
            ("python", "-m", "etl.restore_tables", "--layer", "bronze"), (), 30),
    JobSpec("restore_silver_tables", "Backup", "Restore Silver tables",
            "Restore rows from backup.silver_* back into Silver tables (column-aligned).",
            ("python", "-m", "etl.restore_tables", "--layer", "silver"), (), 30),
    JobSpec("restore_gold_tables", "Backup", "Restore Gold tables",
            "Restore rows from backup.gold_* back into Gold tables (column-aligned).",
            ("python", "-m", "etl.restore_tables", "--layer", "gold"), (), 30),
    JobSpec("restore_operations_tables", "Backup", "Restore stock list", "Restore the stock list from its backup.",
            ("python", "-m", "etl.restore_tables", "--layer", "operations"), (), 30),
)

# The US twin of each Indian job: title, description, minutes (about 500 stocks instead of about 70). Jobs that
# aren't here have no twin: the NSE and AMFI sources, and the Spark smoke test, which tests the cluster.
_US_TWINS: Dict[str, Tuple[str, str, float]] = {
    "pipeline_daily": (
        "US full pipeline (incremental)",
        "Bronze → Silver → Gold → QA for the tracked US tickers; prices continue from each ticker's last loaded date.", 180),
    "pipeline_train": (
        "US full pipeline + train models",
        "The full US pipeline, then retrain the US return models and append predictions.", 240),
    "pipeline_models": (
        "US train models and predict",
        "Score past US guesses, train all three models and check the results. Uses stored data.", 240),
    "backfill_5y": (
        "US backfill (configured years)",
        "The full US pipeline, fetching every stock from backfill_years in the US ingestion.json. The first load "
        "takes hours.", 480),
    "ingest_prices": (
        "US prices (yfinance)", "Daily OHLCV for the tracked US tickers into us_bronze/prices.", 60),
    "ingest_intraday": (
        "US intraday prices (5-minute)",
        "5-minute OHLCV bars for the tracked US tickers into us_bronze/prices_intraday (last 60 days, kept up to "
        "retention).", 60),
    "ingest_news": (
        "US news (RSS + yfinance)",
        "Yahoo Finance, CNBC and MarketWatch RSS, Google News and yfinance news into us_bronze/news.", 60),
    "ingest_fundamentals": (
        "US fundamentals, profiles and ownership (yfinance)",
        "Revenue, net income, EPS, P/E and more into us_bronze/fundamentals. The same answers fill the company "
        "profiles and ownership, so each stock is asked for once.", 60),
    "ingest_annual_statements": (
        "US annual statements (yfinance)",
        "Annual income statement, balance sheet and cash flow lines into us_bronze/annual_statements. "
        "Refetches each stock after 7 days or a split.", 60),
    "update_stock_list": (
        "US update stock list",
        "Refresh tracked US stocks and check S&P 500 membership when the last list is over seven days old.", 5),
    "backup_operations_tables": ("US back up stock list", "Save a copy of the US stock list.", 30),
    "restore_operations_tables": ("US restore stock list", "Restore the US stock list from its backup.", 30),
    "ingest_instruments": (
        "US instrument lists (Nasdaq, NYSE)",
        "Every stock and ETF listed on the US exchanges into us_bronze/instruments, from Nasdaq's symbol lists.", 15),
    "ingest_logos": (
        "US company logos (Wikidata, Wikipedia, websites)",
        "A link to each tracked company's logo into us_silver/company_logos. Looks a stock up again after 30 days, "
        "or on every run if it has no logo yet.", 60),
    "ingest_fx_rates": (
        "US exchange rate USD/INR (yfinance)",
        "One US dollar in rupees per finished day into us_bronze/fx_rates and us_silver/fx_rates.", 10),
    "transform_silver": (
        "US Silver tables", "Clean, type and de-duplicate US Bronze; score the sentiment of new articles.", 60),
    "transform_gold": (
        "US Gold tables", "Technical features, sentiment aggregates and the portfolio summary for the US.", 60),
    "build_stock_scores": (
        "US stock scores",
        "Piotroski F-score and Magic Formula ranks for US stocks into us_gold/piotroski_scores and "
        "us_gold/magic_formula_ranks.", 30),
    "score_predictions": (
        "US score past predictions",
        "Score matured US prediction guesses against current Gold prices (insert-only).", 30),
    "train_models": (
        "US train models + predictions",
        "Fit registered multi-horizon return models on US data, backtest, and append guesses.", 240),
    "qa_checks": (
        "US data quality checks",
        "Duplicate keys, impossible prices, zero-filled values, prediction dates in the US tables.", 30),
    "check_sources": (
        "US check data sources", "Is every US data source reachable: Yahoo, the SEC, Nasdaq's lists and the news feeds?", 10),
    "delta_maintenance": (
        "US Delta maintenance (OPTIMIZE + VACUUM)",
        "Compact small files in every US table, then remove files older than 7 days.", 120),
    "reset_state": (
        "US reset last loaded dates",
        "Forget the last loaded date of some US stocks; the next run fetches them from the configured start.", 5),
    "rebuild_state": (
        "US rebuild run state from tables",
        "Read the first and last date of every US stock from the US Bronze tables into the run state.", 60),
    **{f"create_{layer}_tables": (
        f"US create {layer.title()} tables (Spark SQL)",
        f"Drop and recreate all US {layer.title()} Delta tables with their Spark SQL schema.", 60)
       for layer in ("bronze", "silver", "gold")},
    **{f"backup_{layer}_tables": (
        f"US backup {layer.title()} tables",
        f"Mirror all US {layer.title()} tables into us_backup.{layer}_* Delta tables.", 60)
       for layer in ("bronze", "silver", "gold")},
    **{f"restore_{layer}_tables": (
        f"US restore {layer.title()} tables",
        f"Restore rows from us_backup.{layer}_* back into US {layer.title()} tables (column-aligned).", 60)
       for layer in ("bronze", "silver", "gold")},
}
_US_IDS = {"backfill_5y": "us_backfill"}

# Jobs only the US has, each shown after the job named first.
_US_ONLY = {
    "ingest_fundamentals": (
        JobSpec("us_ingest_profile", "US Ingest", "US company profiles and ownership (yfinance)",
                "Sector, industry, shares and who owns them, into us_bronze and us_silver. The fundamentals job already "
                "does this; run it alone to fill only these tables.",
                ("python", "-m", "etl.us_profile"), (), 60),
        JobSpec("us_ingest_sec_filings", "US Ingest", "US quarterly and yearly results (SEC)",
                "Revenue and profit from the 10-K and 10-Q reports at the SEC. Fetches a company again when "
                "it has filed a new report.",
                ("python", "-m", "etl.ingest_sec_filings"), (), 90),
    ),
}


def _for_us(spec: JobSpec) -> JobSpec:
    return replace(spec, argv=(*spec.argv, "--market", "US"), market="US")


def _us_jobs() -> List[JobSpec]:
    out = []
    for spec in _INDIA_JOBS:
        if spec.id in _US_TWINS:
            title, description, minutes = _US_TWINS[spec.id]
            out.append(_for_us(replace(spec, id=_US_IDS.get(spec.id, US_PREFIX + spec.id), group=f"US {spec.group}",
                                       title=title, description=description, timeout_min=minutes)))
        out.extend(_for_us(extra) for extra in _US_ONLY.get(spec.id, ()))
    return out


JOBS: Dict[str, JobSpec] = {spec.id: spec for spec in (*_INDIA_JOBS, *_us_jobs())}

# What run_pipeline.py does, in order, as the jobs that do the same work one at a time.
# tests/test_ingest_windows.py runs run_pipeline.py against this list, so the two can't drift apart.
_PIPELINE_STEPS = ("ingest_prices", "ingest_intraday", "ingest_bhavcopy", "ingest_news", "ingest_fundamentals",
                    "ingest_annual_statements", "ingest_nse_filings", "ingest_mutual_funds",
                    "ingest_instruments", "update_stock_list", "ingest_logos", "ingest_fx_rates", "transform_silver",
                    "transform_gold", "build_stock_scores", "score_predictions", "train_models", "qa_checks")
# The same for the US (tests/jobrunner/test_us_jobs.py). us_ingest_profile isn't a step: the fundamentals step
# stores the profiles from the same Yahoo answers, and a second step would ask for every stock again.
_US_PIPELINE_STEPS = ("us_ingest_prices", "us_ingest_intraday", "us_ingest_news", "us_ingest_fundamentals",
                      "us_ingest_annual_statements", "us_ingest_sec_filings", "us_ingest_instruments",
                      "us_update_stock_list", "us_ingest_logos", "us_ingest_fx_rates",
                      "us_transform_silver", "us_transform_gold", "us_build_stock_scores", "us_score_predictions",
                      "us_train_models", "us_qa_checks")

_MODEL_PIPELINE_STEPS = ("score_predictions", "train_models", "qa_checks")


def pipeline_steps(job_id: str) -> List[JobSpec]:
    """The jobs a built-in pipeline goes through, in order. ValueError if job_id isn't one."""
    spec = JOBS.get(job_id)
    if spec is None or not spec.is_pipeline:
        raise ValueError(f"not a built-in pipeline: {job_id}")
    is_us = spec.market == "US"
    if "--models-only" in spec.argv:
        return [JOBS[US_PREFIX + step if is_us else step] for step in _MODEL_PIPELINE_STEPS]
    trains = "--train" in spec.argv
    steps = _US_PIPELINE_STEPS if is_us else _PIPELINE_STEPS
    return [JOBS[step] for step in steps if trains or not step.endswith("train_models")]


_TICKERS_RE = re.compile(r"^[A-Z0-9&^.\-]{1,20}(,[A-Z0-9&^.\-]{1,20}){0,99}$")
_PERIOD_RE = re.compile(r"^(\d{1,2}(d|mo|y)|max)$")
# A run without these could only fail.
_REQUIRED = {"reset_state": ("source", "keys"), "us_reset_state": ("source", "keys")}
_TRUE = {"on", "true", "1"}


def available_jobs(repo_dir: Path) -> List[JobSpec]:
    """The catalog, minus jobs whose script isn't present in this checkout."""
    return [j for j in JOBS.values() if not j.needs_module or (Path(repo_dir) / j.needs_module).is_file()]


_RUNNING = ("QUEUED", "RUNNING")
_FAILED = ("FAILED", "TIMED_OUT")


@dataclass
class JobGroup:
    """One folder of jobs, with counts of what its jobs' last runs are doing."""
    name: str
    slug: str
    rows: List[Tuple[JobSpec, Optional[Any]]]  # (spec, last RunRow or None)
    running: int
    failed: int

    @property
    def summary(self) -> str:
        text = f"{len(self.rows)} job{'' if len(self.rows) == 1 else 's'}"
        if self.running:
            text += f" · ⟳ {self.running} running"
        if self.failed:
            text += f" · ✗ {self.failed} failed"
        return text


def group_jobs(specs: Sequence[JobSpec], last: Mapping[str, Any]) -> List[JobGroup]:
    """Folders in catalog order; `last` maps a job id to its last run (anything with .status)."""
    groups: List[JobGroup] = []
    for spec in specs:
        if not groups or groups[-1].name != spec.group:
            groups.append(JobGroup(spec.group, spec.group.lower().replace(" ", "-"), [], 0, 0))
        run = last.get(spec.id)
        group = groups[-1]
        group.rows.append((spec, run))
        if run is not None and run.status in _RUNNING:
            group.running += 1
        elif run is not None and run.status in _FAILED:
            group.failed += 1
    return groups


VIEWS = ("jobs", "pipelines")


def validate_params(job_id: str, params: Mapping[str, str]) -> Dict[str, str]:
    """Normalised params for job_id. Raises ValueError for anything unexpected."""
    spec = JOBS.get(job_id)
    if spec is None:
        raise ValueError(f"unknown job: {job_id}")
    clean: Dict[str, str] = {}
    for key, raw in params.items():
        value = str(raw if raw is not None else "").strip()
        if not value:
            continue
        if key not in spec.params:
            raise ValueError(f"parameter not allowed for {job_id}: {key}")
        if key in ("tickers", "keys"):  # keys (tickers, scheme codes, NSE) follow the tickers rule
            value = re.sub(r"\s*,\s*", ",", value).upper()
            if not _TICKERS_RE.match(value):
                raise ValueError(f"invalid {key}")
        elif key == "source":
            if value not in store.windowed_sources(market=MARKETS[spec.market]):
                raise ValueError("invalid source")
        elif key == "period":
            if not _PERIOD_RE.match(value):
                raise ValueError("invalid period")
        elif key in ("skip_news", "backup_before", "restore_after"):
            if value.lower() not in _TRUE:
                continue
        clean[key] = value
    missing = [key for key in _REQUIRED.get(job_id, ()) if key not in clean]
    if missing:
        raise ValueError(f"{job_id} needs: {', '.join(missing)}")
    return clean


def flock_prefix(lock_path: Path, wait_s: int) -> List[str]:
    """Run the rest of the command while holding the writer lock (wait up to wait_s, then exit 75)."""
    return ["flock", "--wait", str(wait_s), "--conflict-exit-code", str(LOCK_BUSY_EXIT_CODE), str(lock_path)]


def build_argv(job_id: str, params: Mapping[str, str], lock_path: Path, lock_wait_s: int) -> List[str]:
    """The exact argument list for a run (no shell)."""
    clean = validate_params(job_id, params)
    spec = JOBS[job_id]
    flags: List[str] = []
    if "tickers" in clean:
        flags += ["--tickers", clean["tickers"]]
    if "skip_news" in clean:
        flags.append("--skip-news")
    if "period" in clean:
        flags += ["--period", clean["period"]]
    if "backup_before" in clean:
        flags.append("--backup-before")
    if "restore_after" in clean:
        flags.append("--restore-after")
    if "source" in clean:
        flags += ["--source", clean["source"]]
    if "keys" in clean:
        flags += ["--keys", clean["keys"]]
    return [*flock_prefix(lock_path, lock_wait_s), *spec.argv, *flags]
