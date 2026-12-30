"""
The job catalog and strict parameter validation.

Jobs run as argument lists (never through a shell), wrapped in flock on the shared writer lock.
"""

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from config import store
from config.markets import IN

LOCK_BUSY_EXIT_CODE = 75  # flock --conflict-exit-code: another write job holds the lock
PIPELINE_GROUP = "Pipelines"  # shown on the Pipelines tab, not the Jobs page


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


_PIPELINE = ("python", "run_pipeline.py")

JOBS: Dict[str, JobSpec] = {spec.id: spec for spec in [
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
    JobSpec("ingest_logos", "Ingest", "Company logos (Wikidata, Wikipedia, websites)",
            "A link to each tracked company's logo into silver/company_logos. Looks a stock up again after 30 days, "
            "or on every run if it has no logo yet.",
            ("python", "-m", "etl.ingest_logos"), (), 15),
    JobSpec("transform_silver", "Transform", "Build Silver tables",
            "Clean, type and de-duplicate Bronze; score news sentiment.",
            ("python", "-m", "etl.transform_silver"), (), 30),
    JobSpec("transform_gold", "Transform", "Build Gold tables",
            "Technical features, sentiment aggregates and the portfolio summary.",
            ("python", "-m", "etl.transform_gold"), (), 30),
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
    JobSpec("restore_bronze_tables", "Backup", "Restore Bronze tables",
            "Restore rows from backup.bronze_* back into Bronze tables (column-aligned).",
            ("python", "-m", "etl.restore_tables", "--layer", "bronze"), (), 30),
    JobSpec("restore_silver_tables", "Backup", "Restore Silver tables",
            "Restore rows from backup.silver_* back into Silver tables (column-aligned).",
            ("python", "-m", "etl.restore_tables", "--layer", "silver"), (), 30),
    JobSpec("restore_gold_tables", "Backup", "Restore Gold tables",
            "Restore rows from backup.gold_* back into Gold tables (column-aligned).",
            ("python", "-m", "etl.restore_tables", "--layer", "gold"), (), 30),
]}

# What run_pipeline.py does, in order, as the jobs that do the same work one at a time.
# tests/test_ingest_windows.py runs run_pipeline.py against this list, so the two can't drift apart.
_PIPELINE_STEPS = ("ingest_prices", "ingest_intraday", "ingest_bhavcopy", "ingest_news", "ingest_fundamentals",
                    "ingest_nse_filings", "ingest_mutual_funds",
                    "ingest_instruments", "ingest_logos", "transform_silver", "transform_gold", "score_predictions",
                    "train_models", "qa_checks")

_MODEL_PIPELINE_STEPS = ("score_predictions", "train_models", "qa_checks")


def pipeline_steps(job_id: str) -> List[JobSpec]:
    """The jobs a built-in pipeline goes through, in order. ValueError if job_id isn't one."""
    spec = JOBS.get(job_id)
    if spec is None or spec.group != PIPELINE_GROUP:
        raise ValueError(f"not a built-in pipeline: {job_id}")
    if job_id == "pipeline_models":
        return [JOBS[step] for step in _MODEL_PIPELINE_STEPS]
    trains = "--train" in spec.argv
    return [JOBS[step] for step in _PIPELINE_STEPS if trains or step != "train_models"]


_TICKERS_RE = re.compile(r"^[A-Z0-9&^.\-]{1,20}(,[A-Z0-9&^.\-]{1,20}){0,99}$")
_PERIOD_RE = re.compile(r"^(\d{1,2}(d|mo|y)|max)$")
_REQUIRED = {"reset_state": ("source", "keys")}  # a run without these could only fail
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
            groups.append(JobGroup(spec.group, spec.group.lower(), [], 0, 0))
        run = last.get(spec.id)
        group = groups[-1]
        group.rows.append((spec, run))
        if run is not None and run.status in _RUNNING:
            group.running += 1
        elif run is not None and run.status in _FAILED:
            group.failed += 1
    return groups


VIEWS = ("jobs", "pipelines")


def groups_for_view(view: str, repo_dir: Path, last: Mapping[str, Any]) -> List[JobGroup]:
    """The Jobs page shows every group but Pipelines; the Pipelines tab shows only that group."""
    want_pipelines = view == "pipelines"
    specs = [s for s in available_jobs(repo_dir) if (s.group == PIPELINE_GROUP) == want_pipelines]
    return group_jobs(specs, last)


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
            if value not in store.windowed_sources(market=IN):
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
