"""
FinAiMine-Data — Settings & Configuration (Grok Plan v1: India)
"""

import os
import sys
import tempfile
import uuid
from pathlib import Path
from dotenv import load_dotenv

from config.markets import Market, get_market

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

if os.name == "nt":
    # Windows dev machine only: find a local JDK and the bundled winutils.
    if not os.getenv("JAVA_HOME"):
        for jdk_candidate in [
            Path("C:/Program Files/Eclipse Adoptium/jdk-17"),
            Path("C:/Program Files/Java/jdk-17"),
            Path("C:/Program Files/Java/jdk-21"),
        ]:
            if jdk_candidate.exists():
                os.environ["JAVA_HOME"] = str(jdk_candidate)
                break

    hadoop_dir = BASE_DIR / "hadoop"
    if hadoop_dir.exists():
        os.environ["HADOOP_HOME"] = str(hadoop_dir)
        hadoop_bin = str(hadoop_dir / "bin")
        if hadoop_bin not in os.environ.get("PATH", ""):
            os.environ["PATH"] = f"{hadoop_bin}{os.pathsep}{os.environ.get('PATH', '')}"

# Use the interpreter that is running this process (venv-safe).
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def env_bool(name: str, default: bool = False) -> bool:
    """True for 1 / true / yes (any case); default when unset or empty."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes"}


def _env_path(name: str, default: str) -> Path:
    """An absolute path, or one relative to the repo root."""
    raw = os.getenv(name, default)
    if os.path.isabs(raw):
        return Path(raw)
    return (BASE_DIR / raw).resolve()


DELTA_WAREHOUSE_PATH = _env_path("DELTA_WAREHOUSE_PATH", "./delta_warehouse")

MARKET_PROFILE: Market = get_market(os.getenv("MARKET", "").strip() or "IN")
MARKET = MARKET_PROFILE.id
CURRENCY = MARKET_PROFILE.currency

# The stocks, indices and mutual funds to track live in the config store (universe.json; NEW_PLAN_06),
# not here: see config/store.py and config/defaults/.

# Optional API keys: empty = that source is skipped. Add them to .env whenever you have them;
# the next run picks them up. Never log their values.
NEWSAPI_KEY = os.getenv("NEWSAPI_KEY", "")
FMP_KEY = os.getenv("FMP_KEY", "")
SEC_CONTACT_EMAIL = os.getenv("SEC_CONTACT_EMAIL", "").strip()

# Delta engine: "deltalake" (Rust, default; Windows dev) or "spark" (the CasaOS cluster).
DELTA_ENGINE = os.getenv("DELTA_ENGINE", "deltalake").strip().lower() or "deltalake"
if DELTA_ENGINE not in {"deltalake", "spark"}:
    raise ValueError("DELTA_ENGINE must be 'deltalake' or 'spark'")
# True inside the Docker image, where the Delta jars ship in PySpark's jars/ folder.
DELTA_JARS_BAKED = env_bool("DELTA_JARS_BAKED", False)

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "4g")
SPARK_DRIVER_HOST = os.getenv("SPARK_DRIVER_HOST", "127.0.0.1")  # "auto" = this container's IP
SPARK_DRIVER_BIND_ADDRESS = os.getenv("SPARK_DRIVER_BIND_ADDRESS", "127.0.0.1")
SPARK_UI_PORT = int(os.getenv("SPARK_UI_PORT", "4040"))
SPARK_EXECUTOR_MEMORY = os.getenv("SPARK_EXECUTOR_MEMORY", "2g")
SPARK_CORES_MAX = os.getenv("SPARK_CORES_MAX", "")  # "" = not set
SPARK_SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "").strip() or "8")  # Compose passes "" when unset
SPARK_EVENT_LOG_DIR = os.getenv("SPARK_EVENT_LOG_DIR", "")  # "" = event logs off

# Who is starting Spark (NEW_PLAN_04): "job" = pipeline jobs, on SPARK_MASTER (the cluster in Docker);
# "interactive" = notebooks and the SQL editor, always local[N] with their own small budget, so they never
# take the cluster's one executor away from a job (or wait behind one).
FINAIMINE_SPARK_ROLE = os.getenv("FINAIMINE_SPARK_ROLE", "job").strip().lower() or "job"
if FINAIMINE_SPARK_ROLE not in {"job", "interactive"}:
    raise ValueError("FINAIMINE_SPARK_ROLE must be 'job' or 'interactive'")
INTERACTIVE_SPARK_CORES = os.getenv("INTERACTIVE_SPARK_CORES", "").strip() or "2"
INTERACTIVE_SPARK_MEMORY = os.getenv("INTERACTIVE_SPARK_MEMORY", "").strip() or "2g"
if FINAIMINE_SPARK_ROLE == "interactive":
    SPARK_MASTER = f"local[{INTERACTIVE_SPARK_CORES}]"
    SPARK_DRIVER_MEMORY = INTERACTIVE_SPARK_MEMORY
    SPARK_UI_PORT = int(os.getenv("INTERACTIVE_SPARK_UI_PORT", "").strip() or "4041")
# Where Spark keeps CREATE DATABASE folders. Interactive sessions use a scratch folder, so registering
# bronze/silver/gold never leaves *.db folders in the real warehouse.
_DEFAULT_SQL_WAREHOUSE = (str(Path(tempfile.gettempdir()) / "finaimine-spark-warehouse")
                          if FINAIMINE_SPARK_ROLE == "interactive" else str(DELTA_WAREHOUSE_PATH))
SPARK_SQL_WAREHOUSE_DIR = os.getenv("SPARK_SQL_WAREHOUSE_DIR", "").strip() or _DEFAULT_SQL_WAREHOUSE

BACKUP_WAREHOUSE_PATH = _env_path("BACKUP_WAREHOUSE_PATH", str(DELTA_WAREHOUSE_PATH / "_backup"))
# India's trained models are directly in ARTIFACTS_DIR, every other country's in its own folder below it.
ARTIFACTS_DIR = _env_path("ARTIFACTS_DIR", str(Path("artifacts") / "models")) / MARKET_PROFILE.config_subdir
# The config store (NEW_PLAN_06): stocks, funds, backfill years, scoring weights and run state as JSON files.
# /data/config in Docker; the folder is created by config.store on its first write.
CONFIG_STORE_PATH = _env_path("CONFIG_STORE_PATH", "./config_store")

_TABLE_KEYS = (
    "bronze_prices",
    "bronze_prices_intraday",
    "bronze_bhavcopy",
    "bronze_news",
    "bronze_fundamentals",
    "bronze_mutual_funds",
    "bronze_instruments",
    "bronze_shareholding",
    "bronze_financial_results",
    "bronze_company_profile",
    "bronze_fx_rates",
    "bronze_annual_statements",
    "silver_prices",
    "silver_news",
    "silver_fundamentals",
    "silver_mutual_funds",
    "silver_company_logos",
    "silver_shareholding",
    "silver_financial_results",
    "silver_company_profile",
    "silver_fund_nav_cache",
    "silver_fx_rates",
    "gold_stock_features",
    "gold_sentiment_agg",
    "gold_predictions",
    "gold_prediction_guesses",
    "gold_prediction_outcomes",
    "gold_prediction_backtests",
    "gold_portfolio_summary",
    "gold_piotroski_scores",
    "gold_magic_formula_ranks",
    "operations_stocks",
)
_INDIA_ONLY = {"bronze_bhavcopy", "bronze_mutual_funds", "silver_mutual_funds", "silver_fund_nav_cache"}


def _paths_for(market: Market, root: Path, key_prefix: str) -> dict[str, str]:
    paths = {}
    for key in _TABLE_KEYS:
        if market.id != "IN" and key in _INDIA_ONLY:
            continue
        layer, table = key.split("_", 1)
        paths[key_prefix + key] = str(root / (market.db_prefix + layer) / table)
    return paths


def table_paths_for(market: Market) -> dict[str, str]:
    return _paths_for(market, DELTA_WAREHOUSE_PATH, "")


def backup_table_paths_for(market: Market) -> dict[str, str]:
    return _paths_for(market, BACKUP_WAREHOUSE_PATH, "backup_")


def tracking_requests_path(market: Market) -> Path:
    return DELTA_WAREHOUSE_PATH / (market.db_prefix + "operations") / "tracking_requests"


TRACKING_REQUESTS_PATH = tracking_requests_path(MARKET_PROFILE)
TABLE_PATHS = table_paths_for(MARKET_PROFILE)
BACKUP_TABLE_PATHS = backup_table_paths_for(MARKET_PROFILE)
BRONZE_DIR = DELTA_WAREHOUSE_PATH / (MARKET_PROFILE.db_prefix + "bronze")
SILVER_DIR = DELTA_WAREHOUSE_PATH / (MARKET_PROFILE.db_prefix + "silver")
GOLD_DIR = DELTA_WAREHOUSE_PATH / (MARKET_PROFILE.db_prefix + "gold")

for p in [BRONZE_DIR, SILVER_DIR, GOLD_DIR, ARTIFACTS_DIR]:
    p.mkdir(parents=True, exist_ok=True)

INDEX_TICKERS = {"^NSEI", "^BSESN"}


def new_run_id() -> str:
    return uuid.uuid4().hex[:12]


def is_index_ticker(ticker: str) -> bool:
    return ticker.upper().startswith("^") or ticker.upper() in INDEX_TICKERS


def equity_tickers(tickers):
    return [t for t in tickers if not is_index_ticker(t)]


def ticker_to_nse_symbol(ticker: str) -> str:
    t = ticker.upper()
    if t.startswith("^"):
        return t
    return t.replace(".NS", "").replace(".BO", "")


def nse_symbol_to_ticker(symbol: str) -> str:
    s = str(symbol).upper().strip()
    if s.startswith("^") or s.endswith(".NS") or s.endswith(".BO"):
        return s
    return f"{s}.NS"
