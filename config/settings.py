"""
FinAiMine-Data — Settings & Configuration (Grok Plan v1: India)
"""

import os
import sys
import tempfile
import uuid
from pathlib import Path
from dotenv import load_dotenv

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

MARKET = os.getenv("MARKET", "IN").upper()
CURRENCY = "INR" if MARKET == "IN" else "USD"

# Nifty 50 + Nifty 50 index. Override with TRACKED_TICKERS in .env.
NIFTY_50_TICKERS = [
    "ADANIENT.NS", "ADANIPORTS.NS", "APOLLOHOSP.NS", "ASIANPAINT.NS", "AXISBANK.NS",
    "BAJAJ-AUTO.NS", "BAJFINANCE.NS", "BAJAJFINSV.NS", "BEL.NS", "BHARTIARTL.NS",
    "BPCL.NS", "BRITANNIA.NS", "CIPLA.NS", "COALINDIA.NS", "DRREDDY.NS",
    "EICHERMOT.NS", "GRASIM.NS", "HCLTECH.NS", "HDFCBANK.NS", "HDFCLIFE.NS",
    "HEROMOTOCO.NS", "HINDALCO.NS", "HINDUNILVR.NS", "ICICIBANK.NS", "INDUSINDBK.NS",
    "INFY.NS", "ITC.NS", "JSWSTEEL.NS", "KOTAKBANK.NS", "LT.NS",
    "M&M.NS", "MARUTI.NS", "NESTLEIND.NS", "NTPC.NS", "ONGC.NS",
    "POWERGRID.NS", "RELIANCE.NS", "SBILIFE.NS", "SBIN.NS", "SHRIRAMFIN.NS",
    "SUNPHARMA.NS", "TATACONSUM.NS", "TATAMOTORS.NS", "TATASTEEL.NS", "TCS.NS",
    "TECHM.NS", "TITAN.NS", "TRENT.NS", "ULTRACEMCO.NS", "WIPRO.NS",
    "^NSEI",
]

default_tickers = ",".join(NIFTY_50_TICKERS)
TRACKED_TICKERS = [
    t.strip().upper()
    for t in os.getenv("TRACKED_TICKERS", default_tickers).split(",")
    if t.strip()
]

# Popular Indian MF scheme codes (AMFI). Override with TRACKED_MF_SCHEMES.
DEFAULT_MF_SCHEMES = "120716,119551,102885,122639,118989,125497,120503,107578"
TRACKED_MF_SCHEMES = [
    c.strip()
    for c in os.getenv("TRACKED_MF_SCHEMES", DEFAULT_MF_SCHEMES).split(",")
    if c.strip()
]

# Optional API keys: empty = that source is skipped. Add them to .env whenever you have them;
# the next run picks them up. Never log their values.
NEWSAPI_KEY = os.getenv("NEWSAPI_KEY", "")
FMP_KEY = os.getenv("FMP_KEY", "")
# Free per-ticker Google News RSS (no key). Set GOOGLE_NEWS_RSS_ENABLED=false to turn it off.
GOOGLE_NEWS_RSS_ENABLED = env_bool("GOOGLE_NEWS_RSS_ENABLED", True)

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
SPARK_SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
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

BRONZE_DIR = DELTA_WAREHOUSE_PATH / "bronze"
SILVER_DIR = DELTA_WAREHOUSE_PATH / "silver"
GOLD_DIR = DELTA_WAREHOUSE_PATH / "gold"
BACKUP_WAREHOUSE_PATH = _env_path("BACKUP_WAREHOUSE_PATH", str(DELTA_WAREHOUSE_PATH / "_backup"))
ARTIFACTS_DIR = _env_path("ARTIFACTS_DIR", str(Path("artifacts") / "models"))
# The config store (NEW_PLAN_06): stocks, funds, backfill years, scoring weights and run state as JSON files.
# /data/config in Docker; the folder is created by config.store on its first write.
CONFIG_STORE_PATH = _env_path("CONFIG_STORE_PATH", "./config_store")

TABLE_PATHS = {
    "bronze_prices": str(BRONZE_DIR / "prices"),
    "bronze_bhavcopy": str(BRONZE_DIR / "bhavcopy"),
    "bronze_news": str(BRONZE_DIR / "news"),
    "bronze_fundamentals": str(BRONZE_DIR / "fundamentals"),
    "bronze_mutual_funds": str(BRONZE_DIR / "mutual_funds"),
    "silver_prices": str(SILVER_DIR / "prices"),
    "silver_news": str(SILVER_DIR / "news"),
    "silver_fundamentals": str(SILVER_DIR / "fundamentals"),
    "silver_mutual_funds": str(SILVER_DIR / "mutual_funds"),
    "gold_stock_features": str(GOLD_DIR / "stock_features"),
    "gold_sentiment_agg": str(GOLD_DIR / "sentiment_agg"),
    "gold_predictions": str(GOLD_DIR / "predictions"),
    "gold_portfolio_summary": str(GOLD_DIR / "portfolio_summary"),
}

BACKUP_TABLE_PATHS = {
    f"backup_{key}": str(BACKUP_WAREHOUSE_PATH / key.split("_", 1)[0] / key.split("_", 1)[1])
    for key in TABLE_PATHS
}

for p in [BRONZE_DIR, SILVER_DIR, GOLD_DIR, ARTIFACTS_DIR]:
    p.mkdir(parents=True, exist_ok=True)

INDEX_TICKERS = {"^NSEI", "^BSESN"}


def new_run_id() -> str:
    return uuid.uuid4().hex[:12]


def is_index_ticker(ticker: str) -> bool:
    return ticker.upper().startswith("^") or ticker.upper() in INDEX_TICKERS


def equity_tickers(tickers=None):
    src = tickers or TRACKED_TICKERS
    return [t for t in src if not is_index_ticker(t)]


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
