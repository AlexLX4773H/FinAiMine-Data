"""
FinAiMine-Data — Settings & Configuration (Grok Plan v1: India)
"""

import os
import sys
import uuid
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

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
        os.environ["PATH"] = f"{hadoop_bin};{os.environ.get('PATH', '')}"

# Use the interpreter that is running this process (venv-safe).
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

warehouse_env = os.getenv("DELTA_WAREHOUSE_PATH", "./delta_warehouse")
if os.path.isabs(warehouse_env):
    DELTA_WAREHOUSE_PATH = Path(warehouse_env)
else:
    DELTA_WAREHOUSE_PATH = (BASE_DIR / warehouse_env).resolve()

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

NEWSAPI_KEY = os.getenv("NEWSAPI_KEY", "")
FMP_KEY = os.getenv("FMP_KEY", "")
ALPHA_VANTAGE_KEY = os.getenv("ALPHA_VANTAGE_KEY", "")

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "4g")

BRONZE_DIR = DELTA_WAREHOUSE_PATH / "bronze"
SILVER_DIR = DELTA_WAREHOUSE_PATH / "silver"
GOLD_DIR = DELTA_WAREHOUSE_PATH / "gold"
ARTIFACTS_DIR = BASE_DIR / "artifacts" / "models"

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
