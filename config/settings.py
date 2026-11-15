"""
FinAiMine-Data — Settings & Configuration
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# Load .env file
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

# Ensure JAVA_HOME is configured for PySpark
if not os.getenv("JAVA_HOME"):
    for jdk_candidate in [Path("C:/Program Files/Java/jdk-21"), Path("C:/Program Files/Java/jdk-17"), Path("C:/Program Files/Eclipse Adoptium/jdk-17")]:
        if jdk_candidate.exists():
            os.environ["JAVA_HOME"] = str(jdk_candidate)
            break

# Ensure HADOOP_HOME is configured for Windows
hadoop_dir = BASE_DIR / "hadoop"
if hadoop_dir.exists():
    os.environ["HADOOP_HOME"] = str(hadoop_dir)
    hadoop_bin = str(hadoop_dir / "bin")
    if hadoop_bin not in os.environ.get("PATH", ""):
        os.environ["PATH"] = f"{hadoop_bin};{os.environ.get('PATH', '')}"

# Explicitly set PYSPARK_PYTHON to system python without spaces
os.environ["PYSPARK_PYTHON"] = "C:/Users/Alex/AppData/Local/Programs/Python/Python312/python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = "C:/Users/Alex/AppData/Local/Programs/Python/Python312/python.exe"

# Delta Lake Warehouse Path
warehouse_env = os.getenv("DELTA_WAREHOUSE_PATH", "./delta_warehouse")
if os.path.isabs(warehouse_env):
    DELTA_WAREHOUSE_PATH = Path(warehouse_env)
else:
    DELTA_WAREHOUSE_PATH = (BASE_DIR / warehouse_env).resolve()

# Tracked Tickers
default_tickers = "AAPL,MSFT,GOOGL,AMZN,TSLA,NVDA,META,SPY"
TRACKED_TICKERS = [
    t.strip().upper()
    for t in os.getenv("TRACKED_TICKERS", default_tickers).split(",")
    if t.strip()
]

# API Keys
NEWSAPI_KEY = os.getenv("NEWSAPI_KEY", "")
FMP_KEY = os.getenv("FMP_KEY", "")
ALPHA_VANTAGE_KEY = os.getenv("ALPHA_VANTAGE_KEY", "")

# Spark Config
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "4g")

# Delta Subdirectories
BRONZE_DIR = DELTA_WAREHOUSE_PATH / "bronze"
SILVER_DIR = DELTA_WAREHOUSE_PATH / "silver"
GOLD_DIR = DELTA_WAREHOUSE_PATH / "gold"

# Table Paths
TABLE_PATHS = {
    # Bronze
    "bronze_prices": str(BRONZE_DIR / "prices"),
    "bronze_news": str(BRONZE_DIR / "news"),
    "bronze_fundamentals": str(BRONZE_DIR / "fundamentals"),
    "bronze_mutual_funds": str(BRONZE_DIR / "mutual_funds"),
    # Silver
    "silver_prices": str(SILVER_DIR / "prices"),
    "silver_news": str(SILVER_DIR / "news"),
    "silver_fundamentals": str(SILVER_DIR / "fundamentals"),
    "silver_mutual_funds": str(SILVER_DIR / "mutual_funds"),
    # Gold
    "gold_stock_features": str(GOLD_DIR / "stock_features"),
    "gold_sentiment_agg": str(GOLD_DIR / "sentiment_agg"),
    "gold_predictions": str(GOLD_DIR / "predictions"),
    "gold_portfolio_summary": str(GOLD_DIR / "portfolio_summary"),
}

# Ensure warehouse directories exist
for p in [BRONZE_DIR, SILVER_DIR, GOLD_DIR]:
    p.mkdir(parents=True, exist_ok=True)
