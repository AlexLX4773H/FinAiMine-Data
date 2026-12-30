"""
Spark smoke test: write, MERGE and read back a tiny Delta table through the configured engine.

    python -m scripts.spark_smoke_test

Exit codes: 0 ok, 1 failed, 2 the Spark cluster isn't ready (master unreachable / no workers).
"""

import os
import shutil
import sys
import uuid
from pathlib import Path

import pandas as pd
import requests
from deltalake import DeltaTable

from config.market_args import require_market
from config.settings import DELTA_ENGINE, DELTA_WAREHOUSE_PATH, SPARK_MASTER
from config.spark_config import get_spark, upsert_delta_table, write_delta_table


def alive_workers(master_ui_url: str, timeout_s: float = 3.0):
    """ALIVE worker count from the master's /json/ page, or None if it can't be reached."""
    try:
        resp = requests.get(f"{master_ui_url.rstrip('/')}/json/", timeout=timeout_s)
        resp.raise_for_status()
        return int(resp.json().get("aliveworkers", 0))
    except Exception:
        return None


def main() -> int:
    if SPARK_MASTER.startswith("spark://"):
        url = os.environ.get("SPARK_MASTER_UI_URL", "http://spark-master:9080")
        workers = alive_workers(url)
        if workers is None:
            print(f"Spark master UI not reachable at {url}")
            return 2
        if workers == 0:
            print("No ALIVE Spark workers")
            return 2

    path = Path(DELTA_WAREHOUSE_PATH) / "_smoke" / uuid.uuid4().hex[:12]
    try:
        write_delta_table(
            pd.DataFrame({"ticker": ["RELIANCE.NS", "TCS.NS", "^NSEI"], "close": [1.0, 2.0, 3.0]}),
            str(path),
        )
        upsert_delta_table(
            pd.DataFrame({"ticker": ["TCS.NS", "INFY.NS"], "close": [20.0, 4.0]}),
            str(path),
            key_cols=["ticker"],
        )
        back = DeltaTable(str(path)).to_pandas()
        changed = back.loc[back["ticker"] == "TCS.NS", "close"].tolist()
        if len(back) != 4 or changed != [20.0]:
            raise AssertionError(f"unexpected rows after MERGE: {back.to_dict('records')}")
        version = get_spark(required=True).version if DELTA_ENGINE == "spark" else "off (deltalake engine)"
        print(f"SMOKE OK spark={version} rows={len(back)}")
        return 0
    except Exception as e:
        print(f"SMOKE FAILED: {e}")
        return 1
    finally:
        shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    require_market()
    sys.exit(main())
