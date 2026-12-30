"""
Weekly Delta maintenance: OPTIMIZE (file compaction), then VACUUM, for every table of the process's country
(TABLE_PATHS, and for the US the tracking requests too).

    python -m scripts.delta_maintenance

VACUUM keeps 168 hours (7 days) of time travel. Exit code 1 if any table failed.
"""

import sys
from pathlib import Path
from typing import Dict

from delta.tables import DeltaTable

from config import settings
from config.market_args import require_market
from config.spark_config import get_spark


def tables() -> Dict[str, str]:
    paths = dict(settings.TABLE_PATHS)
    if settings.MARKET == "US":
        paths["operations_tracking_requests"] = str(settings.TRACKING_REQUESTS_PATH)
    return paths


def main(retain_hours: int = 168) -> int:
    spark = None
    failed = 0
    for name, path in tables().items():
        if not (Path(path) / "_delta_log").is_dir():
            print(f"{name}: skipped (no table)")
            continue
        try:
            spark = spark or get_spark(required=True)
            table = DeltaTable.forPath(spark, path)
            table.optimize().executeCompaction()
            table.vacuum(retain_hours)
            print(f"{name}: optimized, vacuumed")
        except Exception as e:
            failed += 1
            print(f"{name}: FAILED {e}")
    return 1 if failed else 0


if __name__ == "__main__":
    require_market()
    sys.exit(main())
