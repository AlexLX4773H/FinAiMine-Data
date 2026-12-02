"""
Weekly Delta maintenance: OPTIMIZE (file compaction), then VACUUM, for every table in TABLE_PATHS.

    python -m scripts.delta_maintenance

VACUUM keeps 168 hours (7 days) of time travel. Exit code 1 if any table failed.
"""

import sys
from pathlib import Path

from config.settings import TABLE_PATHS
from config.spark_config import get_spark


def main(retain_hours: int = 168) -> int:
    from delta.tables import DeltaTable

    spark = None
    failed = 0
    for name, path in TABLE_PATHS.items():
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
    sys.exit(main())
