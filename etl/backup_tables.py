"""
Mirror medallion Delta tables into backup.<layer>_<table> using Spark SQL.
"""

import argparse
import logging
import sys

from config.market_args import require_market
from etl.table_ddl import backup_medallion_tables

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Mirror medallion tables into backup.* Delta tables")
    parser.add_argument(
        "--layer",
        choices=("bronze", "silver", "gold", "operations", "all"),
        default="all",
        help="Which medallion layer to back up",
    )
    args = parser.parse_args(require_market(argv))
    backup_medallion_tables(args.layer)


if __name__ == "__main__":
    main(sys.argv[1:])
