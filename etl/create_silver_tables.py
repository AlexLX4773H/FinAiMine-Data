"""
Silver medallion Spark SQL table definitions: drops old Silver tables and creates new ones.
"""

import argparse
import logging
import sys

from etl.table_ddl import TableDDL, recreate_medallion_tables

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

SILVER_DDLS = (
    TableDDL(
        key="silver_prices",
        partition_by=("ticker",),
        columns=(
            ("ticker", "STRING"),
            ("date", "STRING"),
            ("open", "DOUBLE"),
            ("high", "DOUBLE"),
            ("low", "DOUBLE"),
            ("close", "DOUBLE"),
            ("adj_close", "DOUBLE"),
            ("volume", "DOUBLE"),
            ("dividends", "DOUBLE"),
            ("stock_splits", "DOUBLE"),
            ("market", "STRING"),
            ("currency", "STRING"),
            ("source", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
            ("symbol", "STRING"),
            ("daily_return", "DOUBLE"),
            ("price_change", "DOUBLE"),
            ("delivery_qty", "DOUBLE"),
            ("delivery_pct", "DOUBLE"),
            ("split_factor", "DOUBLE"),
            ("_transformed_at", "STRING"),
        ),
    ),
    TableDDL(
        key="silver_news",
        partition_by=("ticker",),
        columns=(
            ("ticker", "STRING"),
            ("headline", "STRING"),
            ("source", "STRING"),
            ("url", "STRING"),
            ("published_at", "STRING"),
            ("published_at_ist", "STRING"),
            ("content", "STRING"),
            ("market", "STRING"),
            ("currency", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
            ("symbol", "STRING"),
            ("sentiment_compound", "DOUBLE"),
            ("sentiment_positive", "DOUBLE"),
            ("sentiment_negative", "DOUBLE"),
            ("sentiment_label", "STRING"),
            ("_transformed_at", "STRING"),
        ),
    ),
    TableDDL(
        key="silver_fundamentals",
        partition_by=("ticker",),
        columns=(
            ("ticker", "STRING"),
            ("period", "STRING"),
            ("revenue", "DOUBLE"),
            ("net_income", "DOUBLE"),
            ("eps", "DOUBLE"),
            ("pe_ratio", "DOUBLE"),
            ("market_cap", "DOUBLE"),
            ("debt_to_equity", "DOUBLE"),
            ("pb_ratio", "DOUBLE"),
            ("dividend_yield", "DOUBLE"),
            ("market", "STRING"),
            ("currency", "STRING"),
            ("source", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
            ("symbol", "STRING"),
            ("profit_margin", "DOUBLE"),
            ("_transformed_at", "STRING"),
        ),
    ),
    TableDDL(
        key="silver_mutual_funds",
        columns=(
            ("scheme_code", "STRING"),
            ("scheme_name", "STRING"),
            ("nav", "DOUBLE"),
            ("date", "STRING"),
            ("market", "STRING"),
            ("currency", "STRING"),
            ("source", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
            ("ticker", "STRING"),
            ("symbol", "STRING"),
            ("nav_change", "DOUBLE"),
            ("_transformed_at", "STRING"),
        ),
    ),
    TableDDL(
        key="silver_company_logos",
        columns=(
            ("ticker", "STRING"),
            ("logo_url", "STRING"),
            ("logo_source", "STRING"),
            ("source_page", "STRING"),
            ("item_id", "STRING"),
            ("checked_at", "STRING"),
            ("_run_id", "STRING"),
        ),
    ),
)


def create_silver_tables(backup_before: bool = False, restore_after: bool = False):
    return recreate_medallion_tables(
        "silver",
        SILVER_DDLS,
        backup_before=backup_before,
        restore_after=restore_after,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description="Drop and create Silver Delta tables with Spark SQL")
    parser.add_argument("--backup-before", action="store_true", help="Mirror existing tables to backup.* before dropping")
    parser.add_argument("--restore-after", action="store_true", help="Restore rows from backup.* after recreating")
    args = parser.parse_args(argv)
    create_silver_tables(backup_before=args.backup_before, restore_after=args.restore_after)


if __name__ == "__main__":
    main(sys.argv[1:])
