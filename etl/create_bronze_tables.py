"""
Bronze medallion Spark SQL table definitions: drops old Bronze tables and creates new ones.
"""

import argparse
import logging
import sys

from config.market_args import require_market
from etl.table_ddl import TableDDL, recreate_medallion_tables

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

BRONZE_DDLS = (
    TableDDL(
        key="bronze_prices",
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
        ),
    ),
    TableDDL(
        key="bronze_prices_intraday",
        partition_by=("session_date",),
        columns=(
            ("ticker", "STRING"),
            ("bar_start", "BIGINT"),
            ("session_date", "STRING"),
            ("interval_min", "BIGINT"),
            ("open", "DOUBLE"),
            ("high", "DOUBLE"),
            ("low", "DOUBLE"),
            ("close", "DOUBLE"),
            ("volume", "DOUBLE"),
            ("source", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
        ),
    ),
    TableDDL(
        key="bronze_bhavcopy",
        columns=(
            ("ticker", "STRING"),
            ("symbol", "STRING"),
            ("series", "STRING"),
            ("bhav_date", "STRING"),
            ("open", "DOUBLE"),
            ("high", "DOUBLE"),
            ("low", "DOUBLE"),
            ("close", "DOUBLE"),
            ("last", "DOUBLE"),
            ("prevclose", "DOUBLE"),
            ("tottrdqty", "DOUBLE"),
            ("tottrdval", "DOUBLE"),
            ("totaltrades", "DOUBLE"),
            ("delivery_qty", "DOUBLE"),
            ("delivery_pct", "DOUBLE"),
            ("isin", "STRING"),
            ("market", "STRING"),
            ("currency", "STRING"),
            ("source", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
        ),
    ),
    TableDDL(
        key="bronze_news",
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
        ),
    ),
    TableDDL(
        key="bronze_fundamentals",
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
        ),
    ),
    TableDDL(
        key="bronze_mutual_funds",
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
        ),
    ),
    TableDDL(
        key="bronze_instruments",
        columns=(
            ("source", "STRING"),
            ("code", "STRING"),
            ("kind", "STRING"),
            ("symbol", "STRING"),
            ("name", "STRING"),
            ("isin", "STRING"),
            ("isin_alt", "STRING"),
            ("series", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
        ),
    ),
    TableDDL(
        key="bronze_shareholding",
        columns=(
            ("ticker", "STRING"),
            ("filing_id", "STRING"),
            ("published_at", "STRING"),
            ("revision", "STRING"),
            ("source", "STRING"),
            ("source_url", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
            ("quarter_end", "STRING"),
            ("promoters_pct", "DOUBLE"),
            ("public_reported_pct", "DOUBLE"),
            ("employee_trusts_pct", "DOUBLE"),
            ("dii_pct", "DOUBLE"),
            ("fii_pct", "DOUBLE"),
            ("public_pct", "DOUBLE"),
            ("mutual_funds_pct", "DOUBLE"),
            ("government_pct", "DOUBLE"),
            ("coverage", "STRING"),
        ),
    ),
    TableDDL(
        key="bronze_financial_results",
        columns=(
            ("ticker", "STRING"),
            ("filing_id", "STRING"),
            ("published_at", "STRING"),
            ("revision", "STRING"),
            ("source", "STRING"),
            ("source_url", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
            ("period_start", "STRING"),
            ("period_end", "STRING"),
            ("period_type", "STRING"),
            ("consolidated", "BOOLEAN"),
            ("revenue", "DOUBLE"),
            ("other_income", "DOUBLE"),
            ("total_income", "DOUBLE"),
            ("profit", "DOUBLE"),
            ("owners_profit", "DOUBLE"),
            ("basic_eps", "DOUBLE"),
            ("equity", "DOUBLE"),
            ("owners_equity", "DOUBLE"),
            ("paid_up_capital", "DOUBLE"),
            ("face_value", "DOUBLE"),
            ("current_borrowings", "DOUBLE"),
            ("noncurrent_borrowings", "DOUBLE"),
            ("total_debt", "DOUBLE"),
            ("coverage", "STRING"),
        ),
    ),
    TableDDL(
        key="bronze_company_profile",
        columns=(
            ("ticker", "STRING"),
            ("filing_id", "STRING"),
            ("published_at", "STRING"),
            ("revision", "STRING"),
            ("source", "STRING"),
            ("source_url", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
            ("as_of_date", "STRING"),
            ("macro", "STRING"),
            ("sector", "STRING"),
            ("industry", "STRING"),
            ("basic_industry", "STRING"),
            ("issued_shares", "DOUBLE"),
            ("face_value", "DOUBLE"),
            ("market_cap", "DOUBLE"),
            ("book_value", "DOUBLE"),
            ("roe_pct", "DOUBLE"),
            ("debt_to_equity", "DOUBLE"),
            ("dividend_yield_pct", "DOUBLE"),
            ("trailing_eps", "DOUBLE"),
            ("trailing_pe", "DOUBLE"),
            ("price_to_book", "DOUBLE"),
        ),
    ),
    TableDDL(
        key="bronze_fx_rates",
        columns=(
            ("rate_date", "STRING"),
            ("base", "STRING"),
            ("quote", "STRING"),
            ("rate", "DOUBLE"),
            ("source", "STRING"),
            ("_run_id", "STRING"),
            ("_ingested_at", "STRING"),
        ),
    ),
)


def create_bronze_tables(backup_before: bool = False, restore_after: bool = False):
    return recreate_medallion_tables(
        "bronze",
        BRONZE_DDLS,
        backup_before=backup_before,
        restore_after=restore_after,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description="Drop and create Bronze Delta tables with Spark SQL")
    parser.add_argument("--backup-before", action="store_true", help="Mirror existing tables to backup.* before dropping")
    parser.add_argument("--restore-after", action="store_true", help="Restore rows from backup.* after recreating")
    args = parser.parse_args(require_market(argv))
    create_bronze_tables(backup_before=args.backup_before, restore_after=args.restore_after)


if __name__ == "__main__":
    main(sys.argv[1:])
