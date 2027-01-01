"""
Gold medallion Spark SQL table definitions: drops old Gold tables and creates new ones.
"""

import argparse
import logging
import sys

from config.market_args import require_market
from etl.table_ddl import TableDDL, recreate_medallion_tables

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

GOLD_DDLS = (
    TableDDL(
        key="gold_stock_features",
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
            ("_transformed_at", "STRING"),
            ("sma_20", "DOUBLE"),
            ("sma_50", "DOUBLE"),
            ("sma_200", "DOUBLE"),
            ("ema_12", "DOUBLE"),
            ("ema_26", "DOUBLE"),
            ("macd", "DOUBLE"),
            ("macd_signal", "DOUBLE"),
            ("macd_hist", "DOUBLE"),
            ("bb_middle", "DOUBLE"),
            ("bb_upper", "DOUBLE"),
            ("bb_lower", "DOUBLE"),
            ("bb_pct_b", "DOUBLE"),
            ("bb_bandwidth", "DOUBLE"),
            ("rsi_14", "DOUBLE"),
            ("atr_14", "DOUBLE"),
            ("week_52_high", "DOUBLE"),
            ("week_52_low", "DOUBLE"),
            ("dist_52w", "DOUBLE"),
            ("volatility_20d", "DOUBLE"),
            ("delivery_spike", "DOUBLE"),
            ("nifty_return", "DOUBLE"),
            ("excess_return", "DOUBLE"),
            ("avg_sentiment", "DOUBLE"),
            ("news_count", "DOUBLE"),
            ("news_present", "BIGINT"),
        ),
    ),
    TableDDL(
        key="gold_sentiment_agg",
        partition_by=("ticker",),
        columns=(
            ("ticker", "STRING"),
            ("date", "STRING"),
            ("avg_sentiment", "DOUBLE"),
            ("news_count", "BIGINT"),
            ("bullish_count", "BIGINT"),
            ("bearish_count", "BIGINT"),
            ("neutral_count", "BIGINT"),
            ("_transformed_at", "STRING"),
        ),
    ),
    TableDDL(
        key="gold_predictions",
        columns=(
            ("ticker", "STRING"),
            ("as_of_date", "STRING"),
            ("current_close", "DOUBLE"),
            ("predicted_return", "DOUBLE"),
            ("implied_close", "DOUBLE"),
            ("baseline_return", "DOUBLE"),
            ("direction", "STRING"),
            ("model_version", "STRING"),
            ("horizon", "STRING"),
            ("test_mae_return", "DOUBLE"),
            ("test_direction_accuracy", "DOUBLE"),
            ("baseline_mae_return", "DOUBLE"),
            ("baseline_direction_accuracy", "DOUBLE"),
            ("beats_baseline", "BOOLEAN"),
            ("train_end_date", "STRING"),
            ("_predicted_at", "STRING"),
        ),
    ),
    TableDDL(
        key="gold_prediction_guesses",
        columns=(
            ("guess_id", "STRING"),
            ("model_id", "STRING"),
            ("model_version", "STRING"),
            ("run_id", "STRING"),
            ("ticker", "STRING"),
            ("as_of_date", "STRING"),
            ("horizon", "STRING"),
            ("horizon_sessions", "BIGINT"),
            ("issued_at", "STRING"),
            ("origin_close", "DOUBLE"),
            ("predicted_return", "DOUBLE"),
            ("implied_close", "DOUBLE"),
            ("direction", "STRING"),
            ("train_end_date", "STRING"),
            ("target_date_est", "STRING"),
        ),
    ),
    TableDDL(
        key="gold_prediction_outcomes",
        columns=(
            ("guess_id", "STRING"),
            ("model_id", "STRING"),
            ("model_version", "STRING"),
            ("ticker", "STRING"),
            ("as_of_date", "STRING"),
            ("horizon", "STRING"),
            ("target_date", "STRING"),
            ("realized_return", "DOUBLE"),
            ("right", "BOOLEAN"),
            ("always_up_right", "BOOLEAN"),
            ("abs_error", "DOUBLE"),
            ("counted", "BOOLEAN"),
            ("reason", "STRING"),
            ("scored_at", "STRING"),
        ),
    ),
    TableDDL(
        key="gold_prediction_backtests",
        columns=(
            ("model_id", "STRING"),
            ("model_version", "STRING"),
            ("run_id", "STRING"),
            ("horizon", "STRING"),
            ("tested_from", "STRING"),
            ("tested_to", "STRING"),
            ("n", "BIGINT"),
            ("right_pct", "DOUBLE"),
            ("always_up_pct", "DOUBLE"),
            ("up_said", "BIGINT"),
            ("up_right", "BIGINT"),
            ("down_said", "BIGINT"),
            ("down_right", "BIGINT"),
            ("mae", "DOUBLE"),
            ("baseline_mae", "DOUBLE"),
            ("periods", "BIGINT"),
            ("created_at", "STRING"),
        ),
    ),
    TableDDL(
        key="gold_portfolio_summary",
        columns=(
            ("ticker", "STRING"),
            ("summary_date", "STRING"),
            ("date", "STRING"),
            ("close", "DOUBLE"),
            ("adj_close", "DOUBLE"),
            ("daily_return", "DOUBLE"),
            ("excess_return", "DOUBLE"),
            ("nifty_return", "DOUBLE"),
            ("rsi_14", "DOUBLE"),
            ("macd_hist", "DOUBLE"),
            ("delivery_pct", "DOUBLE"),
            ("delivery_spike", "DOUBLE"),
            ("avg_sentiment", "DOUBLE"),
            ("news_count", "DOUBLE"),
            ("news_present", "BIGINT"),
            ("volatility_20d", "DOUBLE"),
            ("dist_52w", "DOUBLE"),
            ("return_rank", "DOUBLE"),
            ("_transformed_at", "STRING"),
        ),
    ),
    TableDDL(
        key="gold_piotroski_scores",
        columns=(
            ("ticker", "STRING"),
            ("period_end", "STRING"),
            ("known_from", "STRING"),
            ("known_from_estimated", "BOOLEAN"),
            ("score", "BIGINT"),
            ("profit", "BOOLEAN"),
            ("cash_flow", "BOOLEAN"),
            ("roa_up", "BOOLEAN"),
            ("cash_over_profit", "BOOLEAN"),
            ("debt_down", "BOOLEAN"),
            ("liquidity_up", "BOOLEAN"),
            ("no_new_shares", "BOOLEAN"),
            ("margin_up", "BOOLEAN"),
            ("turnover_up", "BOOLEAN"),
            ("computed_at", "STRING"),
            ("_run_id", "STRING"),
        ),
    ),
    TableDDL(
        key="gold_magic_formula_ranks",
        columns=(
            ("date", "STRING"),
            ("ticker", "STRING"),
            ("period_end", "STRING"),
            ("rank", "BIGINT"),
            ("ranked", "BIGINT"),
            ("earnings_yield", "DOUBLE"),
            ("return_on_capital", "DOUBLE"),
            ("earnings_yield_rank", "BIGINT"),
            ("return_on_capital_rank", "BIGINT"),
            ("computed_at", "STRING"),
            ("_run_id", "STRING"),
        ),
    ),
)


def create_gold_tables(backup_before: bool = False, restore_after: bool = False):
    return recreate_medallion_tables(
        "gold",
        GOLD_DDLS,
        backup_before=backup_before,
        restore_after=restore_after,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description="Drop and create Gold Delta tables with Spark SQL")
    parser.add_argument("--backup-before", action="store_true", help="Mirror existing tables to backup.* before dropping")
    parser.add_argument("--restore-after", action="store_true", help="Restore rows from backup.* after recreating")
    args = parser.parse_args(require_market(argv))
    create_gold_tables(backup_before=args.backup_before, restore_after=args.restore_after)


if __name__ == "__main__":
    main(sys.argv[1:])
