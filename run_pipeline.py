"""
FinAiMine-Data — master pipeline (Grok Plan v1).

  python run_pipeline.py
  python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news
  python run_pipeline.py --train
  python run_pipeline.py --backfill       # fetch every stock and fund from backfill_years (ingestion.json)
  python run_pipeline.py --models-only    # score past guesses, train all three models and run QA (no downloads)
"""

import argparse
import logging
import sys
from typing import List, Optional

from config import store
from config.settings import new_run_id
from etl.ingest_bhavcopy import run_ingest_bhavcopy
from etl.ingest_fundamentals import run_ingest_fundamentals
from etl.ingest_instruments import run_ingest_instruments
from etl.ingest_intraday import run_ingest_intraday
from etl.ingest_logos import run_ingest_logos
from etl.ingest_mutual_funds import run_ingest_mutual_funds
from etl.ingest_news import run_ingest_news
from etl.ingest_nse_filings import run_ingest_nse_filings
from etl.ingest_prices import run_ingest_prices
from etl.qa import run_qa
from etl.score_predictions import run_score_predictions
from etl.transform_gold import run_gold_pipeline
from etl.transform_silver import run_silver_pipeline
from models.train import TrainingReport, train_and_predict_all, train_and_predict_with_report

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("FinAiMine-Data")


def parse_tickers(raw: Optional[str]) -> Optional[List[str]]:
    if not raw:
        return None
    return [t.strip().upper() for t in raw.split(",") if t.strip()]


def run_full_pipeline(
    tickers: Optional[List[str]] = None,
    skip_news: bool = False,
    train: bool = False,
    period: Optional[str] = None,
    backfill: bool = False,
):
    rid = new_run_id()
    names = tickers or store.tracked_tickers()
    logger.info("==========================================")
    logger.info("   FIN AI MINE — DATA PIPELINE  run=%s", rid)
    logger.info("   tickers=%d  train=%s  skip_news=%s  backfill=%s", len(names), train, skip_news, backfill)
    logger.info("==========================================")

    logger.info(">>> STEP 1: BRONZE")
    run_ingest_prices(tickers=names, period=period, run_id=rid, backfill=backfill)
    try:
        run_ingest_intraday(tickers=names, run_id=rid)
    except Exception:
        logger.warning("Intraday ingest failed; continuing pipeline.", exc_info=True)
    run_ingest_bhavcopy(run_id=rid)
    if not skip_news:
        run_ingest_news(tickers=names, run_id=rid)
    run_ingest_fundamentals(tickers=names, run_id=rid)
    try:
        run_ingest_nse_filings(tickers=names, run_id=rid)
    except Exception:
        logger.warning("NSE filings ingest failed; continuing pipeline.", exc_info=True)
    run_ingest_mutual_funds(run_id=rid, backfill=backfill)
    run_ingest_instruments(run_id=rid)
    run_ingest_logos(run_id=rid)

    logger.info(">>> STEP 2: SILVER")
    run_silver_pipeline(run_id=rid)

    logger.info(">>> STEP 3: GOLD")
    run_gold_pipeline(run_id=rid)

    scoring_error: Optional[Exception] = None
    logger.info(">>> STEP 3.5: SCORE PREDICTIONS")
    try:
        run_score_predictions(run_id=rid)
    except Exception as exc:
        scoring_error = exc
        logger.warning("Scoring past predictions failed; continuing pipeline.", exc_info=True)

    if train:
        logger.info(">>> STEP 4: TRAIN / PREDICT")
        train_and_predict_all(tickers=names, run_id=rid, score_first=False)
    else:
        logger.info(">>> STEP 4: skipped (pass --train to fit return models)")

    logger.info(">>> STEP 5: QA")
    run_qa(run_id=rid)

    if scoring_error is not None:
        msg = f"Pipeline failed at step score_predictions ({type(scoring_error).__name__}: {scoring_error})"
        logger.error(msg)
        raise RuntimeError(msg) from scoring_error

    logger.info("==========================================")
    logger.info("   PIPELINE COMPLETE  run=%s", rid)
    logger.info("==========================================")


def run_model_pipeline(run_id: Optional[str] = None) -> TrainingReport:
    """Score past guesses, train all registered models on stored data, and run QA."""
    rid = run_id or new_run_id()
    logger.info("==========================================")
    logger.info("   FIN AI MINE — MODEL PIPELINE  run=%s", rid)
    logger.info("   stored data only (no downloads)")
    logger.info("==========================================")

    failures: List[str] = []

    logger.info(">>> STEP 1: SCORE PREDICTIONS")
    try:
        run_score_predictions(run_id=rid)
    except Exception as exc:
        failures.append(f"score_predictions ({type(exc).__name__}: {exc})")
        logger.warning("Scoring past predictions failed; continuing model pipeline.", exc_info=True)

    logger.info(">>> STEP 2: TRAIN / PREDICT")
    _preds, report = train_and_predict_with_report(run_id=rid, score_first=False)

    logger.info(">>> STEP 3: QA")
    run_qa(run_id=rid, expect_predictions=True)

    if not report.gold_usable:
        failures.append("train (gold_stock_features is empty or unusable)")
    if report.failed:
        failures.append("train (failed model(s): " + ", ".join(report.failed) + ")")
    if report.gold_usable and not report.failed and not report.succeeded:
        skipped_msg = ", ".join(report.skipped) if report.skipped else "none"
        failures.append(f"train (no model produced any guesses; skipped: {skipped_msg})")

    if failures:
        msg = "Model pipeline failed: " + "; ".join(failures)
        logger.error(msg)
        raise RuntimeError(msg)

    logger.info("==========================================")
    logger.info("   MODEL PIPELINE COMPLETE  run=%s  (%.1fs)", rid, report.wall_seconds)
    logger.info("==========================================")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description="FinAiMine-Data medallion pipeline")
    parser.add_argument("--tickers", type=str, default=None, help="Comma-separated Yahoo tickers")
    parser.add_argument("--skip-news", action="store_true")
    parser.add_argument("--train", action="store_true", help="Fit return models and append gold_predictions")
    parser.add_argument("--period", type=str, default=None, help="yfinance period override (e.g. 10y, 1mo, 10d)")
    parser.add_argument("--backfill", action="store_true",
                        help="Ignore last loaded dates: fetch from backfill_years (ingestion.json)")
    parser.add_argument("--models-only", action="store_true",
                        help="Score past guesses, train all three models on stored data, and run QA (no downloads)")
    args = parser.parse_args(argv)
    if args.models_only:
        conflicting = [
            flag for flag, set_val in (
                ("--tickers", args.tickers is not None),
                ("--skip-news", args.skip_news),
                ("--train", args.train),
                ("--period", args.period is not None),
                ("--backfill", args.backfill),
            ) if set_val
        ]
        if conflicting:
            parser.error(f"--models-only cannot be combined with: {', '.join(conflicting)}")
        run_model_pipeline()
        return
    run_full_pipeline(
        tickers=parse_tickers(args.tickers),
        skip_news=args.skip_news,
        train=args.train,
        period=args.period,
        backfill=args.backfill,
    )


if __name__ == "__main__":
    main(sys.argv[1:])
