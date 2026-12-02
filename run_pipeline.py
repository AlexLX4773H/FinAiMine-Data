"""
FinAiMine-Data — master pipeline (Grok Plan v1).

  python run_pipeline.py
  python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news
  python run_pipeline.py --train
"""

import argparse
import logging
import sys
from typing import List, Optional

from config.settings import TRACKED_TICKERS, new_run_id
from etl.ingest_bhavcopy import run_ingest_bhavcopy
from etl.ingest_fundamentals import run_ingest_fundamentals
from etl.ingest_mutual_funds import run_ingest_mutual_funds
from etl.ingest_news import run_ingest_news
from etl.ingest_prices import run_ingest_prices
from etl.qa import run_qa
from etl.transform_gold import run_gold_pipeline
from etl.transform_silver import run_silver_pipeline
from models.train import train_and_predict_all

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
):
    rid = new_run_id()
    names = tickers or TRACKED_TICKERS
    logger.info("==========================================")
    logger.info("   FIN AI MINE — DATA PIPELINE  run=%s", rid)
    logger.info("   tickers=%d  train=%s  skip_news=%s", len(names), train, skip_news)
    logger.info("==========================================")

    logger.info(">>> STEP 1: BRONZE")
    run_ingest_prices(tickers=names, period=period, run_id=rid)
    run_ingest_bhavcopy(run_id=rid)
    if not skip_news:
        run_ingest_news(tickers=names, run_id=rid)
    run_ingest_fundamentals(tickers=names, run_id=rid)
    run_ingest_mutual_funds(run_id=rid)

    logger.info(">>> STEP 2: SILVER")
    run_silver_pipeline()

    logger.info(">>> STEP 3: GOLD")
    run_gold_pipeline()

    if train:
        logger.info(">>> STEP 4: TRAIN / PREDICT")
        train_and_predict_all(tickers=names)
    else:
        logger.info(">>> STEP 4: skipped (pass --train to fit return models)")

    logger.info(">>> STEP 5: QA")
    run_qa()

    logger.info("==========================================")
    logger.info("   PIPELINE COMPLETE  run=%s", rid)
    logger.info("==========================================")


def main(argv=None):
    parser = argparse.ArgumentParser(description="FinAiMine-Data medallion pipeline")
    parser.add_argument("--tickers", type=str, default=None, help="Comma-separated Yahoo tickers")
    parser.add_argument("--skip-news", action="store_true")
    parser.add_argument("--train", action="store_true", help="Fit return models and append gold_predictions")
    parser.add_argument("--period", type=str, default=None, help="yfinance period override (e.g. 5y, 1mo, 10d)")
    args = parser.parse_args(argv)
    run_full_pipeline(
        tickers=parse_tickers(args.tickers),
        skip_news=args.skip_news,
        train=args.train,
        period=args.period,
    )


if __name__ == "__main__":
    main(sys.argv[1:])
