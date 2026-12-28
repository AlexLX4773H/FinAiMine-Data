"""
FinAiMine-Data — master pipeline (Grok Plan v1).

  python run_pipeline.py
  python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news
  python run_pipeline.py --train
  python run_pipeline.py --backfill       # fetch every stock and fund from backfill_years (ingestion.json)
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
from etl.ingest_prices import run_ingest_prices
from etl.qa import run_qa
from etl.score_predictions import run_score_predictions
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
    run_ingest_mutual_funds(run_id=rid, backfill=backfill)
    run_ingest_instruments(run_id=rid)
    run_ingest_logos(run_id=rid)

    logger.info(">>> STEP 2: SILVER")
    run_silver_pipeline(run_id=rid)

    logger.info(">>> STEP 3: GOLD")
    run_gold_pipeline(run_id=rid)

    logger.info(">>> STEP 3.5: SCORE PREDICTIONS")
    try:
        run_score_predictions(run_id=rid)
    except Exception:
        logger.warning("Scoring past predictions failed; continuing pipeline.", exc_info=True)

    if train:
        logger.info(">>> STEP 4: TRAIN / PREDICT")
        train_and_predict_all(tickers=names, run_id=rid)
    else:
        logger.info(">>> STEP 4: skipped (pass --train to fit return models)")

    logger.info(">>> STEP 5: QA")
    run_qa(run_id=rid)

    logger.info("==========================================")
    logger.info("   PIPELINE COMPLETE  run=%s", rid)
    logger.info("==========================================")


def main(argv=None):
    parser = argparse.ArgumentParser(description="FinAiMine-Data medallion pipeline")
    parser.add_argument("--tickers", type=str, default=None, help="Comma-separated Yahoo tickers")
    parser.add_argument("--skip-news", action="store_true")
    parser.add_argument("--train", action="store_true", help="Fit return models and append gold_predictions")
    parser.add_argument("--period", type=str, default=None, help="yfinance period override (e.g. 10y, 1mo, 10d)")
    parser.add_argument("--backfill", action="store_true",
                        help="Ignore last loaded dates: fetch from backfill_years (ingestion.json)")
    args = parser.parse_args(argv)
    run_full_pipeline(
        tickers=parse_tickers(args.tickers),
        skip_news=args.skip_news,
        train=args.train,
        period=args.period,
        backfill=args.backfill,
    )


if __name__ == "__main__":
    main(sys.argv[1:])
