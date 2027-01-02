"""
FinAiMine-Data — master pipeline (Grok Plan v1).

  python run_pipeline.py
  python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news
  python run_pipeline.py --train
  python run_pipeline.py --backfill       # fetch every stock and fund from backfill_years (ingestion.json)
  python run_pipeline.py --models-only    # score past guesses, train all three models and run QA (no downloads)

The process works for one country, set by the MARKET environment variable (empty = India). --market US stops the
run when MARKET says otherwise; the job app passes it with every US job.
"""

import argparse
import logging
import sys
from contextlib import contextmanager
from typing import Callable, Iterator, List, Optional

from config import settings, store
from config.market_args import require_market
from config.settings import new_run_id
from etl.build_stock_scores import run_build_stock_scores
from etl.ingest_annual_statements import run_ingest_annual_statements
from etl.ingest_bhavcopy import run_ingest_bhavcopy
from etl.ingest_fundamentals import run_ingest_fundamentals
from etl.ingest_fx_rates import run_ingest_fx_rates
from etl.ingest_instruments import run_ingest_instruments
from etl.ingest_intraday import run_ingest_intraday
from etl.ingest_logos import run_ingest_logos
from etl.ingest_mutual_funds import run_ingest_mutual_funds
from etl.ingest_news import run_ingest_news
from etl.ingest_nse_filings import run_ingest_nse_filings
from etl.ingest_prices import run_ingest_prices
from etl.ingest_sec_filings import run_ingest_sec_filings
from etl.qa import run_qa
from etl.run_state import NothingLoaded
from etl.score_predictions import run_score_predictions
from etl.transform_gold import run_gold_pipeline
from etl.transform_silver import run_silver_pipeline
from etl.update_stock_list import run_update_stock_list
from etl.us_profile import ProfileError
from models.train import TrainingReport, train_and_predict_with_report, training_failures

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("FinAiMine-Data")


def parse_tickers(raw: Optional[str]) -> Optional[List[str]]:
    if not raw:
        return None
    return [t.strip().upper() for t in raw.split(",") if t.strip()]


class _JobStatus:
    def __init__(self) -> None:
        self.failed = False

    def fail(self) -> None:
        self.failed = True


@contextmanager
def _job_marker(job_id: str) -> Iterator[_JobStatus]:
    """Write start/end markers so the workspace can show each job's state and log section."""
    status = _JobStatus()
    logger.info(">>> JOB %s", job_id)
    try:
        yield status
    except BaseException:
        status.failed = True
        raise
    finally:
        logger.info("<<< JOB %s %s", job_id, "failed" if status.failed else "done")


def _optional(job_id: str, what: str, step: Callable[..., object], **kwargs) -> None:
    """Run a step whose failure (recorded in its run state) must not keep the later steps from running."""
    with _job_marker(job_id) as job:
        try:
            step(**kwargs)
        except Exception:
            job.fail()
            logger.warning("%s failed; continuing pipeline.", what, exc_info=True)


def _go_on_without(job_id: str, failures: List[str], step: Callable[..., object], **kwargs) -> None:
    """Run a step; when its source answers nothing the later steps still run, and the pipeline fails at its end."""
    with _job_marker(job_id) as job:
        try:
            step(**kwargs)
        except NothingLoaded as exc:
            job.fail()
            failures.append(f"{job_id} ({exc})")
            logger.warning("%s: %s; continuing pipeline.", job_id, exc)


def _us_bronze(names: List[str], tickers: Optional[List[str]], rid: str, skip_news: bool, period: Optional[str],
               backfill: bool, failures: List[str]) -> None:
    """The US downloads. As in India, the run stops when prices, news or fundamentals can't be stored."""
    with _job_marker("us_ingest_prices"):
        run_ingest_prices(tickers=names, period=period, run_id=rid, backfill=backfill)
    _optional("us_ingest_intraday", "Intraday ingest", run_ingest_intraday, tickers=names, run_id=rid)
    if not skip_news:
        _go_on_without("us_ingest_news", failures, run_ingest_news, tickers=names, run_id=rid)
    with _job_marker("us_ingest_fundamentals") as job:
        try:  # also stores the company profiles and ownership, from the same Yahoo answers
            run_ingest_fundamentals(tickers=names, run_id=rid)
        except ProfileError:
            job.fail()
            logger.warning("Company profiles failed; continuing pipeline.", exc_info=True)
        except NothingLoaded as exc:
            job.fail()
            failures.append(f"us_ingest_fundamentals ({exc})")
            logger.warning("us_ingest_fundamentals: %s; continuing pipeline.", exc)
    _optional("us_ingest_annual_statements", "Annual statements ingest", run_ingest_annual_statements, tickers=names, run_id=rid)
    _optional("us_ingest_sec_filings", "SEC filings ingest", run_ingest_sec_filings, tickers=tickers, run_id=rid)
    _optional("us_ingest_instruments", "Instrument lists", run_ingest_instruments, run_id=rid)
    _optional("us_update_stock_list", "US stock list", run_update_stock_list, run_id=rid)
    _optional("us_ingest_logos", "Company logos", run_ingest_logos, tickers=tickers, run_id=rid)
    _optional("us_ingest_fx_rates", "Exchange rates", run_ingest_fx_rates, run_id=rid, backfill=backfill)


def _india_bronze(names: List[str], rid: str, skip_news: bool, period: Optional[str], backfill: bool,
                  failures: List[str]) -> None:
    with _job_marker("ingest_prices"):
        run_ingest_prices(tickers=names, period=period, run_id=rid, backfill=backfill)
    _optional("ingest_intraday", "Intraday ingest", run_ingest_intraday, tickers=names, run_id=rid)
    with _job_marker("ingest_bhavcopy"):
        run_ingest_bhavcopy(run_id=rid)
    if not skip_news:
        _go_on_without("ingest_news", failures, run_ingest_news, tickers=names, run_id=rid)
    _go_on_without("ingest_fundamentals", failures, run_ingest_fundamentals, tickers=names, run_id=rid)
    _optional("ingest_annual_statements", "Annual statements ingest", run_ingest_annual_statements, tickers=names, run_id=rid)
    _optional("ingest_nse_filings", "NSE filings ingest", run_ingest_nse_filings, tickers=names, run_id=rid)
    with _job_marker("ingest_mutual_funds"):
        run_ingest_mutual_funds(run_id=rid, backfill=backfill)
    with _job_marker("ingest_instruments"):
        run_ingest_instruments(run_id=rid)
    _optional("update_stock_list", "Stock list", run_update_stock_list, run_id=rid)
    with _job_marker("ingest_logos"):
        run_ingest_logos(run_id=rid)
    _optional("ingest_fx_rates", "Exchange rates", run_ingest_fx_rates, run_id=rid, backfill=backfill)


def run_full_pipeline(
    tickers: Optional[List[str]] = None,
    skip_news: bool = False,
    train: bool = False,
    period: Optional[str] = None,
    backfill: bool = False,
):
    rid = new_run_id()
    prefix = "us_" if settings.MARKET == "US" else ""
    names = tickers or store.tracked_tickers()
    logger.info("==========================================")
    logger.info("   FIN AI MINE — DATA PIPELINE  run=%s", rid)
    logger.info("   tickers=%d  train=%s  skip_news=%s  backfill=%s", len(names), train, skip_news, backfill)
    logger.info("==========================================")

    failures: List[str] = []
    logger.info(">>> STEP 1: BRONZE")
    if settings.MARKET == "US":
        _us_bronze(names, tickers, rid, skip_news, period, backfill, failures)
    else:
        _india_bronze(names, rid, skip_news, period, backfill, failures)

    logger.info(">>> STEP 2: SILVER")
    with _job_marker(f"{prefix}transform_silver"):
        run_silver_pipeline(run_id=rid)

    logger.info(">>> STEP 3: GOLD")
    with _job_marker(f"{prefix}transform_gold"):
        run_gold_pipeline(run_id=rid)
    _optional(f"{prefix}build_stock_scores", "Stock scores", run_build_stock_scores, run_id=rid)

    scoring_error: Optional[Exception] = None
    logger.info(">>> STEP 3.5: SCORE PREDICTIONS")
    with _job_marker(f"{prefix}score_predictions") as job:
        try:
            run_score_predictions(run_id=rid)
        except Exception as exc:
            scoring_error = exc
            failures.append(f"score_predictions ({type(exc).__name__}: {exc})")
            job.fail()
            logger.warning("Scoring past predictions failed; continuing pipeline.", exc_info=True)

    if train:
        logger.info(">>> STEP 4: TRAIN / PREDICT")
        with _job_marker(f"{prefix}train_models") as job:
            _preds, report = train_and_predict_with_report(tickers=names, run_id=rid, score_first=False)
            not_trained = training_failures(report)
            if not_trained:
                failures += not_trained
                job.fail()
    else:
        logger.info(">>> STEP 4: skipped (pass --train to fit return models)")

    logger.info(">>> STEP 5: QA")
    with _job_marker(f"{prefix}qa_checks"):
        run_qa(run_id=rid)

    if failures:
        msg = "Pipeline failed at step " + "; ".join(failures)
        logger.error(msg)
        raise RuntimeError(msg) from scoring_error

    logger.info("==========================================")
    logger.info("   PIPELINE COMPLETE  run=%s", rid)
    logger.info("==========================================")


def run_model_pipeline(run_id: Optional[str] = None) -> TrainingReport:
    """Score past guesses, train all registered models on stored data, and run QA."""
    rid = run_id or new_run_id()
    prefix = "us_" if settings.MARKET == "US" else ""
    logger.info("==========================================")
    logger.info("   FIN AI MINE — MODEL PIPELINE  run=%s", rid)
    logger.info("   stored data only (no downloads)")
    logger.info("==========================================")

    failures: List[str] = []

    logger.info(">>> STEP 1: SCORE PREDICTIONS")
    with _job_marker(f"{prefix}score_predictions") as job:
        try:
            run_score_predictions(run_id=rid)
        except Exception as exc:
            failures.append(f"score_predictions ({type(exc).__name__}: {exc})")
            job.fail()
            logger.warning("Scoring past predictions failed; continuing model pipeline.", exc_info=True)

    logger.info(">>> STEP 2: TRAIN / PREDICT")
    with _job_marker(f"{prefix}train_models") as job:
        _preds, report = train_and_predict_with_report(run_id=rid, score_first=False)
        not_trained = training_failures(report)
        if not_trained:
            failures += not_trained
            job.fail()

    logger.info(">>> STEP 3: QA")
    with _job_marker(f"{prefix}qa_checks"):
        run_qa(run_id=rid, expect_predictions=True)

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
    args = parser.parse_args(require_market(argv))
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
