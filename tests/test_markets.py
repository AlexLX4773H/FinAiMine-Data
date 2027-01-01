from datetime import time
from pathlib import Path

import pandas as pd
import pytest

from config.markets import IN, US, get_market, market_from_query
from etl.meta import attach_meta


@pytest.mark.parametrize("value", [None, "", "  ", " in "])
def test_india_default(load_settings, tmp_path, value):
    cfg = load_settings({"MARKET": value})
    root = tmp_path / "wh"
    assert (cfg.MARKET, cfg.CURRENCY) == ("IN", "INR")
    assert list(cfg.TABLE_PATHS) == (
        "bronze_prices bronze_prices_intraday bronze_bhavcopy bronze_news bronze_fundamentals "
        "bronze_mutual_funds bronze_instruments bronze_shareholding bronze_financial_results bronze_company_profile "
        "bronze_fx_rates bronze_annual_statements "
        "silver_prices silver_news silver_fundamentals silver_mutual_funds silver_company_logos silver_shareholding "
        "silver_financial_results silver_company_profile silver_fund_nav_cache silver_fx_rates gold_stock_features gold_sentiment_agg "
        "gold_predictions gold_prediction_guesses gold_prediction_outcomes gold_prediction_backtests "
        "gold_portfolio_summary gold_piotroski_scores gold_magic_formula_ranks operations_stocks"
    ).split()
    for key, path in cfg.TABLE_PATHS.items():
        relative = Path(*key.split("_", 1))
        assert path == str(root / relative)
        assert cfg.BACKUP_TABLE_PATHS["backup_" + key] == str(root / "_backup" / relative)
    assert cfg.TRACKING_REQUESTS_PATH == root / "operations/tracking_requests"
    assert not list(root.glob("us_*"))


def test_invalid_market(load_settings, tmp_path):
    with pytest.raises(ValueError, match="UK"):
        load_settings({"MARKET": "UK"})
    assert not (tmp_path / "wh").exists()


def test_us_paths(load_settings, tmp_path):
    cfg = load_settings({"MARKET": " us ", "BACKUP_WAREHOUSE_PATH": str(tmp_path / "bak")})
    root = tmp_path / "wh"
    assert (cfg.MARKET, cfg.CURRENCY) == ("US", "USD")
    assert cfg.TABLE_PATHS["bronze_prices"] == str(root / "us_bronze/prices")
    assert cfg.BACKUP_TABLE_PATHS["backup_bronze_prices"] == str(tmp_path / "bak/us_bronze/prices")
    assert cfg.TRACKING_REQUESTS_PATH == root / "us_operations/tracking_requests"
    assert len(cfg.TABLE_PATHS) == 28
    assert not any(s in k for k in cfg.TABLE_PATHS for s in ("bhavcopy", "mutual_funds", "fund_nav_cache"))
    assert {p.name for p in root.iterdir()} == {"us_bronze", "us_silver", "us_gold"}


@pytest.mark.parametrize("market", [IN, US])
def test_profile_and_metadata(load_settings, market):
    assert get_market(market.id) is market_from_query(market.query) is market
    load_settings({"MARKET": market.id})
    df = attach_meta(pd.DataFrame({"ticker": ["ABC.NS"]}), "test")
    assert df.loc[0, "market"] == market.id
    assert df.loc[0, "currency"] == market.currency
    assert df.loc[0, "symbol"] == ("ABC" if market == IN else "ABC.NS")
    assert market.last_bar_complete == (time(15) if market == IN else time(15, 30))
    with pytest.raises(ValueError):
        market_from_query("uk")
