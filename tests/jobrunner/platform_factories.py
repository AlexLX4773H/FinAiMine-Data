"""Fixture Delta warehouse and config store builder for platform API tests."""

import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import write_deltalake

from jobrunner.platform.warehouse import TABLES

FIRST_SESSION = "2023-09-01"
LAST_SESSION = "2026-12-09"
LAST_NAV_DATE = "2026-12-08"

STRING, DOUBLE, BIGINT, BOOLEAN = pa.string(), pa.float64(), pa.int64(), pa.bool_()

STOCK_FEATURES_SCHEMA = pa.schema(
    [
        ("ticker", STRING),
        ("date", STRING),
        ("open", DOUBLE),
        ("high", DOUBLE),
        ("low", DOUBLE),
        ("close", DOUBLE),
        ("volume", DOUBLE),
        ("delivery_qty", DOUBLE),
        ("delivery_pct", DOUBLE),
        ("delivery_spike", DOUBLE),
        ("sma_20", DOUBLE),
        ("sma_50", DOUBLE),
        ("sma_200", DOUBLE),
        ("macd", DOUBLE),
        ("macd_signal", DOUBLE),
        ("macd_hist", DOUBLE),
        ("rsi_14", DOUBLE),
        ("atr_14", DOUBLE),
        ("week_52_high", DOUBLE),
        ("week_52_low", DOUBLE),
        ("dist_52w", DOUBLE),
        ("volatility_20d", DOUBLE),
        ("avg_sentiment", DOUBLE),
        ("news_count", DOUBLE),
    ]
)
SENTIMENT_AGG_SCHEMA = pa.schema(
    [
        ("ticker", STRING),
        ("date", STRING),
        ("avg_sentiment", DOUBLE),
        ("news_count", BIGINT),
        ("bullish_count", BIGINT),
        ("bearish_count", BIGINT),
        ("neutral_count", BIGINT),
    ]
)
PREDICTIONS_SCHEMA = pa.schema(
    [
        ("ticker", STRING),
        ("as_of_date", STRING),
        ("current_close", DOUBLE),
        ("predicted_return", DOUBLE),
        ("implied_close", DOUBLE),
        ("baseline_return", DOUBLE),
        ("model_version", STRING),
        ("horizon", STRING),
        ("test_mae_return", DOUBLE),
        ("test_direction_accuracy", DOUBLE),
        ("baseline_mae_return", DOUBLE),
        ("baseline_direction_accuracy", DOUBLE),
        ("beats_baseline", BOOLEAN),
        ("train_end_date", STRING),
    ]
)
NEWS_SCHEMA = pa.schema(
    [
        ("ticker", STRING),
        ("headline", STRING),
        ("source", STRING),
        ("url", STRING),
        ("published_at", STRING),
        ("published_at_ist", STRING),
        ("content", STRING),
        ("sentiment_compound", DOUBLE),
        ("sentiment_label", STRING),
    ]
)
FUNDAMENTALS_SCHEMA = pa.schema(
    [
        ("ticker", STRING),
        ("period", STRING),
        ("pe_ratio", DOUBLE),
        ("market_cap", DOUBLE),
        ("dividend_yield", DOUBLE),
        ("profit_margin", DOUBLE),
    ]
)
MUTUAL_FUNDS_SCHEMA = pa.schema(
    [
        ("scheme_code", STRING),
        ("scheme_name", STRING),
        ("nav", DOUBLE),
        ("date", STRING),
    ]
)

INSTRUMENTS_SCHEMA = pa.schema([(name, STRING) for name in (
    "source", "code", "kind", "symbol", "name", "isin", "isin_alt", "series", "_run_id", "_ingested_at")])
LOGOS_SCHEMA = pa.schema([(name, STRING) for name in (
    "ticker", "logo_url", "logo_source", "source_page", "item_id", "checked_at", "_run_id")])
RELIANCE_LOGO = "https://commons.wikimedia.org/wiki/Special:FilePath/Reliance.svg?width=128"


def write_table(root: Path, key: str, rows: list[dict], schema: pa.Schema, partition_by: list[str] | None = None) -> None:
    """Write rows as a Delta table; keys a row omits become null."""
    frame = pd.DataFrame(rows, columns=schema.names)
    table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    write_deltalake(str(root / TABLES[key]), table, partition_by=partition_by, mode="overwrite")


def _sessions() -> list[str]:
    return [d.strftime("%Y-%m-%d") for d in pd.bdate_range(FIRST_SESSION, LAST_SESSION)]


def _reliance_close(day: str) -> float:
    if day <= "2025-12-09":
        return 1600.0
    if day <= "2026-11-09":
        return 2000.0
    if day <= "2026-12-02":
        return 2400.0
    if day <= "2026-12-08":
        return 2900.0
    return 2936.25


def _stock_feature_rows() -> list[dict]:
    rows: list[dict] = []
    for day in _sessions():
        last = day == LAST_SESSION
        series = [
            ("^NSEI", 20100.0 if last else 20000.0, None, None),
            ("RELIANCE.NS", _reliance_close(day), 60.0 if last else 37.5, 1.6 if last else 1.0),
            ("TCS.NS", 3800.0, 48.0 if last else 40.0, 1.2 if last else 1.0),
            ("INFY.NS", None if last else 1500.0, None, None),
            ("WIPRO.NS", 500.0, None, None),
        ]
        for ticker, close, delivery_pct, delivery_spike in series:
            row = {
                "ticker": ticker,
                "date": day,
                "close": close,
                "delivery_pct": delivery_pct,
                "delivery_spike": delivery_spike,
            }
            if close is not None:
                row.update(open=close, high=close * 1.01, low=close * 0.99, volume=1_000_000.0)
            if ticker == "RELIANCE.NS" and last:
                row.update(rsi_14=64.8, sma_200=2100.0)
                row.update(week_52_high=3000.0, week_52_low=1500.0, dist_52w=0.9575, volatility_20d=0.2)
            rows.append(row)
    return rows


def _prediction_rows() -> list[dict]:
    common = dict(
        current_close=2936.25,
        implied_close=2948.58,
        test_direction_accuracy=0.541,
        baseline_direction_accuracy=0.503,
        beats_baseline=True,
        baseline_return=0.0005,
        test_mae_return=0.0112,
        baseline_mae_return=0.0125,
        model_version="v1",
        horizon="1-session",
        train_end_date="2026-06-30",
    )
    return [
        {"ticker": "RELIANCE.NS", "as_of_date": "2026-12-08", "predicted_return": 0.0042, **common},
        {"ticker": "RELIANCE.NS", "as_of_date": "2026-12-09", "predicted_return": 0.0042, **common},
        {"ticker": "TCS.NS", "as_of_date": "2026-12-09", "predicted_return": -0.0031, **common},
    ]


def _sentiment_rows() -> list[dict]:
    reliance_days = [d.strftime("%Y-%m-%d") for d in pd.bdate_range(end=LAST_SESSION, periods=14)]
    rows = [
        {
            "ticker": "RELIANCE.NS",
            "date": day,
            "avg_sentiment": 0.2,
            "news_count": 4,
            "bullish_count": 2,
            "bearish_count": 1,
            "neutral_count": 1,
        }
        for day in reliance_days
    ]
    rows.append(
        {
            "ticker": "TCS.NS",
            "date": LAST_SESSION,
            "avg_sentiment": 0.6,
            "news_count": 1,
            "bullish_count": 1,
            "bearish_count": 0,
            "neutral_count": 0,
        }
    )
    return rows


def _news_rows() -> list[dict]:
    body = "Reliance Industries reported strong quarterly numbers across retail and energy. "
    html_content = "<p>" + (body * 10)[:593] + "</p>"
    assert len(html_content) == 600

    def row(ticker: str, day: str, url: str, label: str, compound: float, content: str | None) -> dict:
        return {
            "ticker": ticker,
            "headline": f"{ticker.removesuffix('.NS')} headline {day}",
            "source": "Fixture Wire",
            "url": url,
            "published_at": f"{day}T05:00:00+00:00",
            "published_at_ist": f"{day}T10:30:00+05:30",
            "content": content,
            "sentiment_compound": compound,
            "sentiment_label": label,
        }

    return [
        row("RELIANCE.NS", "2026-12-09", "https://news.example/a", "Bullish", 0.6, html_content),
        row("TCS.NS", "2026-12-09", "https://news.example/a", "Bullish", 0.6, html_content),
        row("RELIANCE.NS", "2026-12-08", "https://news.example/b", "Bearish", -0.4, "Short plain text."),
        row("RELIANCE.NS", "2026-12-05", "https://news.example/c", "Neutral", 0.0, "Another short text."),
        row("RELIANCE.NS", "2026-12-03", "https://news.example/d", "Mixed", 0.05, "Mixed signals."),
    ]


def _fundamentals_rows() -> list[dict]:
    return [
        {
            "ticker": "RELIANCE.NS",
            "period": "FY2025",
            "pe_ratio": 22.0,
            "market_cap": 1.8e13,
            "dividend_yield": 0.40,
            "profit_margin": 8.5,
        },
        {
            "ticker": "RELIANCE.NS",
            "period": "FY2026",
            "pe_ratio": 24.1,
            "market_cap": 1.98e13,
            "dividend_yield": 0.45,
            "profit_margin": 9.1,
        },
    ]


def _fund_rows() -> list[dict]:
    rows: list[dict] = []
    for day in pd.bdate_range("2021-12-10", LAST_NAV_DATE):
        iso = day.strftime("%Y-%m-%d")
        nav = 100.0 if iso <= "2023-12-08" else 133.1
        rows.append(
            {"scheme_code": "120716", "scheme_name": "UTI Nifty 50 Index Fund - Direct Growth", "nav": nav, "date": iso}
        )
    for day in pd.bdate_range("2026-01-02", LAST_NAV_DATE):
        iso = day.strftime("%Y-%m-%d")
        rows.append({"scheme_code": "119551", "scheme_name": "Short History Fund - Direct Growth", "nav": 10.0, "date": iso})
        rows.append({"scheme_code": "100000", "scheme_name": "Disabled Fund - Direct Growth", "nav": 50.0, "date": iso})
    return rows


def _instrument_rows() -> list[dict]:
    def row(source, code, kind, symbol, name, isin, isin_alt=None):
        return {"source": source, "code": code, "kind": kind, "symbol": symbol, "name": name, "isin": isin,
                "isin_alt": isin_alt, "_ingested_at": "2026-12-09T13:00:00+00:00"}

    return [
        row("nse_equity", "RELIANCE", "EQUITY", "RELIANCE", "Reliance Industries Limited", "INE002A01018"),
        row("nse_equity", "TCS", "EQUITY", "TCS", "Tata Consultancy Services Limited", "INE467B01029"),
        row("nse_equity", "INFY", "EQUITY", "INFY", "Infosys Limited", "INE009A01021"),
        row("nse_equity", "ITC", "EQUITY", "ITC", "ITC Limited", "INE154A01025"),
        row("nse_etf", "NIFTYBEES", "ETF", "NIFTYBEES", "Nippon India ETF Nifty 50 BeES", "INF204KB14I2"),
        row("bse", "500325", "EQUITY", "RELIANCE", "Reliance Industries Ltd", "INE002A01018"),
        row("bse", "500166", "EQUITY", "GOODRICKE", "Goodricke Group Ltd", "INE300A01016"),
        row("bse", "599999", "EQUITY", "TCS", "Another TCS Company Ltd", "INE144J01027"),
        row("amfi", "120716", "MUTUALFUND", None, "UTI Nifty 50 Index Fund - Direct Plan - Growth", "INF789F01XA0"),
        row("amfi", "120717", "MUTUALFUND", None, "UTI Nifty 50 Index Fund - Regular Plan - Growth", "INF879O01019",
            "INF879O01027"),
        row("amfi", "999001", "MUTUALFUND", None, "Nippon India ETF Nifty 50 BeES", "INF204KB14I2"),
    ]


def make_warehouse(root: Path) -> None:
    write_table(root, "gold_stock_features", _stock_feature_rows(), STOCK_FEATURES_SCHEMA, ["ticker"])
    write_table(root, "gold_sentiment_agg", _sentiment_rows(), SENTIMENT_AGG_SCHEMA, ["ticker"])
    write_table(root, "gold_predictions", _prediction_rows(), PREDICTIONS_SCHEMA)
    write_table(root, "silver_news", _news_rows(), NEWS_SCHEMA, ["ticker"])
    write_table(root, "silver_fundamentals", _fundamentals_rows(), FUNDAMENTALS_SCHEMA, ["ticker"])
    write_table(root, "silver_mutual_funds", _fund_rows(), MUTUAL_FUNDS_SCHEMA)
    write_table(root, "bronze_instruments", _instrument_rows(), INSTRUMENTS_SCHEMA)
    write_table(root, "silver_company_logos", [{"ticker": "RELIANCE.NS", "logo_url": RELIANCE_LOGO},
                                               {"ticker": "TCS.NS", "logo_url": None},
                                               {"ticker": "INFY.NS", "logo_url": "javascript:alert(1)"}], LOGOS_SCHEMA)


def make_config_store(root: Path) -> None:
    universe = {
        "schema_version": 1,
        "stocks": [
            {"ticker": "RELIANCE.NS", "enabled": True, "name": "Reliance Industries"},
            {"ticker": "TCS.NS", "enabled": True, "name": "Tata Consultancy Services"},
            {"ticker": "INFY.NS", "enabled": True, "name": "Infosys"},
            {"ticker": "WIPRO.NS", "enabled": False, "name": "Wipro"},
            {"ticker": "HDFCBANK.NS", "enabled": True, "name": "HDFC Bank"},
        ],
        "indices": [{"ticker": "^NSEI", "enabled": True, "name": "Nifty 50"}],
        "mutual_funds": [
            {"scheme_code": "120716", "enabled": True},
            {"scheme_code": "119551", "enabled": True},
            {"scheme_code": "100000", "enabled": False},
        ],
    }
    root.mkdir(parents=True, exist_ok=True)
    (root / "universe.json").write_text(json.dumps(universe, indent=2), encoding="utf-8")
