"""An app with both countries' data, for the tests of US stocks in the web app (``world`` is a pytest fixture)."""

import json
import re
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pytest
from deltalake import write_deltalake
from fastapi.testclient import TestClient

from config.markets import IN, US
from jobrunner import tracking
from jobrunner.config import Settings
from jobrunner.country import today_ist, today_new_york
from jobrunner.db import Db
from jobrunner.intraday_live import IntradayLiveService
from jobrunner.main import create_app
from jobrunner.platform.warehouse import TABLES, Warehouse
from tests.jobrunner.platform_factories import (
    FUNDAMENTALS_SCHEMA,
    NEWS_SCHEMA,
    SENTIMENT_AGG_SCHEMA,
    STOCK_FEATURES_SCHEMA,
    make_config_store,
    make_warehouse,
)

PASSWORD = "test-password-123"
DASH_HOST = "dashboard.example.com"
UI = {"X-FinAiMine-Session-Scope": "ui"}
WRITE = {"X-Requested-With": "FinAiMine"}
CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')
LAST = "2026-12-08"  # the US is a session behind India's 2026-12-09
S, D, B = pa.string(), pa.float64(), pa.bool_()

RESULTS_SCHEMA = pa.schema([
    ("ticker", S), ("filing_id", S), ("published_at", S), ("revision", S), ("source", S), ("period_start", S),
    ("period_end", S), ("period_type", S), ("consolidated", B), ("total_income", D), ("profit", D), ("face_value", D),
    ("equity", D), ("owners_equity", D), ("total_debt", D), ("coverage", S),
])
PROFILE_SCHEMA = pa.schema([
    ("ticker", S), ("as_of_date", S), ("_ingested_at", S), ("source", S), ("sector", S), ("industry", S),
    ("basic_industry", S), ("issued_shares", D), ("face_value", D), ("market_cap", D),
])
US_NEWS_SCHEMA = NEWS_SCHEMA.append(pa.field("published_at_local", S))
US_FUNDAMENTALS_SCHEMA = FUNDAMENTALS_SCHEMA.append(pa.field("source", S)).append(pa.field("eps", D))
OWNERS_SCHEMA = pa.schema([("ticker", S), ("as_of_date", S), ("insiders_pct", D), ("institutions_pct", D),
                           ("source", S)])
US_FEATURES_SCHEMA = pa.schema([f for f in STOCK_FEATURES_SCHEMA if not f.name.startswith("delivery")])
GUESS_SCHEMA = pa.schema([(n, D if n in ("origin_close", "predicted_return", "implied_close") else S) for n in (
    "guess_id", "model_id", "ticker", "as_of_date", "horizon", "issued_at", "origin_close", "predicted_return",
    "implied_close", "direction", "target_date_est")])

# Apple's quarters end on a Saturday, and its fourth is worked out from the year.
AAPL_QUARTERS = [
    ("2025-06-29", "2025-09-27", "2025-10-31", "derived", 102.0, 27.0),
    ("2025-09-28", "2025-12-27", "2026-01-30", "10-Q", 143.0, 42.0),
    ("2025-12-28", "2026-03-28", "2026-05-01", "10-Q", 111.0, 29.0),
    ("2026-03-29", "2026-06-27", "2026-07-31", "10-Q", 109.0, 30.0),
    ("2026-06-28", "2026-09-26", "2026-11-03", "derived", 114.0, 31.0),
]


def write_us(root: Path, key: str, rows: list[dict], schema: pa.Schema) -> None:
    table = pa.Table.from_pandas(pd.DataFrame(rows, columns=schema.names), schema=schema, preserve_index=False)
    write_deltalake(str(root / (US.db_prefix + TABLES[key])), table, mode="overwrite")


def results_rows(source="SEC") -> list[dict]:
    rows = [dict(ticker="AAPL", filing_id=f"q{end}", published_at=filed, revision=form, source=source,
                 period_start=start, period_end=end, period_type="quarter", consolidated=True, total_income=income,
                 profit=profit, coverage="complete")
            for start, end, filed, form, income, profit in AAPL_QUARTERS]
    rows += [dict(ticker="AAPL", filing_id=f"y{end}", published_at=filed, revision="10-K", source=source,
                  period_start=start, period_end=end, period_type="year", consolidated=True, total_income=income,
                  profit=profit, coverage="complete")
             for start, end, filed, income, profit in [("2024-09-29", "2025-09-27", "2025-10-31", 416.0, 112.0),
                                                       ("2025-09-28", "2026-09-26", "2026-11-03", 477.0, 132.0)]]
    return rows


def make_us_warehouse(root: Path) -> None:
    days = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2025-12-01", LAST)]
    write_us(root, "gold_stock_features", [
        dict(ticker=t, date=d, open=c, high=c + 1, low=c - 1, close=c + (2.0 if d == LAST else 0.0), volume=1e6,
             rsi_14=55.0)
        for t, c in (("^GSPC", 6000.0), ("AAPL", 300.0), ("BRK-B", 500.0)) for d in days], US_FEATURES_SCHEMA)
    write_us(root, "gold_sentiment_agg", [dict(ticker="AAPL", date=LAST, avg_sentiment=0.4, news_count=2,
                                               bullish_count=1, bearish_count=0, neutral_count=1)],
             SENTIMENT_AGG_SCHEMA)
    write_us(root, "silver_fundamentals", [
        dict(ticker="AAPL", period="TTM", pe_ratio=33.0, market_cap=3020.0, dividend_yield=0.3, profit_margin=27.0,
             source="yfinance", eps=9.0),
        dict(ticker="BRK-B", period="TTM", pe_ratio=16.0, market_cap=1000.0, source="yfinance", eps=35.0),
    ], US_FUNDAMENTALS_SCHEMA)
    write_us(root, "silver_company_profile", [
        dict(ticker="AAPL", as_of_date=LAST, source="yahoo", sector="Technology", industry="Consumer Electronics",
             issued_shares=10.0, market_cap=3020.0)], PROFILE_SCHEMA)
    write_us(root, "silver_financial_results", results_rows(), RESULTS_SCHEMA)
    write_us(root, "silver_shareholding", [
        dict(ticker="AAPL", as_of_date="2026-12-01", insiders_pct=1.7, institutions_pct=66.5, source="yahoo"),
        dict(ticker="AAPL", as_of_date=LAST, insiders_pct=None, institutions_pct=107.844, source="yahoo"),
    ], OWNERS_SCHEMA)
    write_us(root, "silver_news", [
        # 9 December in India is still the evening of the 8th in New York.
        dict(ticker="AAPL", headline="Apple evening", source="Wire", url="https://news.example/us1",
             published_at="2026-12-09T01:30:00+00:00", published_at_ist="2026-12-09T07:00:00+05:30",
             published_at_local="2026-12-08T20:30:00-05:00", sentiment_label="Bullish", sentiment_compound=0.5),
        dict(ticker="AAPL", headline="Apple summer", source="Wire", url="https://news.example/us2",
             published_at="2026-07-01T14:00:00+00:00", published_at_ist="2026-07-01T19:30:00+05:30",
             published_at_local="2026-07-01T10:00:00-04:00"),
    ], US_NEWS_SCHEMA)
    write_us(root, "gold_prediction_guesses", [
        dict(guess_id="g1", model_id="pooled-gb", ticker="AAPL", as_of_date=LAST, horizon="1D",
             issued_at="2026-12-09T02:00:00+00:00", origin_close=302.0, predicted_return=0.01, implied_close=305.02,
             direction="UP", target_date_est="2026-12-09")], GUESS_SCHEMA)


def make_us_config(root: Path) -> None:
    (root / "us").mkdir(parents=True, exist_ok=True)
    (root / "us" / "universe.json").write_text(json.dumps({
        "schema_version": 1,
        "stocks": [{"ticker": "AAPL", "name": "Apple Inc.", "cik": "320193"},
                   {"ticker": "BRK-B", "name": "Berkshire Hathaway Inc."},
                   {"ticker": "GONE", "name": "Switched Off", "enabled": False}],
        "indices": [{"ticker": "^GSPC", "name": "S&P 500"}],
    }, indent=2), encoding="utf-8")


def no_network(*args, **kwargs):
    raise AssertionError("a test reached for Yahoo")


@pytest.fixture
def world(tmp_path, monkeypatch, fake_queue, fake_scheduler, fake_sql):
    """An app with both countries' tables and lists, users of every role and a public dashboard host."""
    root, config = tmp_path / "wh", tmp_path / "config_store"  # the folders tests/conftest.py points settings at
    make_warehouse(root)
    make_us_warehouse(root)
    make_config_store(config)
    make_us_config(config)
    monkeypatch.setattr(tracking, "yf", SimpleNamespace(Search=no_network))
    settings = Settings(
        password=PASSWORD, secret_key="s" * 40, state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2], log_retention_days=90, lock_wait_s=600, spark_master_ui_url="",
        server_host="localhost", username="admin", dashboard_hosts=(DASH_HOST,),
        return_origins=(f"https://{DASH_HOST}",), viewer_predictions=True)
    database = Db(settings.db_path)
    database.init()
    quiet = datetime(2026, 12, 13, 12, tzinfo=timezone.utc)  # a Sunday
    live = {m.id: IntradayLiveService(fetcher=no_network, now_fn=lambda: quiet, market=m, live_enabled_fn=lambda: True,
                                      table_path=tmp_path / m.id / "bars", prices_path=tmp_path / m.id / "prices",
                                      lock_path=tmp_path / f"{m.id}.lock") for m in (IN, US)}
    app = create_app(settings, queue=fake_queue, scheduler=fake_scheduler, db=database, sql_engine=fake_sql,
                     warehouse=Warehouse(root), config_store_path=config, start_background=False,
                     intraday_live=live["IN"], us_intraday_live=live["US"])
    app.dependency_overrides[today_ist] = lambda: date(2026, 12, 9)
    app.dependency_overrides[today_new_york] = lambda: date(2026, 12, 8)
    for role in ("viewer", "reader", "writer", "contributor"):
        app.state.users.create(f"{role}1", role, PASSWORD)
    clients = {}

    def client(role: str, public: bool = False) -> TestClient:
        if (role, public) not in clients:
            clients[role, public] = login(app, "admin" if role == "admin" else f"{role}1", public)
        return clients[role, public]

    return SimpleNamespace(app=app, db=database, root=root, config=config, client=client, settings=settings)


def login(app, username: str, public: bool = False) -> TestClient:
    base = f"https://{DASH_HOST}" if public else "http://localhost"
    c = TestClient(app, base_url=base, headers={**UI, "Origin": base})
    token = CSRF_RE.search(c.get("/ui/login").text)[1]
    r = c.post("/ui/login", data={"username": username, "password": PASSWORD, "csrf_token": token},
               follow_redirects=False)
    assert r.status_code == 303 or (r.status_code == 200 and "Signed in" in r.text), r.text[-500:]
    return c


def workspace_login(world, username: str) -> TestClient:
    c = TestClient(world.app)
    token = CSRF_RE.search(c.get("/login").text)[1]
    assert c.post("/login", data={"username": username, "password": PASSWORD, "csrf_token": token},
                  follow_redirects=False).status_code == 303
    c.csrf = CSRF_RE.search(c.get("/").text)[1]
    return c
