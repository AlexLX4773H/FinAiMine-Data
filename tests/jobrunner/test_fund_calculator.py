"""Tests for Funds Calculator search, sibling pairing, caching, limits, and FastAPI routes."""

from datetime import date, datetime, timezone
import json
import re
from pathlib import Path

import httpx
import pandas as pd
import pyarrow as pa
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from jobrunner.auth import make_need
from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.main import create_app
from jobrunner.pages import Web
from jobrunner.platform.fund_calculator import (
    CalculatorBadRequest,
    CalculatorRateLimited,
    CalculatorUnknownScheme,
    FundCalculatorService,
    _parse_mfapi_payload,
    search_schemes,
)
from jobrunner.platform.fund_calculator_routes import _today_ist, register_fund_calculator
from jobrunner.platform.fund_nav_store import read_scheme_nav, upsert_scheme_nav
from jobrunner.platform.universe import load_universe
from jobrunner.platform.warehouse import Warehouse
from tests.jobrunner.platform_factories import INSTRUMENTS_SCHEMA, MUTUAL_FUNDS_SCHEMA, make_config_store, write_table

TEST_PASSWORD = "test-password-123"
CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')
TODAY = date(2026, 12, 28)
NOW_UTC = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)

def _seed_instruments(wh_root: Path, rows: list[dict[str, object]]) -> None:
    write_table(wh_root, "bronze_instruments", rows, INSTRUMENTS_SCHEMA)


def _seed_mutual_funds(wh_root: Path, rows: list[dict[str, object]]) -> None:
    write_table(wh_root, "silver_mutual_funds", rows, MUTUAL_FUNDS_SCHEMA)


def _sample_instruments() -> list[dict[str, object]]:
    return [
        # Clear Direct / Regular growth pair
        {"source": "amfi", "kind": "MUTUALFUND", "code": "120503", "symbol": "", "name": "Axis Bluechip Fund - Direct Plan - Growth", "isin": "INF846K01DP8", "isin_alt": "", "_ingested_at": "2026-12-20"},
        {"source": "amfi", "kind": "MUTUALFUND", "code": "119551", "symbol": "", "name": "Axis Bluechip Fund - Regular Plan - Growth", "isin": "INF846K01164", "isin_alt": "", "_ingested_at": "2026-12-20"},
        # Tracked fund (will be placed in universe.json)
        {"source": "amfi", "kind": "MUTUALFUND", "code": "122639", "symbol": "", "name": "Parag Parikh Flexi Cap Fund - Direct Plan - Growth", "isin": "INF879O01027", "isin_alt": "", "_ingested_at": "2026-12-20"},
        {"source": "amfi", "kind": "MUTUALFUND", "code": "122640", "symbol": "", "name": "Parag Parikh Flexi Cap Fund - Regular Plan - Growth", "isin": "INF879O01019", "isin_alt": "", "_ingested_at": "2026-12-20"},
        # Ambiguous Direct pair (two Regular candidates with same normalized key -> no auto sibling)
        {"source": "amfi", "kind": "MUTUALFUND", "code": "130001", "symbol": "", "name": "Example Equity Fund - Direct Plan - Growth", "isin": "INF000K01A01", "isin_alt": "", "_ingested_at": "2026-12-20"},
        {"source": "amfi", "kind": "MUTUALFUND", "code": "130002", "symbol": "", "name": "Example Equity Fund - Regular Plan - Growth", "isin": "INF000K01A02", "isin_alt": "", "_ingested_at": "2026-12-20"},
        {"source": "amfi", "kind": "MUTUALFUND", "code": "130003", "symbol": "", "name": "Example Equity Fund - Regular - Growth", "isin": "INF000K01A03", "isin_alt": "", "_ingested_at": "2026-12-20"},
        # IDCW payout vs reinvestment must NOT cross-pair
        {"source": "amfi", "kind": "MUTUALFUND", "code": "140001", "symbol": "", "name": "Sample Debt Fund - Direct Plan - IDCW Payout", "isin": "INF000K02A01", "isin_alt": "", "_ingested_at": "2026-12-20"},
        {"source": "amfi", "kind": "MUTUALFUND", "code": "140002", "symbol": "", "name": "Sample Debt Fund - Regular Plan - IDCW Reinvestment", "isin": "INF000K02A02", "isin_alt": "", "_ingested_at": "2026-12-20"},
        # Same ISIN must NOT auto-pair
        {"source": "amfi", "kind": "MUTUALFUND", "code": "150001", "symbol": "", "name": "Twin ISIN Fund - Direct Plan - Growth", "isin": "INF000K03A01", "isin_alt": "", "_ingested_at": "2026-12-20"},
        {"source": "amfi", "kind": "MUTUALFUND", "code": "150002", "symbol": "", "name": "Twin ISIN Fund - Regular Plan - Growth", "isin": "INF000K03A01", "isin_alt": "", "_ingested_at": "2026-12-20"},
        # Non-AMFI equity row must be excluded
        {"source": "nse_eq", "kind": "EQUITY", "code": "120503", "symbol": "AXISBANK", "name": "Axis Bank Limited", "isin": "INE238A01034", "isin_alt": "", "_ingested_at": "2026-12-20"},
    ]


def _make_config(root: Path, funds: list[str]) -> None:
    make_config_store(root)
    uni_path = root / "universe.json"
    uni = json.loads(uni_path.read_text(encoding="utf-8"))
    uni["mutual_funds"] = [{"scheme_code": c, "enabled": True} for c in funds]
    uni_path.write_text(json.dumps(uni), encoding="utf-8")


def _mfapi_json(code: str, data: list[dict[str, str]]) -> httpx.Response:
    return httpx.Response(
        200,
        json={"meta": {"scheme_code": int(code)}, "data": data, "status": "SUCCESS"},
    )


def test_search_ranking_and_sibling_rules(tmp_path: Path) -> None:
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    _seed_instruments(wh_root, _sample_instruments())
    _make_config(cfg_root, ["122639"])
    wh = Warehouse(wh_root, recheck_s=0)
    uni = load_universe(cfg_root, wh)

    # Exact code match
    res = search_schemes(wh, uni, "120503")
    assert len(res.schemes) == 1
    axis = res.schemes[0]
    assert axis.code == "120503"
    assert axis.plan == "direct"
    assert axis.option == "growth"
    assert axis.sibling_code == "119551"

    # Tracked scheme ranks ahead of untracked in the same match tier
    flexi = search_schemes(wh, uni, "growth", limit=20)
    codes = [s.code for s in flexi.schemes]
    assert codes[0] == "122639"

    # Ambiguous sibling gets no automatic pairing
    amb = search_schemes(wh, uni, "130001").schemes[0]
    assert amb.sibling_code is None

    # IDCW payout vs reinvestment do not cross-pair
    idcw = search_schemes(wh, uni, "140001").schemes[0]
    assert idcw.sibling_code is None

    # Same ISIN does not auto-pair
    twin = search_schemes(wh, uni, "150001").schemes[0]
    assert twin.sibling_code is None


def test_parse_mfapi_drops_conflicting_duplicates_and_invalid_values() -> None:
    raw = json.dumps({
        "meta": {"scheme_code": 120503},
        "data": [
            {"date": "01-01-2025", "nav": "100.00"},
            {"date": "01-01-2025", "nav": "100.00"},  # identical duplicate -> collapse
            {"date": "02-01-2025", "nav": "101.00"},
            {"date": "02-01-2025", "nav": "102.00"},  # conflicting -> drop + warn
            {"date": "03-01-2025", "nav": "0"},       # nonpositive -> reject
            {"date": "04-01-2025", "nav": "NaN"},     # nonfinite -> reject
            {"date": "01-01-2027", "nav": "150.00"},  # future -> reject
        ],
    }).encode("utf-8")
    points, warning = _parse_mfapi_payload(raw, "120503", TODAY)
    assert points == [("2025-01-01", 100.0)]
    assert warning is not None and "conflicting" in warning.lower()


def test_nav_source_priority_cache_stale_and_rate_limit(tmp_path: Path) -> None:
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    _seed_instruments(wh_root, _sample_instruments())
    _make_config(cfg_root, ["122639"])
    _seed_mutual_funds(
        wh_root,
        [
            {"scheme_code": "122639", "scheme_name": "Parag Parikh", "nav": 60.0, "date": "2024-01-02", "market": "IN", "currency": "INR", "source": "mfapi", "_run_id": "r1", "_ingested_at": "2026-12-28", "ticker": None, "symbol": None, "nav_change": None, "_transformed_at": "2026-12-28"},
            {"scheme_code": "122639", "scheme_name": "Parag Parikh", "nav": 80.0, "date": "2026-12-24", "market": "IN", "currency": "INR", "source": "mfapi", "_run_id": "r1", "_ingested_at": "2026-12-28", "ticker": None, "symbol": None, "nav_change": None, "_transformed_at": "2026-12-28"},
        ],
    )
    wh = Warehouse(wh_root, recheck_s=0)
    uni = load_universe(cfg_root, wh)

    calls: list[str] = []
    fail_mode = {"fail": False}

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if fail_mode["fail"]:
            return httpx.Response(503)
        code = request.url.path.rstrip("/").split("/")[-1]
        return _mfapi_json(code, [
            {"date": "02-01-2024", "nav": "40.50"},
            {"date": "24-12-2026", "nav": "55.25"},
        ])

    service = FundCalculatorService(
        transport=httpx.MockTransport(handler),
        wall_clock=lambda: NOW_UTC,
        rate_limit=2,
    )

    # 1. Tracked warehouse hit -> zero network calls.
    wh_resp = service.fetch_nav(wh, uni, codes=["122639"], start_str="2024-01-01", end_str="2026-12-28", today=TODAY, account_id="u1")
    assert wh_resp.schemes[0].source == "warehouse"
    assert wh_resp.schemes[0].status == "ok"
    assert calls == []

    # 2. Untracked scheme -> hits api.mfapi.in and caches result.
    live_resp = service.fetch_nav(wh, uni, codes=["120503"], start_str="2024-01-01", end_str="2026-12-28", today=TODAY, account_id="u1")
    assert live_resp.schemes[0].source == "mfapi"
    assert len(calls) == 1
    assert read_scheme_nav("120503", table_path=wh_root / "silver/fund_nav_cache").points == (
        ("2024-01-02", 40.5),
        ("2026-12-24", 55.25),
    )

    # 3. Second call -> served from cache (no upstream call, no rate-limit spend).
    cache_resp = service.fetch_nav(wh, uni, codes=["120503"], start_str="2024-01-01", end_str="2026-12-28", today=TODAY, account_id="u1")
    assert cache_resp.schemes[0].source == "cache"
    assert len(calls) == 1

    # 4. Stale fallback when upstream fails on an older cache entry.
    upsert_scheme_nav(
        "119551",
        [("2024-01-02", 30.0)],
        fetched_at="2026-12-20T00:00:00+00:00",
        table_path=wh_root / "silver/fund_nav_cache",
    )
    fail_mode["fail"] = True
    stale_resp = service.fetch_nav(wh, uni, codes=["119551"], start_str="2020-01-01", end_str="2026-12-28", today=TODAY, account_id="u1")
    assert stale_resp.schemes[0].status == "stale"
    assert stale_resp.schemes[0].source == "cache"
    assert stale_resp.schemes[0].message is not None

    # 5. Rate limit on third uncached fetch within the same minute for the same account.
    with pytest.raises(CalculatorRateLimited) as exc_info:
        service.fetch_nav(wh, uni, codes=["130001"], start_str="2024-01-01", end_str="2026-12-28", today=TODAY, account_id="u1")
    assert exc_info.value.retry_after_s >= 1

    # Validation checks
    with pytest.raises(CalculatorUnknownScheme):
        service.fetch_nav(wh, uni, codes=["999999"], start_str="2024-01-01", end_str="2026-12-28", today=TODAY, account_id="u2")
    with pytest.raises(CalculatorBadRequest):
        service.fetch_nav(wh, uni, codes=["120503", "120503"], start_str="2024-01-01", end_str="2026-12-28", today=TODAY, account_id="u2")
    with pytest.raises(CalculatorBadRequest):
        service.fetch_nav(wh, uni, codes=["120503"], start_str="2026-12-28", end_str="2024-01-01", today=TODAY, account_id="u2")
    with pytest.raises(CalculatorBadRequest):
        service.fetch_nav(wh, uni, codes=["120503"], start_str="2026-12-28", end_str="2027-01-01", today=TODAY, account_id="u2")
    with pytest.raises(CalculatorBadRequest):
        service.fetch_nav(wh, uni, codes=["abc"], start_str="2024-01-01", end_str="2026-12-28", today=TODAY, account_id="u2")


def test_http_routes_auth_and_validation(tmp_path: Path, fake_queue, fake_scheduler, fake_sql) -> None:
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    _seed_instruments(wh_root, _sample_instruments())
    _make_config(cfg_root, ["122639"])

    settings = Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="127.0.0.1",
        username="admin",
        return_origins=("http://localhost:5173",),
    )
    database = Db(settings.db_path)
    database.init()
    app = create_app(
        settings,
        queue=fake_queue,
        scheduler=fake_scheduler,
        db=database,
        sql_engine=fake_sql,
        warehouse=Warehouse(wh_root, recheck_s=0),
        config_store_path=cfg_root,
        start_background=False,
    )
    # Register calculator routes directly if Agent A has not yet wired routes.py.
    if "/api/funds/calculator/search" not in app.openapi()["paths"]:
        users = app.state.users
        web = Web(
            settings=settings, db=app.state.db, users=users, need=make_need(users),
            queue=app.state.queue, scheduler=app.state.scheduler,
            templates=app.state.templates, csrf_token=lambda _r: "",
        )
        register_fund_calculator(app, web)

    app.state.fund_calculator_service = FundCalculatorService(
        transport=httpx.MockTransport(
            lambda req: _mfapi_json("120503", [{"date": "02-01-2024", "nav": "45.0"}])
        ),
        wall_clock=lambda: NOW_UTC,
    )
    app.dependency_overrides[_today_ist] = lambda: TODAY

    # Anonymous access rejected
    anon = TestClient(app)
    assert anon.get("/api/funds/calculator/search?q=axis").status_code == 401
    assert anon.post("/api/funds/calculator/nav", json={"codes": ["120503"], "start": "2024-01-01", "end": "2026-12-28"}).status_code == 401

    # Viewer account is allowed
    client = TestClient(app)
    app.state.users.create("viewer1", "viewer", TEST_PASSWORD)
    login_page = client.get("/ui/login")
    csrf = CSRF_RE.search(login_page.text).group(1)
    r = client.post("/ui/login", data={"username": "viewer1", "password": TEST_PASSWORD, "csrf_token": csrf}, follow_redirects=False)
    assert r.status_code == 303, r.text[r.text.find("<body"):][:800]

    hdrs = {"X-FinAiMine-Session-Scope": "ui"}
    sr = client.get("/api/funds/calculator/search?q=axis", headers=hdrs)
    assert sr.status_code == 200
    assert sr.json()["schemes"][0]["code"] == "120503"

    # Reject non-JSON POST
    bad_ct = client.post(
        "/api/funds/calculator/nav",
        content="{}",
        headers={**hdrs, "Content-Type": "text/plain"},
    )
    assert bad_ct.status_code == 415

    # Reject oversized body (> 4 KiB)
    big = client.post(
        "/api/funds/calculator/nav",
        content='{"pad":"' + ("a" * 5000) + '"}',
        headers={**hdrs, "Content-Type": "application/json"},
    )
    assert big.status_code == 413

    # Valid NAV POST
    nr = client.post(
        "/api/funds/calculator/nav",
        json={"codes": ["120503"], "start": "2024-01-01", "end": "2026-12-28"},
        headers=hdrs,
    )
    assert nr.status_code == 200
    body = nr.json()
    assert body["schemes"][0]["scheme"]["code"] == "120503"
    assert body["schemes"][0]["nav"] == [{"date": "2024-01-02", "nav": 45.0}]


def test_empty_window_returns_unavailable_with_plain_message_without_refetching_fresh_cache(tmp_path: Path) -> None:
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    _seed_instruments(wh_root, _sample_instruments())
    _make_config(cfg_root, ["122639"])
    _seed_mutual_funds(
        wh_root,
        [
            {"scheme_code": "122639", "scheme_name": "Parag Parikh", "nav": 60.0, "date": "2024-01-02", "market": "IN", "currency": "INR", "source": "mfapi", "_run_id": "r1", "_ingested_at": "2026-12-28", "ticker": None, "symbol": None, "nav_change": None, "_transformed_at": "2026-12-28"},
            {"scheme_code": "122639", "scheme_name": "Parag Parikh", "nav": 80.0, "date": "2026-12-24", "market": "IN", "currency": "INR", "source": "mfapi", "_run_id": "r1", "_ingested_at": "2026-12-28", "ticker": None, "symbol": None, "nav_change": None, "_transformed_at": "2026-12-28"},
        ],
    )
    wh = Warehouse(wh_root, recheck_s=0)
    uni = load_universe(cfg_root, wh)
    upsert_scheme_nav(
        "120503",
        [("2023-11-03", 100.0)],
        fetched_at=NOW_UTC.isoformat(),
        table_path=wh_root / "silver/fund_nav_cache",
    )

    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return _mfapi_json("119551", [{"date": "03-11-2023", "nav": "100.00"}])

    service = FundCalculatorService(transport=httpx.MockTransport(handler), wall_clock=lambda: NOW_UTC)

    # Fresh cache must NOT be refetched; empty window returns unavailable + plain message.
    cache_resp = service.fetch_nav(wh, uni, codes=["120503"], start_str="2026-12-01", end_str="2026-12-28", today=TODAY, account_id="u1")
    item = cache_resp.schemes[0]
    assert calls == []
    assert item.status == "unavailable"
    assert item.source == "cache"
    assert item.nav == []
    assert item.message == "This fund has no NAV between 1 Dec 2026 and 28 Dec 2026. Its last NAV is 3 Nov 2023."

    # Freshly fetched path applies the same rule.
    live_resp = service.fetch_nav(wh, uni, codes=["119551"], start_str="2026-12-01", end_str="2026-12-28", today=TODAY, account_id="u1")
    live_item = live_resp.schemes[0]
    assert len(calls) == 1
    assert live_item.status == "unavailable"
    assert live_item.source == "mfapi"
    assert live_item.nav == []
    assert live_item.message == "This fund has no NAV between 1 Dec 2026 and 28 Dec 2026. Its last NAV is 3 Nov 2023."

    # Warehouse path with no NAV in window (inside coverage slack) applies the same rule.
    wh_resp = service.fetch_nav(wh, uni, codes=["122639"], start_str="2026-12-26", end_str="2026-12-28", today=TODAY, account_id="u1")
    wh_item = wh_resp.schemes[0]
    assert wh_item.status == "unavailable"
    assert wh_item.source == "warehouse"
    assert wh_item.nav == []
    assert wh_item.message == "This fund has no NAV between 26 Dec 2026 and 28 Dec 2026. Its last NAV is 24 Dec 2026."


def test_option_detection_ignores_title_words_and_keeps_idcw_variants_distinct(tmp_path: Path) -> None:
    wh_root = tmp_path / "wh"
    _seed_instruments(
        wh_root,
        [
            {"source": "amfi", "kind": "MUTUALFUND", "code": "101001", "symbol": "", "name": "Example Growth Fund Direct Plan - IDCW Payout", "isin": "INF1", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "101002", "symbol": "", "name": "Example Growth Fund Regular Plan - IDCW Payout", "isin": "INF2", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "101003", "symbol": "", "name": "Example Growth Fund Regular Plan - Growth", "isin": "INF3", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "101004", "symbol": "", "name": "Example Dividend Yield Fund - Direct Plan - Growth", "isin": "INF4", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "101005", "symbol": "", "name": "Example Liquid Fund - Direct Plan - Dividend Plan-Growth Option", "isin": "INF5", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "101006", "symbol": "", "name": "Example Fund Direct Plan - Growth / IDCW", "isin": "INF6", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "101007", "symbol": "", "name": "Example Growth Fund Direct Plan - IDCW Reinvestment", "isin": "INF7", "isin_alt": "", "_ingested_at": "2026-12-20"},
        ],
    )
    wh = Warehouse(wh_root, recheck_s=0)
    by_code = {s.code: s for s in search_schemes(wh, None, "Example", limit=20).schemes}
    assert by_code["101001"].option == "idcw"
    assert by_code["101001"].sibling_code == "101002"
    assert by_code["101004"].option == "growth"
    assert by_code["101005"].option == "growth"
    assert by_code["101006"].option == "unknown"
    assert by_code["101007"].option == "idcw"
    assert by_code["101007"].sibling_code is None


def test_search_order_exact_code_then_tracked_then_relevance(tmp_path: Path) -> None:
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    _seed_instruments(
        wh_root,
        [
            {"source": "amfi", "kind": "MUTUALFUND", "code": "1", "symbol": "", "name": "Alpha Fund Growth", "isin": "INF1", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "2", "symbol": "", "name": "Example Alpha Fund Growth", "isin": "INF2", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "100", "symbol": "", "name": "100% Tracked Match Fund", "isin": "INF3", "isin_alt": "", "_ingested_at": "2026-12-20"},
            {"source": "amfi", "kind": "MUTUALFUND", "code": "1000", "symbol": "", "name": "Other Fund", "isin": "INF4", "isin_alt": "", "_ingested_at": "2026-12-20"},
        ],
    )
    _make_config(cfg_root, ["2", "100"])
    wh = Warehouse(wh_root, recheck_s=0)
    uni = load_universe(cfg_root, wh)

    res = search_schemes(wh, uni, "Alpha")
    assert [s.code for s in res.schemes] == ["2", "1"]

    res_code = search_schemes(wh, uni, "1000")
    assert res_code.schemes[0].code == "1000"


def test_search_offers_the_direct_growth_option_first(tmp_path: Path) -> None:
    names = ["Beta Fund - Direct Plan - IDCW", "Beta Fund - Regular Plan - Growth", "Beta Fund - Direct Plan - Growth Option"]
    _seed_instruments(tmp_path / "wh", [
        {"source": "amfi", "kind": "MUTUALFUND", "code": str(i), "symbol": "", "name": name, "isin": f"INF{i}",
         "isin_alt": "", "_ingested_at": "2026-12-20"} for i, name in enumerate(names, start=1)])
    _make_config(tmp_path / "cfg", ["122639"])
    wh = Warehouse(tmp_path / "wh", recheck_s=0)
    res = search_schemes(wh, load_universe(tmp_path / "cfg", wh), "Beta")
    assert [s.code for s in res.schemes] == ["3", "2", "1"]


def test_failed_lookup_without_saved_nav_in_the_window_is_unavailable(tmp_path: Path) -> None:
    wh_root = tmp_path / "wh"
    cfg_root = tmp_path / "cfg"
    _seed_instruments(wh_root, _sample_instruments())
    _make_config(cfg_root, ["122639"])
    wh = Warehouse(wh_root, recheck_s=0)
    upsert_scheme_nav("120503", [("2023-11-03", 100.0)], fetched_at="2023-11-04T00:00:00+00:00",
                      table_path=wh_root / "silver/fund_nav_cache")
    service = FundCalculatorService(
        transport=httpx.MockTransport(lambda request: httpx.Response(500)), wall_clock=lambda: NOW_UTC)
    item = service.fetch_nav(wh, load_universe(cfg_root, wh), codes=["120503"], start_str="2026-12-01",
                             end_str="2026-12-28", today=TODAY, account_id="u1").schemes[0]
    assert (item.status, item.nav) == ("unavailable", [])
    assert item.message
