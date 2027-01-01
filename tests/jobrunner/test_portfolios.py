"""Uploaded portfolios: matching holdings to the official lists, private storage, valuation and tracking requests."""

import asyncio
import json
import logging
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from deltalake import DeltaTable
from fastapi.testclient import TestClient

from config import settings as app_settings
from jobrunner import db as db_module
from jobrunner import tracking, tracking_store
from jobrunner.auth import STALE_ACCOUNT_MSG
from jobrunner.config import Settings
from jobrunner.db import (
    MIGRATIONS,
    PORTFOLIO_META_CLEANUP,
    PORTFOLIO_META_KEY_CHECK,
    SCHEMA,
    Db,
    StaleAccountError,
    TrackingDetachError,
    UserRecord,
)
from jobrunner.main import create_app
from jobrunner.platform.instruments import Query, load_instruments, match, valid_isin
from jobrunner.platform.portfolio import build_portfolio_overview
from jobrunner.platform.schemas import MatchRowIn
from jobrunner.platform.warehouse import Warehouse
from jobrunner.portfolio_seal import FORMAT_VERSION, PortfolioSealer, PortfolioUnreadable
from jobrunner.portfolio_store import Holding, PortfolioChanged, PortfolioNotFound, PortfolioStore
from jobrunner.ui_session import EXPECTED_ACCOUNT_HEADER, EXPECTED_USER_HEADER, SESSION_SCOPE_HEADER, UI_SESSION_COOKIE
from jobrunner.users import ENV_ADMIN_ACCOUNT_ID, CurrentUser
from workspace import catalog
from tests.jobrunner.platform_factories import (
    MUTUAL_FUNDS_SCHEMA,
    RELIANCE_LOGO,
    make_config_store,
    make_warehouse,
    write_table,
)
from tests.jobrunner.test_signup_and_profile import JSON_WRITE_HDR, TEST_PASSWORD, UI_ORIGIN, _login_ui, _login_ws

REL, TCS, INFY, ITC = "EQ:INE002A01018", "EQ:INE467B01029", "EQ:INE009A01021", "EQ:INE154A01025"
BEES, FUND = "ETF:INF204KB14I2", "MF:120716"


@pytest.fixture(scope="module")
def warehouse_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("portfolio_wh")
    make_warehouse(root)
    return root


@pytest.fixture
def app(tmp_path, warehouse_root, fake_queue, fake_scheduler, fake_sql):
    make_config_store(tmp_path / "cfg")
    settings = Settings(password=TEST_PASSWORD, secret_key="s" * 40, state_dir=tmp_path / "state",
                        repo_dir=Path(__file__).resolve().parents[2], log_retention_days=90, lock_wait_s=600,
                        spark_master_ui_url="http://spark-master:9080", server_host="localhost", username="admin",
                        return_origins=(UI_ORIGIN,))
    db = Db(settings.db_path)
    db.init()
    return create_app(settings, queue=fake_queue, scheduler=fake_scheduler, db=db, sql_engine=fake_sql,
                      start_background=False, warehouse=Warehouse(warehouse_root), config_store_path=tmp_path / "cfg")


class Person:
    """A signed-in dashboard session that sends what the dashboard sends."""

    def __init__(self, app, name, role="viewer"):
        password = TEST_PASSWORD if name == "admin" else f"{name}-password-1"
        if name != "admin" and app.state.users._db.get_user(name) is None:
            app.state.users.create(name, role, password)
        self.name, self.client = name, TestClient(app)
        assert _login_ui(self.client, name, password).status_code == 303
        me = self.client.get("/api/me", headers={SESSION_SCOPE_HEADER: "ui"})
        assert me.status_code == 200
        self.account_id = me.json()["account_id"]
        self.headers = {
            **JSON_WRITE_HDR,
            EXPECTED_USER_HEADER: name,
            EXPECTED_ACCOUNT_HEADER: self.account_id,
        }

    def get(self, path):
        return self.client.get(path, headers=self.headers)

    def post(self, path, body, **headers):
        return self.client.post(path, content=json.dumps(body), headers={**self.headers, **headers})

    def create(self, name="Main", holdings=((REL, 10, 25000.0),)):
        return self.post("/api/me/portfolios", {"name": name, "holdings": _rows(holdings)})


def _rows(holdings):
    return [{"key": k, "quantity": q, "cost": c} for k, q, c in holdings]


@pytest.fixture
def ann(app):
    return Person(app, "ann")


# ------------------------------------------------------------------ matching
@pytest.fixture(scope="module")
def index(warehouse_root):
    return load_instruments(Warehouse(warehouse_root))


@pytest.mark.parametrize("query,key", [
    (Query(isin="ine002a01018", symbol="WRONG"), REL),  # an ISIN decides alone
    (Query(symbol="RELIANCE-EQ"), REL), (Query(symbol="reliance.ns"), REL), (Query(symbol="500325"), REL),
    (Query(symbol="INFY*"), INFY), (Query(symbol="GOODRICKE"), "EQ:INE300A01016"),
    (Query(scheme_code="120716"), FUND), (Query(isin="INF879O01027"), "MF:120717"),  # the reinvestment ISIN
    (Query(isin="INF204KB14I2"), BEES),  # listed as an ETF and by AMFI: held as the ETF
])
def test_identifiers_match_one_instrument(index, query, key):
    found = match(index, query)
    assert found.status == "matched" and [c.key for c in found.candidates] == [key]


@pytest.mark.parametrize("isin,reason", [
    ("INE002A01017", "bad_isin"), ("INE002A0101", "bad_isin"), ("US0378331005", "foreign"),
    ("IN0020200294", "bond"), ("INE040A08377", "bond"), ("INE040A01034", "not_listed"),
])
def test_unknown_isins_say_why(index, isin, reason):
    found = match(index, Query(isin=isin))
    assert (found.status, found.reason, found.candidates) == ("unmatched", reason, ())


def test_an_unlisted_isin_with_a_known_symbol_needs_a_choice(index):
    found = match(index, Query(isin="INE040A01034", symbol="TCS"))
    assert found.status == "choose" and [c.key for c in found.candidates] == [TCS]


def test_a_bse_company_that_shares_an_nse_symbol_is_never_offered(index):
    assert "EQ:INE144J01027" not in index.by_key and match(index, Query(symbol="TCS")).candidates[0].key == TCS


def test_names_only_suggest(index):
    found = match(index, Query(name="UTI Nifty 50 Index Fund Direct Growth"))
    assert (found.status, found.reason, found.exact) == ("choose", "name_only", True)
    assert [c.key for c in found.candidates][:2] == [FUND, "MF:120717"]
    assert match(index, Query(name="Tata Consultancy")).exact is False
    assert match(index, Query(name="Something Else Entirely")).status == "unmatched"


def test_isin_check_digit():
    assert valid_isin("INE002A01018") and valid_isin("US0378331005") and not valid_isin("INE002A01019")


def test_match_answers_with_tracking_state_and_no_echo_of_the_input(ann):
    r = ann.post("/api/me/holdings/match", {"rows": [
        {"row": 4, "isin": "INE002A01018"}, {"row": 5, "symbol": "ITC"}, {"row": 6, "name": "secret nonsense"}]})
    assert r.status_code == 200 and "secret" not in r.text
    body = r.json()
    assert body["lists_date"] == "2026-12-09"
    assert [(x["row"], x["status"]) for x in body["rows"]] == [(4, "matched"), (5, "matched"), (6, "unmatched")]
    assert [x["candidates"][0]["tracking"] for x in body["rows"][:2]] == ["configured", "none"]


def test_match_says_so_when_the_lists_were_never_loaded(app, ann, tmp_path):
    app.state.warehouse = Warehouse(tmp_path / "empty")
    r = ann.post("/api/me/holdings/match", {"rows": [{"row": 1, "symbol": "ITC"}]})
    assert r.status_code == 503 and "Instrument lists" in r.json()["detail"]


# ------------------------------------------------------------------ guards
def test_requests_from_elsewhere_are_refused_before_the_body_is_read(app, ann):
    body = {"name": "x", "holdings": _rows([(REL, 1, None)])}
    assert ann.post("/api/me/portfolios", body, Origin="https://evil.test").status_code == 403
    assert ann.post("/api/me/portfolios", body, **{"X-Requested-With": "x"}).status_code == 403
    assert ann.post("/api/me/portfolios", body, **{"Content-Type": "text/plain"}).status_code == 415
    assert ann.post("/api/me/portfolios", body, **{"X-FinAiMine-Expected-User": "bob"}).status_code == 412
    assert ann.post("/api/me/portfolios", body, **{"X-FinAiMine-Session-Scope": "workspace"}).status_code == 401
    assert TestClient(app).get("/api/me/portfolios", headers=ann.headers).status_code == 401
    assert ann.get("/api/me/portfolios").json()["portfolios"] == []


def test_a_workspace_session_is_not_enough(app, ann):
    app.state.users.create("rita", "reader", "rita-password-1")
    c = TestClient(app)
    assert _login_ws(c, "rita", "rita-password-1").status_code == 303
    assert c.get("/api/me/portfolios", headers={**ann.headers, "X-FinAiMine-Expected-User": "rita"}).status_code == 401


@pytest.mark.parametrize("holding", [
    {"key": REL, "quantity": 0, "cost": None}, {"key": REL, "quantity": -5, "cost": None},
    {"key": REL, "quantity": 1, "cost": -1}, {"key": REL, "quantity": "5", "cost": None},
    {"key": REL, "quantity": 1e13, "cost": None}, {"key": REL, "quantity": 1},
    {"key": REL, "quantity": 1, "cost": None, "file": "holdings.xlsx"},
])
def test_bad_holdings_are_refused(ann, holding):
    r = ann.post("/api/me/portfolios", {"name": "x", "holdings": [holding]})
    assert r.status_code == 422 and r.json() == {"detail": "Invalid request."}


def test_infinite_numbers_and_oversized_bodies_are_refused(ann):
    raw = '{"name":"x","holdings":[{"key":"%s","quantity":%s,"cost":null}]}'
    for number in ("NaN", "Infinity", "1e999"):
        assert ann.client.post("/api/me/portfolios", content=raw % (REL, number), headers=ann.headers).status_code == 422
    assert ann.client.post("/api/me/portfolios", content=b" " * (256 * 1024 + 1), headers=ann.headers).status_code == 413


def test_uploads_are_rate_limited(ann):
    codes = [ann.post("/api/me/holdings/match", {"rows": [{"row": 1, "symbol": "ITC"}]}).status_code for _ in range(41)]
    assert codes[:40] == [200] * 40 and codes[40] == 429


# ------------------------------------------------------------------ storage and privacy
def test_create_rename_replace_delete(ann):
    made = ann.create("  My   Demat ")
    assert made.status_code == 201 and made.headers["cache-control"] == "private, no-store"
    item = made.json()
    assert (item["name"], item["version"], item["holdings"]) == ("My Demat", 1, 1)
    url = f"/api/me/portfolios/{item['id']}"
    assert ann.create("my demat").status_code == 409  # same name, other case
    assert ann.post(url + "/rename", {"version": 1, "name": "Long term"}).status_code == 200
    stale = ann.post(url + "/holdings", {"version": 1, "holdings": _rows([(TCS, 3, None)])})
    assert stale.status_code == 409 and "another tab" in stale.json()["detail"]
    assert ann.post(url + "/holdings", {"version": 2, "holdings": _rows([(TCS, 3, None)])}).json()["version"] == 3
    assert [h["key"] for h in ann.get(url).json()["holdings"]] == [TCS]
    assert ann.post(url + "/delete", {"version": 2}).status_code == 409
    assert ann.post(url + "/delete", {"version": 3}).status_code == 200
    assert ann.get(url).status_code == 404


def test_names_and_counts_are_limited(ann):
    for bad in ("", "   ", "x" * 61, "All portfolios", "a\u202eb"):
        assert ann.create(bad).status_code == 422
    assert [ann.create(f"p{i}").status_code for i in range(11)] == [201] * 10 + [409]


def test_unknown_or_repeated_instruments_are_refused(ann):
    assert ann.create(holdings=[("EQ:INE999Z99999", 1, None)]).status_code == 409
    assert ann.create(holdings=[(REL, 1, None), (REL, 2, None)]).status_code == 422


def test_nobody_reaches_someone_elses_portfolio_not_even_the_admin(app, ann):
    item = ann.create().json()
    url = f"/api/me/portfolios/{item['id']}"
    for other in (Person(app, "bob"), Person(app, "admin")):
        assert other.get("/api/me/portfolios").json()["portfolios"] == []
        assert other.get(url).status_code == 404
        assert other.get("/api/me/portfolios/all").json()["holdings"] == []
        for action, body in (("holdings", {"version": 1, "holdings": _rows([(TCS, 1, None)])}),
                             ("rename", {"version": 1, "name": "Mine"}), ("delete", {"version": 1})):
            assert other.post(f"{url}/{action}", body).status_code == 404
    assert ann.get(url).json()["holdings"][0]["key"] == REL


def test_deleting_an_account_deletes_its_portfolios(app, ann):
    ann.create()
    app.state.users.delete("ann")
    with sqlite3.connect(app.state.settings.db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0] == 0
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert "portfolios" not in tables and "portfolio_holdings" not in tables


def test_a_write_that_outlives_its_account_is_refused(app, ann):
    store = PortfolioStore(app.state.db, app.state.portfolio_sealer)
    app.state.users.delete("ann")
    with pytest.raises(StaleAccountError):
        store.create(CurrentUser("ann", "viewer", False, ann.account_id), "x", [])


def test_an_account_named_like_the_env_admin_is_somebody_else(app):
    store = PortfolioStore(app.state.db, app.state.portfolio_sealer)
    admin = CurrentUser("boss", "admin", True, ENV_ADMIN_ACCOUNT_ID)
    rec = app.state.users.create("boss", "viewer", "boss-password-1")
    row = store.create(admin, "Admin's", [])
    with pytest.raises(PortfolioNotFound):
        store.holdings(CurrentUser("boss", "viewer", False, rec.account_id), row.id)


def test_two_tabs_replacing_at_once_leave_one_winner(app, ann):
    item = ann.create().json()
    store = PortfolioStore(app.state.db, app.state.portfolio_sealer)
    user = CurrentUser("ann", "viewer", False, ann.account_id)

    def replace(n):
        try:
            return store.replace(user, item["id"], 1, [Holding(TCS, "EQUITY", "T", "TCS.NS", None, n, None)]).version
        except PortfolioChanged:
            return None

    with ThreadPoolExecutor(4) as pool:
        assert sorted(v or 0 for v in pool.map(replace, range(1, 5))) == [0, 0, 0, 2]


# ------------------------------------------------------------------ valuation
def _overview(ann, holdings):
    item = ann.create(holdings=holdings).json()
    return ann.get(f"/api/me/portfolios/{item['id']}").json()


def test_totals_use_only_what_is_known(ann):
    # RELIANCE 2900 -> 2936.25, TCS flat 3800, the fund's last NAV is a day older, ITC isn't tracked.
    body = _overview(ann, [(REL, 10, 25000.0), (TCS, 2, None), (FUND, 100, 12000.0), (ITC, 5, 1000.0)])
    assert (body["as_of"], body["stock_date"], body["fund_date"]) == ("2026-12-09", "2026-12-09", "2026-12-08")
    assert (body["holdings_total"], body["holdings_priced"]) == (4, 3)
    assert body["value"] == 29362.5 + 7600 + 13310
    assert body["day"] == {"change": 362.5, "pct": round(362.5 / (29000 + 7600 + 13310) * 100, 4), "counted": 3}
    assert body["pnl"] == {"amount": 5672.5, "pct": round(5672.5 / 37000 * 100, 4), "cost": 37000.0, "counted": 2}
    assert body["breadth"] == {"up": 1, "down": 0, "unchanged": 2, "missing": 1}
    rows = {h["key"]: h for h in body["holdings"]}
    assert [h["key"] for h in body["holdings"]] == [REL, FUND, TCS, ITC]  # largest first, unpriced last
    assert rows[REL]["logo_url"] == RELIANCE_LOGO and rows[TCS]["logo_url"] is None
    assert (rows[REL]["average_cost"], rows[REL]["pnl"], rows[REL]["symbol"]) == (2500.0, 4362.5, "RELIANCE")
    assert rows[TCS]["pnl"] is None and rows[TCS]["cost"] is None
    itc = rows[ITC]
    assert (itc["reason"], itc["tracking"]) == ("not_tracked", "none")
    assert all(itc[k] is None for k in ("price", "value", "day_change", "pnl", "weight_pct"))
    assert sum(h["weight_pct"] or 0 for h in body["holdings"]) == pytest.approx(100, abs=0.001)


def test_a_missing_close_falls_back_to_the_last_real_one_with_its_date(ann):
    row = _overview(ann, [(INFY, 1, None)])["holdings"][0]  # no close on the latest session
    assert (row["price"], row["price_date"], row["reason"]) == (1500.0, "2026-12-08", None)


def test_chart_prices_todays_holdings_on_past_days(ann):
    chart = _overview(ann, [(REL, 1, None), (FUND, 10, None)])["chart"]
    assert chart["counted"] == 2 and chart["limited_by"] is None
    first, last = chart["points"][0], chart["points"][-1]
    assert (first["date"], first["value"]) == ("2025-12-08", 1600 + 1331)
    assert last == {"date": "2026-12-09", "value": 2936.25 + 1331, "nifty": 20100.0}  # the NAV is carried one day


def test_everything_together_adds_up_and_says_unknown_cost(ann):
    ann.create("A", [(REL, 1, 1000.0), (TCS, 1, 3000.0)])
    ann.create("B", [(REL, 2, 4000.0), (TCS, 1, None)])
    rows = {h["key"]: h for h in ann.get("/api/me/portfolios/all").json()["holdings"]}
    assert (rows[REL]["quantity"], rows[REL]["cost"]) == (3, 5000.0)
    assert (rows[TCS]["quantity"], rows[TCS]["cost"]) == (2, None)


def test_empty_and_fund_only_portfolios(ann):
    empty = ann.get("/api/me/portfolios/all").json()
    assert empty["value"] is None and empty["chart"]["points"] == [] and empty["sentiment"] is None
    funds = _overview(ann, [(FUND, 1, None)])
    assert funds["value"] == 133.1 and funds["stock_date"] is None and funds["sentiment"] is None


def test_predictions_follow_the_viewer_setting(app, ann):
    assert _overview(ann, [(REL, 1, None)])["model"] is None
    assert _overview(Person(app, "rob", "reader"), [(REL, 1, None)])["model"]["rows_total"] == 1


def test_an_old_price_is_not_a_value(warehouse_root, tmp_path):
    root = tmp_path / "wh"
    write_table(root, "silver_mutual_funds", [{"scheme_code": c, "scheme_name": c, "nav": 10.0, "date": d}
                                              for c, d in (("1111", "2026-12-09"), ("2222", "2026-11-01"))],
                MUTUAL_FUNDS_SCHEMA)
    held = [Holding(f"MF:{c}", "MUTUALFUND", c, None, c, 1, 5.0) for c in ("1111", "2222")]
    body = build_portfolio_overview(Warehouse(root), held, {h.key: "configured" for h in held}, include_predictions=False)
    old = next(h for h in body.holdings if h.scheme_code == "2222")
    assert body.value == 10.0 and (old.reason, old.value, old.price_date) == ("old_price", None, "2026-11-01")


# ------------------------------------------------------------------ tracking requests
def test_tracking_files_only_what_is_new_and_admins_see_a_scheme_code(app, ann):
    keys = [REL, ITC, BEES, "MF:120717"]
    results = {r["key"]: (r["status"], r["created"]) for r in ann.post("/api/me/holdings/track", {"keys": keys}).json()["results"]}
    assert results == {REL: ("configured", False), ITC: ("pending", True), BEES: ("pending", True),
                       "MF:120717": ("pending", True)}
    again = ann.post("/api/me/holdings/track", {"keys": keys}).json()["results"]
    assert not any(r["created"] for r in again)
    assert {r.symbol for r in app.state.db.list_tracking_requests("ann")} == {"ITC.NS", "NIFTYBEES.NS", "AMFI-120717"}

    admin = TestClient(app)
    assert _login_ws(admin, "admin", TEST_PASSWORD).status_code == 303
    page = admin.get("/tracking-requests").text
    assert "AMFI 120717" in page and "AMFI scheme code</label>" not in page


def test_enabling_an_amfi_request_adds_the_fund_and_marks_it_configured(app, ann):
    ann.post("/api/me/holdings/track", {"keys": [ITC, "MF:120717"]})
    root, db = app.state.config_store_path, app.state.db
    rows = db.list_requested_symbols()
    assert tracking.enable_requested_symbols(db, root, rows, who="admin", scheme_codes={}) == (2, 2)
    universe = json.loads((root / "universe.json").read_text())
    fund = next(f for f in universe["mutual_funds"] if f["scheme_code"] == "120717")
    assert fund["enabled"] and "yahoo_symbol" not in fund
    assert set(tracking.tracking_states(db, root, "ann", {"AMFI-120717", "ITC.NS"}).values()) == {"configured"}
    # A fund that is listed but switched off is switched on again, not added twice.
    db.add_tracking_requests("ann", [dict(symbol="AMFI-100000", name="Disabled Fund", exchange="AMFI", type="MUTUALFUND")],
                             "2026-12-09T00:00:00+00:00", None, "2026-12-08T00:00:00+00:00")
    tracking.enable_requested_symbol(db, root, db.list_requested_symbols("AMFI-100000")[0], who="admin", scheme_code="")
    funds = [f for f in json.loads((root / "universe.json").read_text())["mutual_funds"] if f["scheme_code"] == "100000"]
    assert funds == [{"scheme_code": "100000", "enabled": True}]


def test_a_rejected_symbol_stays_rejected_for_the_next_person(app, ann):
    ann.post("/api/me/holdings/track", {"keys": [ITC]})
    db, root = app.state.db, app.state.config_store_path
    tracking.review_requested_symbols(db, root, db.list_requested_symbols(), status="rejected")
    result = Person(app, "bob").post("/api/me/holdings/track", {"keys": [ITC]}).json()["results"][0]
    assert result["status"] == "rejected"


def test_a_batch_over_the_allowance_files_nothing(app, ann, monkeypatch):
    monkeypatch.setattr(tracking_store, "MAX_NEW_PER_PERSON_PER_DAY", 1)
    assert ann.post("/api/me/holdings/track", {"keys": [ITC, BEES]}).status_code == 429
    assert app.state.db.list_requested_symbols() == []
    monkeypatch.setattr(tracking_store, "MAX_NEW_PER_PERSON_PER_DAY", 500)
    monkeypatch.setattr(tracking_store, "MAX_UNREVIEWED_SYMBOLS", 1)
    assert ann.post("/api/me/holdings/track", {"keys": [ITC, BEES]}).status_code == 429


def test_tracking_needs_a_readable_universe(app, ann):
    (app.state.config_store_path / "universe.json").write_text("{broken")
    assert ann.post("/api/me/holdings/track", {"keys": [ITC]}).status_code == 503


# ------------------------------------------------------------------ logos on the stock list
def test_stock_rows_carry_a_logo_link_or_null(ann):
    rows = {s["symbol"]: s["logo_url"] for s in ann.get("/api/stocks").json()["stocks"]}
    assert rows["RELIANCE"] == RELIANCE_LOGO and rows["TCS"] is None and rows["INFY"] is None  # no javascript: link


# ------------------------------------------------------------------ sealing, migration, and isolation
def _db_file_bytes(db_path: Path) -> bytes:
    chunks = []
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            chunks.append(p.read_bytes())
    return b"".join(chunks)


def _sample_holding():
    return {
        "key": "EQ:INE999S01019",
        "kind": "EQUITY",
        "name": "Reliance Secret Name",
        "ticker": "RELSEC.NS",
        "scheme_code": None,
        "quantity": 1234.56,
        "cost": 98765.43,
    }


def test_sealer_roundtrip_random_nonce_and_tamper_checks():
    with pytest.raises(ValueError, match="must not be empty"):
        PortfolioSealer("")
    sealer = PortfolioSealer("k" * 40)
    other = PortfolioSealer("m" * 40)
    mac1, blob1 = sealer.seal("user:ann", "id-1", "Groww Main", [_sample_holding()])
    mac2, blob2 = sealer.seal("user:ann", "id-1", "groww main", [_sample_holding()])
    assert mac1 == mac2
    assert mac1 != sealer.name_mac("user:bob", "Groww Main")
    assert blob1 != blob2  # random 12-byte nonce per write
    assert blob1[0] == FORMAT_VERSION and len(blob1) >= 1 + 12 + 16
    assert sealer.open("user:ann", "id-1", blob1, expected_name_mac=mac1) == ("Groww Main", [_sample_holding()])

    # Wrong key, wrong owner, wrong id, wrong name_mac, wrong version, truncation, flipped byte all fail.
    with pytest.raises(PortfolioUnreadable):
        other.open("user:ann", "id-1", blob1, expected_name_mac=mac1)
    with pytest.raises(PortfolioUnreadable):
        sealer.open("user:bob", "id-1", blob1, expected_name_mac=mac1)
    with pytest.raises(PortfolioUnreadable):
        sealer.open("user:ann", "id-2", blob1, expected_name_mac=mac1)
    with pytest.raises(PortfolioUnreadable):
        sealer.open("user:ann", "id-1", blob1, expected_name_mac="0" * 64)
    with pytest.raises(PortfolioUnreadable):
        sealer.open("user:ann", "id-1", bytes([2]) + blob1[1:])
    with pytest.raises(PortfolioUnreadable):
        sealer.open("user:ann", "id-1", blob1[:-1])
    damaged = bytearray(blob1)
    damaged[-1] ^= 0x01
    with pytest.raises(PortfolioUnreadable):
        sealer.open("user:ann", "id-1", bytes(damaged))


def test_sealer_rejects_malformed_decrypted_payload():
    sealer = PortfolioSealer("k" * 40)
    bad_cases = [
        {"name": "Ok", "count": 2, "holdings": [_sample_holding()]},  # count mismatch
        {"name": "Ok", "count": True, "holdings": []},  # bool count
        {"name": "Ok", "count": 1, "holdings": [{**_sample_holding(), "quantity": 0}]},
        {"name": "Ok", "count": 1, "holdings": [{**_sample_holding(), "cost": -5}]},
        {"name": "Ok", "count": 1, "holdings": [{**_sample_holding(), "kind": "INDEX"}]},
        {"name": "Ok", "count": 1, "holdings": [{**_sample_holding(), "scheme_code": "123"}]},
    ]
    for payload in bad_cases:
        raw = json.dumps(payload).encode("utf-8")
        nonce = b"\x01" * 12
        ct = sealer._aead.encrypt(nonce, raw, b"\x01" + len(b"user:ann").to_bytes(4, "big") + b"user:ann" + len(b"id-1").to_bytes(4, "big") + b"id-1")
        with pytest.raises(PortfolioUnreadable):
            sealer.open("user:ann", "id-1", bytes([FORMAT_VERSION]) + nonce + ct)


def test_v8_database_migrates_to_v9_sealed_and_scrubs_plaintext_bytes(tmp_path, caplog):
    path = tmp_path / "v8.db"
    conn = sqlite3.connect(path)
    try:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 9)))
        conn.execute("PRAGMA user_version = 8")
        conn.execute(
            "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, updated_at, email, created_via) "
            "VALUES ('ann', 'viewer', 'h1', 0, 1, '2026-12-01T00:00:00+00:00', '2026-12-01T00:00:00+00:00', 'ann@example.com', 'admin')"
        )
        conn.execute(
            "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, updated_at, email, created_via) "
            "VALUES ('bob', 'viewer', 'h2', 0, 2, '2026-12-01T00:00:00+00:00', '2026-12-01T00:00:00+00:00', NULL, 'admin')"
        )
        conn.execute(
            "INSERT INTO access_requests (username, from_role, requested_role, reason, status, created_at) "
            "VALUES ('ann', 'viewer', 'reader', 'pls', 'pending', '2026-12-02T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO portfolios (id, owner, name, name_key, version, created_at, updated_at) "
            "VALUES ('pid-1', 'user:ann', 'Groww Secret Demat', 'groww secret demat', 3, "
            "'2026-12-01T00:00:00+00:00', '2026-12-05T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO portfolio_holdings (portfolio_id, instrument_key, kind, name, ticker, scheme_code, quantity, cost) "
            "VALUES ('pid-1', 'EQ:INE999S01019', 'EQUITY', 'Reliance Secret Name', 'RELSEC.NS', NULL, 1234.56, 98765.43)"
        )
        conn.execute(
            "INSERT INTO portfolios (id, owner, name, name_key, version, created_at, updated_at) "
            "VALUES ('pid-2', 'user:bob', 'Zerodha Fund Jar', 'zerodha fund jar', 2, "
            "'2026-12-02T00:00:00+00:00', '2026-12-06T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO portfolio_holdings (portfolio_id, instrument_key, kind, name, ticker, scheme_code, quantity, cost) "
            "VALUES ('pid-2', 'MF:777888', 'MUTUALFUND', 'Secret Nifty Fund', NULL, '777888', 4321.25, NULL)"
        )
        conn.execute(
            "INSERT INTO portfolios (id, owner, name, name_key, version, created_at, updated_at) "
            "VALUES ('pid-orphan', 'user:deleted_person', 'Orphan Vault', 'orphan vault', 1, "
            "'2026-12-03T00:00:00+00:00', '2026-12-03T00:00:00+00:00')"
        )
        conn.commit()
    finally:
        conn.close()

    sentinels = [
        b"Groww Secret Demat",
        b"groww secret demat",
        b"Reliance Secret Name",
        b"RELSEC.NS",
        b"INE999S01019",
        b"Zerodha Fund Jar",
        b"Secret Nifty Fund",
        b"777888",
        b"Orphan Vault",
    ]
    before_bytes = _db_file_bytes(path)
    assert all(s in before_bytes for s in sentinels)

    db = Db(path)
    db.init()
    sealer = PortfolioSealer("s" * 40)

    # A failure mid-migration rolls back completely without losing any legacy row.
    real_seal = sealer.seal
    calls = {"n": 0}

    def fail_on_second(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("interrupted")
        return real_seal(*args, **kwargs)

    sealer.seal = fail_on_second
    with pytest.raises(RuntimeError, match="interrupted"):
        db.migrate_portfolios(sealer, admin_username="admin")
    sealer.seal = real_seal

    check = sqlite3.connect(path)
    try:
        assert check.execute("SELECT COUNT(*) FROM portfolios").fetchone()[0] == 3
        assert check.execute("SELECT COUNT(*) FROM portfolio_holdings").fetchone()[0] == 2
        assert check.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0] == 0
        assert check.execute("SELECT COUNT(*) FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_CLEANUP,)).fetchone()[0] == 0
    finally:
        check.close()

    with caplog.at_level(logging.WARNING, logger="jobrunner.db"):
        assert db.migrate_portfolios(sealer, admin_username="admin") == 3
    orphan_logs = [r.getMessage() for r in caplog.records if "legacy portfolio" in r.getMessage()]
    assert len(orphan_logs) == 1 and "1 legacy portfolio" in orphan_logs[0] and "deleted_person" not in orphan_logs[0]
    assert db.migrate_portfolios(sealer, admin_username="admin") == 0  # idempotent
    assert not db.portfolio_cleanup_pending()

    ann_id = db.get_user("ann").account_id
    bob_id = db.get_user("bob").account_id
    assert len(ann_id) == 32 and len(bob_id) == 32 and ann_id != bob_id

    check = sqlite3.connect(path)
    try:
        assert check.execute("PRAGMA user_version").fetchone()[0] == db_module.SCHEMA_VERSION == 13
        assert check.execute("PRAGMA foreign_key_check").fetchall() == []
        fk_sql = check.execute("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'access_requests'").fetchone()[0]
        assert "REFERENCES users(username) ON DELETE CASCADE" in fk_sql
        tables = {r[0] for r in check.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert "portfolios" not in tables and "portfolio_holdings" not in tables
        cols = [r[1] for r in check.execute("PRAGMA table_info(portfolios_sealed)").fetchall()]
        assert cols == ["id", "owner", "name_mac", "version", "created_at", "updated_at", "sealed"]
        meta = check.execute(
            "SELECT id, owner, version, created_at, updated_at FROM portfolios_sealed ORDER BY created_at"
        ).fetchall()
        assert meta == [
            ("pid-1", f"user:{ann_id}", 3, "2026-12-01T00:00:00+00:00", "2026-12-05T00:00:00+00:00"),
            ("pid-2", f"user:{bob_id}", 2, "2026-12-02T00:00:00+00:00", "2026-12-06T00:00:00+00:00"),
            ("pid-orphan", "user:deleted_person", 1, "2026-12-03T00:00:00+00:00", "2026-12-03T00:00:00+00:00"),
        ]
    finally:
        check.close()

    store = PortfolioStore(db, sealer)
    ann_user = CurrentUser("ann", "viewer", False, ann_id)
    bob_user = CurrentUser("bob", "viewer", False, bob_id)
    assert [(r.id, r.name, r.version, r.holdings, r.updated_at) for r in store.list(ann_user)] == [
        ("pid-1", "Groww Secret Demat", 3, 1, "2026-12-05T00:00:00+00:00")
    ]
    assert store.holdings(ann_user, "pid-1") == [
        Holding("EQ:INE999S01019", "EQUITY", "Reliance Secret Name", "RELSEC.NS", None, 1234.56, 98765.43)
    ]
    assert store.holdings(bob_user, "pid-2") == [
        Holding("MF:777888", "MUTUALFUND", "Secret Nifty Fund", None, "777888", 4321.25, None)
    ]
    # Orphan stays unreachable even if a new account takes the old name.
    db.insert_user(UserRecord("deleted_person", "viewer", "h3", False, 1, "t", "t"))
    recreated = db.get_user("deleted_person")
    assert store.list(CurrentUser("deleted_person", "viewer", False, recreated.account_id)) == []
    # Access request FK cascade still works after users rebuild.
    db.delete_user("ann")
    with db._conn() as c:
        assert c.execute("SELECT COUNT(*) FROM access_requests WHERE username = 'ann'").fetchone()[0] == 0

    after_bytes = _db_file_bytes(path)
    assert all(s not in after_bytes for s in sentinels)


def test_new_sealed_writes_never_store_plaintext_in_db_or_wal(app, ann):
    created = ann.create("Ultra Private Demat", [(REL, 123.45, 54321.75)])
    assert created.status_code == 201
    db_path = app.state.settings.db_path
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    raw = _db_file_bytes(db_path)
    for sentinel in (b"Ultra Private Demat", b"ultra private demat", b"INE002A01018", b"RELIANCE.NS", b"123.45", b"54321.75"):
        assert sentinel not in raw


def test_delete_user_cleans_both_legacy_and_sealed_tables(tmp_path):
    path = tmp_path / "both.db"
    db = Db(path)
    db.init()
    sealer = PortfolioSealer("s" * 40)
    db.insert_user(UserRecord("ann", "viewer", "h", False, 1, "t", "t"))
    account_id = db.get_user("ann").account_id
    mac, blob = sealer.seal(f"user:{account_id}", "sealed-1", "Sealed One", [])
    with db._conn() as conn:
        conn.execute(
            "INSERT INTO portfolios (id, owner, name, name_key, version, created_at, updated_at) "
            "VALUES ('old-1', 'user:ann', 'Old One', 'old one', 1, 't', 't')"
        )
        conn.execute(
            "INSERT INTO portfolio_holdings (portfolio_id, instrument_key, kind, name, ticker, scheme_code, quantity, cost) "
            "VALUES ('old-1', 'EQ:INE002A01018', 'EQUITY', 'Reliance', 'RELIANCE.NS', NULL, 1, 100)"
        )
        conn.execute(
            "INSERT INTO portfolios_sealed (id, owner, name_mac, version, created_at, updated_at, sealed) "
            "VALUES ('sealed-1', ?, ?, 1, 't', 't', ?)",
            (f"user:{account_id}", mac, blob),
        )
    db.delete_user("ann")
    with db._conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM portfolios").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM portfolio_holdings").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0] == 0


def test_secret_key_rotation_keeps_portfolios_readable_with_portfolio_key(tmp_path, warehouse_root, fake_queue, fake_scheduler, fake_sql):
    make_config_store(tmp_path / "cfg")
    old_secret = "a" * 40
    new_secret = "b" * 40
    common = dict(password=TEST_PASSWORD, state_dir=tmp_path / "state",
                  repo_dir=Path(__file__).resolve().parents[2], log_retention_days=90, lock_wait_s=600,
                  spark_master_ui_url="http://spark-master:9080", server_host="localhost", username="admin",
                  return_origins=(UI_ORIGIN,))
    app1 = create_app(Settings(secret_key=old_secret, **common), queue=fake_queue, scheduler=fake_scheduler,
                      sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                      config_store_path=tmp_path / "cfg")
    ann1 = Person(app1, "ann")
    item = ann1.create("Rotated OK").json()

    app2 = create_app(Settings(secret_key=new_secret, portfolio_key=old_secret, **common),
                      queue=fake_queue, scheduler=fake_scheduler, sql_engine=fake_sql, start_background=False,
                      warehouse=Warehouse(warehouse_root), config_store_path=tmp_path / "cfg")
    ann2 = Person(app2, "ann")
    listed = ann2.get("/api/me/portfolios")
    assert listed.status_code == 200 and listed.json()["portfolios"][0]["name"] == "Rotated OK"
    assert ann2.get(f"/api/me/portfolios/{item['id']}").status_code == 200


@pytest.mark.parametrize("portfolio_key,expected_env", [("", "JOBRUNNER_SECRET_KEY"), ("p" * 40, "JOBRUNNER_PORTFOLIO_KEY")])
def test_unreadable_portfolio_returns_503_keeps_row_and_logs_without_contents(
    tmp_path, warehouse_root, fake_queue, fake_scheduler, fake_sql, caplog, portfolio_key, expected_env
):
    make_config_store(tmp_path / "cfg")
    settings = Settings(password=TEST_PASSWORD, secret_key="s" * 40, portfolio_key=portfolio_key,
                        state_dir=tmp_path / "state", repo_dir=Path(__file__).resolve().parents[2],
                        log_retention_days=90, lock_wait_s=600, spark_master_ui_url="http://spark-master:9080",
                        server_host="localhost", username="admin", return_origins=(UI_ORIGIN,))
    app = create_app(settings, queue=fake_queue, scheduler=fake_scheduler, sql_engine=fake_sql,
                     start_background=False, warehouse=Warehouse(warehouse_root), config_store_path=tmp_path / "cfg")
    ann = Person(app, "ann")
    bob = Person(app, "bob")
    secret_name = "UltraConfidentialName"
    item = ann.create(secret_name, [(REL, 10, 25000.0)]).json()
    bob_item = bob.create("Bob Safe", [(TCS, 2, 7000.0)]).json()
    url = f"/api/me/portfolios/{item['id']}"

    with app.state.db._conn() as conn:
        blob = bytearray(conn.execute("SELECT sealed FROM portfolios_sealed WHERE id = ?", (item["id"],)).fetchone()[0])
        blob[-1] ^= 0xFF
        conn.execute("UPDATE portfolios_sealed SET sealed = ? WHERE id = ?", (bytes(blob), item["id"]))

    expected_msg = "Your portfolios can't be opened right now. Ask the admin to check the portfolio key."
    calls = [
        lambda: ann.get("/api/me/portfolios"),
        lambda: ann.get(url),
        lambda: ann.get("/api/me/portfolios/all"),
        lambda: ann.post(f"{url}/holdings", {"version": 1, "holdings": _rows([(TCS, 1, None)])}),
        lambda: ann.post(f"{url}/rename", {"version": 1, "name": "New Name"}),
        lambda: ann.post(f"{url}/delete", {"version": 1}),
    ]
    for call in calls:
        caplog.clear()
        with caplog.at_level(logging.ERROR, logger="jobrunner.pages.portfolio"):
            r = call()
        assert r.status_code == 503
        assert r.headers["cache-control"] == "private, no-store"
        assert r.json() == {"detail": expected_msg}
        assert len(caplog.records) == 1
        msg = caplog.records[0].getMessage()
        assert expected_env in msg
        assert secret_name not in msg and "s" * 40 not in msg and "RELIANCE" not in msg
        if portfolio_key:
            assert portfolio_key not in msg

    # Row was never deleted, and Bob's own portfolio still works.
    with app.state.db._conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM portfolios_sealed WHERE id = ?", (item["id"],)).fetchone()[0] == 1
    assert bob.get(f"/api/me/portfolios/{bob_item['id']}").status_code == 200


def test_clean_name_rejects_account_identifiers_and_keeps_dates(ann):
    assert ann.create("Groww 2026-12-26").status_code == 201
    assert ann.create("Groww 2026-12-26 v2").status_code == 201
    assert ann.create("Ref XABCDE1234F").status_code == 201
    item = ann.create("Clean Name").json()

    bad_names = [
        "ABCDE1234F",
        "my abcde1234f account",
        "PAN_ABCDE1234F",
        "alice@example.com",
        "Main alice.bob+1@domain.co.in",
        "Account 123456789",
        "1234 5678 9",
        "1234-5678-9",
        "CDSL 1208 1600 1234 5678",
    ]
    expected = {"detail": "Leave account numbers, PAN and e-mail addresses out of the name."}
    for bad in bad_names:
        r_create = ann.create(bad)
        assert r_create.status_code == 422 and r_create.json() == expected
        assert r_create.headers["cache-control"] == "private, no-store"
        r_rename = ann.post(f"/api/me/portfolios/{item['id']}/rename", {"version": 1, "name": bad})
        assert r_rename.status_code == 422 and r_rename.json() == expected


def test_cross_user_404_matches_unknown_id_and_recreated_account_sees_nothing(app, ann):
    item = ann.create("Secret A").json()
    unknown_id = "00000000-0000-0000-0000-000000000000"
    unknown_url = f"/api/me/portfolios/{unknown_id}"
    target_url = f"/api/me/portfolios/{item['id']}"

    bob = Person(app, "bob")
    admin = Person(app, "admin")
    actions = [
        ("GET", "", None),
        ("POST", "/holdings", {"version": 1, "holdings": _rows([(TCS, 1, None)])}),
        ("POST", "/rename", {"version": 1, "name": "Mine"}),
        ("POST", "/delete", {"version": 1}),
    ]
    for other in (bob, admin):
        assert other.get("/api/me/portfolios/all").json()["holdings"] == []
        for method, suffix, body in actions:
            r_unknown = other.get(unknown_url + suffix) if method == "GET" else other.post(unknown_url + suffix, body)
            r_target = other.get(target_url + suffix) if method == "GET" else other.post(target_url + suffix, body)
            assert r_unknown.status_code == r_target.status_code == 404
            assert r_unknown.json() == r_target.json()
            assert r_target.headers["cache-control"] == "private, no-store"

    # Admin deletes ann and re-creates ann: new account sees nothing.
    app.state.users.delete("ann")
    app.state.users.create("ann", "viewer", "ann-password-1")
    ann_new = Person(app, "ann")
    assert ann_new.get("/api/me/portfolios").json()["portfolios"] == []
    assert ann_new.get("/api/me/portfolios/all").json()["holdings"] == []
    assert ann_new.get(target_url).json() == ann_new.get(unknown_url).json()


def test_unsigned_and_workspace_sessions_rejected_on_all_portfolio_routes(app):
    app.state.users.create("rita", "reader", "rita-password-1")
    ws = TestClient(app)
    assert _login_ws(ws, "rita", "rita-password-1").status_code == 303
    unsigned = TestClient(app)
    hdrs = {**JSON_WRITE_HDR, "X-FinAiMine-Expected-User": "rita"}
    routes = [
        ("GET", "/api/me/portfolios", None),
        ("GET", "/api/me/portfolios/all", None),
        ("GET", "/api/me/portfolios/some-id", None),
        ("POST", "/api/me/portfolios", {"name": "x", "holdings": []}),
        ("POST", "/api/me/portfolios/some-id/holdings", {"version": 1, "holdings": []}),
        ("POST", "/api/me/portfolios/some-id/rename", {"version": 1, "name": "y"}),
        ("POST", "/api/me/portfolios/some-id/delete", {"version": 1}),
        ("POST", "/api/me/holdings/match", {"rows": [{"row": 1, "symbol": "ITC"}]}),
        ("POST", "/api/me/holdings/track", {"keys": [ITC]}),
    ]
    for client in (unsigned, ws):
        for method, path, body in routes:
            r = client.get(path, headers=hdrs) if method == "GET" else client.post(path, content=json.dumps(body), headers=hdrs)
            assert r.status_code == 401
            assert r.headers["cache-control"] == "private, no-store"


def test_surfaces_never_expose_portfolio_tables(app):
    forbidden = ("portfolios_sealed", "portfolio_holdings", "jobrunner.db")
    for name, path in {**app_settings.TABLE_PATHS, **app_settings.BACKUP_TABLE_PATHS, **catalog.workspace_paths()}.items():
        assert name != "portfolios" and not any(tok in name or tok in path for tok in forbidden)
    ws_admin = TestClient(app)
    assert _login_ws(ws_admin, "admin", TEST_PASSWORD).status_code == 303
    tables_html = ws_admin.get("/tables").text
    wiki_html = ws_admin.get("/wiki").text
    for tok in forbidden:
        assert tok not in tables_html and tok not in wiki_html


def test_tracking_delta_stores_no_username_quantity_cost_or_portfolio_name(app, ann):
    ann.create("Private Jar Alpha", [(ITC, 777.5, 88888.25)])
    assert ann.post("/api/me/holdings/track", {"keys": [ITC]}).status_code == 200
    tracking_path = app.state.db.tracking_path
    dt = DeltaTable(str(tracking_path))
    cols = set(dt.schema().to_arrow().names)
    assert not ({"username", "owner", "quantity", "cost", "portfolio_name"} & cols)
    rows_json = json.dumps(dt.to_pyarrow_table().to_pylist())
    for sentinel in ("ann", "777.5", "88888.25", "Private Jar Alpha"):
        assert sentinel not in rows_json
    for file in tracking_path.rglob("*"):
        if file.is_file():
            raw = file.read_bytes()
            for sentinel in (b"user:ann", b"777.5", b"88888.25", b"Private Jar Alpha"):
                assert sentinel not in raw


def test_validation_errors_do_not_echo_holdings_or_identifiers_to_logs(ann, caplog):
    sentinels = ["SECRETQTY999123", "ABCDE1234F", "secret.owner@example.com", "987654321012"]
    with caplog.at_level(logging.DEBUG):
        r1 = ann.post("/api/me/portfolios", {"name": "SECRETQTY999123", "holdings": [{"key": REL, "quantity": -1, "cost": 987654321012}]})
        r2 = ann.post("/api/me/portfolios", {"name": "ABCDE1234F secret.owner@example.com", "holdings": []})
        r3 = ann.post("/api/me/portfolios", {"name": "Account 987654321012", "holdings": []})
        r4 = ann.post("/api/me/holdings/match", {"rows": [{"row": 1, "name": "SECRETQTY999123", "extra": "leak"}]})
    for r in (r1, r2, r3, r4):
        assert r.status_code == 422
        assert r.headers["cache-control"] == "private, no-store"
        for s in sentinels:
            assert s not in r.text
    all_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    for s in sentinels:
        assert s not in all_logs


# ------------------------------------------------------------------ closure: account_id, races, detach, cleanup, key check, labels
def test_account_id_immutable_and_hidden_from_mirror_and_whoami(app, ann):
    orig = app.state.db.get_user("ann").account_id
    assert len(orig) == 32 and orig == ann.account_id
    assert all(ch in "0123456789abcdef" for ch in orig)
    app.state.users.set_role("ann", "reader")
    app.state.users.set_password("ann", "new-password-123")
    app.state.users.set_disabled("ann", True)
    app.state.users.set_disabled("ann", False)
    assert app.state.db.get_user("ann").account_id == orig
    mirror_rows = app.state.db.list_users_for_mirror()
    assert all("account_id" not in row for row in mirror_rows)
    assert "account_id" not in ann.get("/ui/whoami").json()
    assert "account_id" not in ann.get("/api/me/profile").json()
    ws = TestClient(app)
    assert _login_ws(ws, "admin", TEST_PASSWORD).status_code == 303
    assert "account_id" not in ws.get("/api/whoami").json()


def test_expected_account_header_required_on_portfolios_and_optional_on_tracking(app, ann, monkeypatch):
    # Missing or wrong X-FinAiMine-Expected-Account -> 412 on every portfolio and holdings route.
    routes = [
        ("GET", "/api/me/portfolios", None),
        ("GET", "/api/me/portfolios/all", None),
        ("GET", "/api/me/portfolios/some-id", None),
        ("POST", "/api/me/portfolios", {"name": "x", "holdings": []}),
        ("POST", "/api/me/portfolios/some-id/holdings", {"version": 1, "holdings": []}),
        ("POST", "/api/me/portfolios/some-id/rename", {"version": 1, "name": "y"}),
        ("POST", "/api/me/portfolios/some-id/delete", {"version": 1}),
        ("POST", "/api/me/holdings/match", {"rows": [{"row": 1, "symbol": "ITC"}]}),
        ("POST", "/api/me/holdings/track", {"keys": [ITC]}),
    ]
    no_acct = {k: v for k, v in ann.headers.items() if k != EXPECTED_ACCOUNT_HEADER}
    bad_acct = {**no_acct, EXPECTED_ACCOUNT_HEADER: "0" * 32}
    for hdrs in (no_acct, bad_acct):
        for method, path, body in routes:
            r = ann.client.get(path, headers=hdrs) if method == "GET" else ann.client.post(path, content=json.dumps(body), headers=hdrs)
            assert r.status_code == 412 and r.json() == {"detail": STALE_ACCOUNT_MSG}

    # CORS preflight allows X-FinAiMine-Expected-Account.
    preflight = ann.client.options(
        "/api/me/portfolios",
        headers={
            "Origin": UI_ORIGIN,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": EXPECTED_ACCOUNT_HEADER,
        },
    )
    assert EXPECTED_ACCOUNT_HEADER.lower() in preflight.headers.get("access-control-allow-headers", "").lower()

    # /api/tracking/* accepts omitting the header, succeeds when matching, and returns 412 when wrong.
    assert ann.client.get("/api/tracking/requests", headers=no_acct).status_code == 200
    assert ann.client.get("/api/tracking/requests", headers=ann.headers).status_code == 200
    assert ann.client.get("/api/tracking/requests", headers=bad_acct).status_code == 412
    monkeypatch.setattr("jobrunner.tracking._find_authoritative_quote", lambda s: {"symbol": s, "name": s, "exchange": "NSE", "type": "EQUITY"})
    assert ann.client.post("/api/tracking/requests", json={"symbol": "ITC.NS"}, headers=bad_acct).status_code == 412


def test_stale_create_rejected_when_account_recreated_mid_body(app, ann):
    cookie = ann.client.cookies.get(UI_SESSION_COOKIE)
    headers = {**ann.headers, "Cookie": f"{UI_SESSION_COOKIE}={cookie}"}
    payload = json.dumps({"name": "StalePending", "holdings": _rows([(REL, 1, None)])}).encode("utf-8")

    async def run_race():
        body_entered = asyncio.Event()
        body_gate = asyncio.Event()
        sent = {"done": False}

        async def receive():
            if not sent["done"]:
                body_entered.set()
                await body_gate.wait()
                sent["done"] = True
                return {"type": "http.request", "body": payload, "more_body": False}
            return {"type": "http.disconnect"}

        captured = {"status": None, "body": b""}

        async def send(message):
            if message["type"] == "http.response.start":
                captured["status"] = message["status"]
            elif message["type"] == "http.response.body":
                captured["body"] += message.get("body", b"")

        headers_list = [
            (b"host", b"testserver"),
            *[(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in headers.items()],
        ]
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/api/me/portfolios",
            "raw_path": b"/api/me/portfolios",
            "query_string": b"",
            "headers": headers_list,
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
        }
        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(body_entered.wait(), timeout=5.0)
        app.state.users.delete("ann")
        app.state.users.create("ann", "viewer", "ann-password-new")
        body_gate.set()
        await task
        return captured

    result = asyncio.run(run_race())
    assert result["status"] == 412
    assert json.loads(result["body"]) == {"detail": STALE_ACCOUNT_MSG}
    ann_new = TestClient(app)
    assert _login_ui(ann_new, "ann", "ann-password-new").status_code == 303
    new_id = ann_new.get("/api/me", headers={SESSION_SCOPE_HEADER: "ui"}).json()["account_id"]
    new_hdrs = {**JSON_WRITE_HDR, EXPECTED_USER_HEADER: "ann", EXPECTED_ACCOUNT_HEADER: new_id}
    assert ann_new.get("/api/me/portfolios", headers=new_hdrs).json()["portfolios"] == []


def test_stale_tracking_request_rejected_when_account_recreated_mid_request(app, ann, monkeypatch):
    def swap_account(symbol):
        app.state.users.delete("ann")
        app.state.users.create("ann", "viewer", "ann-password-new")
        return {"symbol": symbol, "name": symbol, "exchange": "NSE", "type": "EQUITY"}

    monkeypatch.setattr("jobrunner.tracking._find_authoritative_quote", swap_account)
    r = ann.post("/api/tracking/requests", {"symbol": "ITC.NS"})
    assert r.status_code == 412 and r.json() == {"detail": STALE_ACCOUNT_MSG}
    assert app.state.db.list_requested_symbols() == []


def test_tracking_requests_detached_on_delete_and_refuse_delete_on_delta_failure(app, ann, monkeypatch):
    assert ann.post("/api/me/holdings/track", {"keys": [ITC, BEES]}).status_code == 200
    assert {r.symbol for r in app.state.db.list_tracking_requests("ann")} == {"ITC.NS", "NIFTYBEES.NS"}

    # If the Delta write fails, deletion is refused and user + portfolios + requests stay intact.
    ann.create("KeepMe")

    def boom(_rows, mode="overwrite"):
        raise OSError("delta unavailable")

    monkeypatch.setattr(app.state.db, "_write_requests", boom)
    ws_admin = TestClient(app)
    assert _login_ws(ws_admin, "admin", TEST_PASSWORD).status_code == 303
    csrf = ws_admin.get("/users").text.split('name="csrf-token" content="')[1].split('"')[0]
    resp = ws_admin.post("/users/ann/delete", headers={"X-CSRF-Token": csrf, "HX-Request": "1"})
    assert resp.status_code == 503 and "tracking requests" in resp.text
    assert app.state.db.get_user("ann") is not None
    assert len(ann.get("/api/me/portfolios").json()["portfolios"]) == 1
    assert {r.symbol for r in app.state.db.list_tracking_requests("ann")} == {"ITC.NS", "NIFTYBEES.NS"}
    with pytest.raises(TrackingDetachError):
        app.state.users.delete("ann")

    monkeypatch.undo()
    app.state.users.delete("ann")
    # Anonymous queue retains the requests for admin review.
    queue = {r.symbol: r.request_count for r in app.state.db.list_requested_symbols()}
    assert queue == {"ITC.NS": 1, "NIFTYBEES.NS": 1}

    # Recreated same-name account sees none, and can request the same symbol itself.
    app.state.users.create("ann", "viewer", "ann-password-1")
    ann_new = Person(app, "ann")
    assert ann_new.get("/api/tracking/requests").json() == []
    res = ann_new.post("/api/me/holdings/track", {"keys": [ITC]}).json()["results"]
    assert res == [{"key": ITC, "status": "pending", "created": True}]
    assert {r.symbol for r in app.state.db.list_tracking_requests("ann")} == {"ITC.NS"}
    assert {r.symbol: r.request_count for r in app.state.db.list_requested_symbols()} == {
        "ITC.NS": 2,
        "NIFTYBEES.NS": 1,
    }


def test_migration_cleanup_pending_blocks_portfolios_until_verified_on_restart(
    tmp_path, warehouse_root, fake_queue, fake_scheduler, fake_sql, caplog
):
    make_config_store(tmp_path / "cfg")
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    db_path = state_dir / "jobrunner.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 9)))
        conn.execute("PRAGMA user_version = 8")
        conn.execute(
            "INSERT INTO portfolios (id, owner, name, name_key, version, created_at, updated_at) "
            "VALUES ('p1', 'user:ann', 'PendingScrubSecret', 'pendingscrubsecret', 1, 't', 't')"
        )
        conn.commit()
    finally:
        conn.close()

    # Hold a read transaction open in another connection so VACUUM/checkpoint cannot complete cleanly.
    blocker = sqlite3.connect(db_path)
    blocker.execute("BEGIN")
    blocker.execute("SELECT COUNT(*) FROM portfolios").fetchone()
    common = dict(password=TEST_PASSWORD, secret_key="s" * 40, state_dir=state_dir,
                  repo_dir=Path(__file__).resolve().parents[2], log_retention_days=90, lock_wait_s=600,
                  spark_master_ui_url="http://spark-master:9080", server_host="localhost", username="admin",
                  return_origins=(UI_ORIGIN,))
    try:
        with caplog.at_level(logging.ERROR, logger="jobrunner.db"):
            app1 = create_app(Settings(**common), queue=fake_queue, scheduler=fake_scheduler,
                              sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                              config_store_path=tmp_path / "cfg")
        assert app1.state.db.portfolio_cleanup_pending()
        assert "PendingScrubSecret" not in caplog.text
        # Rest of app still starts.
        assert TestClient(app1).get("/api/health").status_code == 200
        ann = Person(app1, "ann")
        assert ann.get("/api/me/portfolios").status_code == 503
        assert ann.create("BlockedWrite").status_code == 503
    finally:
        blocker.rollback()
        blocker.close()

    # Next start completes cleanup, clears flag, and removes plaintext from disk.
    app2 = create_app(Settings(**common), queue=fake_queue, scheduler=fake_scheduler,
                      sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                      config_store_path=tmp_path / "cfg")
    assert not app2.state.db.portfolio_cleanup_pending()
    assert b"PendingScrubSecret" not in _db_file_bytes(db_path)
    ann2 = Person(app2, "ann")
    assert ann2.get("/api/me/portfolios").status_code == 200


def test_concurrent_schema_upgrades_serialize_cleanly(tmp_path):
    path = tmp_path / "race.db"
    conn = sqlite3.connect(path)
    try:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 9)))
        conn.execute("PRAGMA user_version = 8")
        conn.execute(
            "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, updated_at, created_via) "
            "VALUES ('ann', 'viewer', 'h', 0, 1, 't', 't', 'admin')"
        )
        conn.commit()
    finally:
        conn.close()

    barrier = threading.Barrier(2)

    def run_init():
        database = Db(path)
        barrier.wait()
        database.init()

    with ThreadPoolExecutor(2) as pool:
        f1, f2 = pool.submit(run_init), pool.submit(run_init)
        f1.result()
        f2.result()

    check = sqlite3.connect(path)
    try:
        assert check.execute("PRAGMA user_version").fetchone()[0] == 13
        assert check.execute("PRAGMA foreign_key_check").fetchall() == []
        acct = check.execute("SELECT account_id FROM users WHERE username = 'ann'").fetchone()[0]
        assert len(acct) == 32
    finally:
        check.close()


def test_key_check_blocks_writes_with_wrong_key_and_replaces_when_empty(
    tmp_path, warehouse_root, fake_queue, fake_scheduler, fake_sql
):
    make_config_store(tmp_path / "cfg")
    common = dict(password=TEST_PASSWORD, state_dir=tmp_path / "state",
                  repo_dir=Path(__file__).resolve().parents[2], log_retention_days=90, lock_wait_s=600,
                  spark_master_ui_url="http://spark-master:9080", server_host="localhost", username="admin",
                  return_origins=(UI_ORIGIN,))
    key_a = "a" * 40
    key_b = "b" * 40

    # Empty store: a new key replaces key_check and works cleanly.
    app0 = create_app(Settings(secret_key=key_a, **common), queue=fake_queue, scheduler=fake_scheduler,
                      sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                      config_store_path=tmp_path / "cfg")
    with app0.state.db._conn() as conn:
        first_check = conn.execute("SELECT value FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_KEY_CHECK,)).fetchone()[0]
    app1 = create_app(Settings(secret_key=key_b, **common), queue=fake_queue, scheduler=fake_scheduler,
                      sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                      config_store_path=tmp_path / "cfg")
    assert app1.state.portfolio_key_ok is True
    with app1.state.db._conn() as conn:
        second_check = conn.execute("SELECT value FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_KEY_CHECK,)).fetchone()[0]
    assert second_check != first_check

    ann1 = Person(app1, "ann")
    item = ann1.create("SavedUnderB").json()

    # Wrong key while portfolios exist: key_check is preserved and ALL routes (writes included) return 503.
    app_wrong = create_app(Settings(secret_key=key_a, **common), queue=fake_queue, scheduler=fake_scheduler,
                           sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                           config_store_path=tmp_path / "cfg")
    assert app_wrong.state.portfolio_key_ok is False
    ann_w = Person(app_wrong, "ann")
    expected = {"detail": "Your portfolios can't be opened right now. Ask the admin to check the portfolio key."}
    assert ann_w.get("/api/me/portfolios").status_code == 503
    assert ann_w.get(f"/api/me/portfolios/{item['id']}").status_code == 503
    assert ann_w.get("/api/me/portfolios/all").status_code == 503
    r_create = ann_w.create("MustNotWrite")
    assert r_create.status_code == 503 and r_create.json() == expected
    assert ann_w.post(f"/api/me/portfolios/{item['id']}/holdings", {"version": 1, "holdings": _rows([(TCS, 1, None)])}).status_code == 503
    assert ann_w.post(f"/api/me/portfolios/{item['id']}/rename", {"version": 1, "name": "Nope"}).status_code == 503
    assert ann_w.post(f"/api/me/portfolios/{item['id']}/delete", {"version": 1}).status_code == 503
    with app_wrong.state.db._conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0] == 1
        assert conn.execute("SELECT value FROM portfolio_meta WHERE key = ?", (PORTFOLIO_META_KEY_CHECK,)).fetchone()[0] == second_check


def test_clean_name_rejects_labelled_identifiers_and_allows_plain_labels(ann):
    for good in ("Groww", "HDFC account", "Account 2", "Long term 2", "Japan 2026", "Groww 2026-12-26"):
        assert ann.create(good).status_code == 201, good
    item = ann.create("Rename Target").json()
    expected = {"detail": "Leave account numbers, PAN and e-mail addresses out of the name."}
    for bad in (
        "Client ID: AB1234",
        "client code 12345",
        "UCC: AB12",
        "PAN: AB12",
        "Demat IN12345678",
        "DP ID: 120816",
        "BO ID.12081600",
        "Folio #123/45",
        "Account No. 1234",
        "Account Number: 12",
        "A/C 1234",
        "a/c-99",
    ):
        r1 = ann.create(bad)
        assert r1.status_code == 422 and r1.json() == expected, bad
        r2 = ann.post(f"/api/me/portfolios/{item['id']}/rename", {"version": 1, "name": bad})
        assert r2.status_code == 422 and r2.json() == expected, bad


def test_match_exchange_normalises_known_variants_and_discards_unknown(ann, caplog):
    assert MatchRowIn(row=1, exchange="nse").exchange == "NSE"
    assert MatchRowIn(row=1, exchange="XNSE").exchange == "NSE"
    assert MatchRowIn(row=1, exchange="NSE_EQ").exchange == "NSE"
    assert MatchRowIn(row=1, exchange="nsi").exchange == "NSE"
    assert MatchRowIn(row=1, exchange="bse").exchange == "BSE"
    assert MatchRowIn(row=1, exchange="BOM").exchange == "BSE"
    assert MatchRowIn(row=1, exchange="BSE_EQ").exchange == "BSE"
    assert MatchRowIn(row=1, exchange="ABCDE1234F").exchange == ""
    assert MatchRowIn(row=1, exchange="AMFI").exchange == ""
    with caplog.at_level(logging.DEBUG):
        r = ann.post("/api/me/holdings/match", {"rows": [{"row": 1, "symbol": "TCS", "exchange": "ABCDE1234F"}]})
    assert r.status_code == 200
    assert r.json()["rows"][0]["status"] == "matched"
    assert "ABCDE1234F" not in r.text
    assert "ABCDE1234F" not in caplog.text


# ------------------------------------------------------------------ second privacy review closures
REFUSED_PORTFOLIO_NAMES = (
    "Demat ID: AB1234",
    "ClientID: AB1234",
    "DPID: IN302456",
    "BOID: 12345678",
    "Folio No: 38192273",
    "Account ID: 12345678",
    "UCC AZ394821",
    "PAN ABCDE1234F",
    "Client Code = 9876",
    "ClientID-AB1234",
    "ClientID#AB1234",
    "Demat Account: 1234",
    "Demat No: 99",
    "Aadhaar 1234",
    "Aadhar No=9999",
    "Holder: Astra Canarini",
    "Holder Name: John Doe",
)
ALLOWED_PORTFOLIO_NAMES = (
    "Demat",
    "My demat account",
    "Demat account long term",
    "Pan India picks",
    "Groww, long term",
    "Zerodha 2026",
    "Folio",
    "Account 2",
    "Retirement 2045",
    "Client work savings",
)


def test_paused_match_rejected_after_delete_and_recreate(app, ann):
    cookie = ann.client.cookies.get(UI_SESSION_COOKIE)
    headers = {**ann.headers, "Cookie": f"{UI_SESSION_COOKIE}={cookie}"}
    payload = json.dumps({"rows": [{"row": 1, "symbol": "ITC"}]}).encode("utf-8")

    async def run_race():
        body_entered = asyncio.Event()
        body_gate = asyncio.Event()
        sent = {"done": False}

        async def receive():
            if not sent["done"]:
                body_entered.set()
                await body_gate.wait()
                sent["done"] = True
                return {"type": "http.request", "body": payload, "more_body": False}
            return {"type": "http.disconnect"}

        captured = {"status": None, "body": b""}

        async def send(message):
            if message["type"] == "http.response.start":
                captured["status"] = message["status"]
            elif message["type"] == "http.response.body":
                captured["body"] += message.get("body", b"")

        headers_list = [
            (b"host", b"testserver"),
            *[(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in headers.items()],
        ]
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/api/me/holdings/match",
            "raw_path": b"/api/me/holdings/match",
            "query_string": b"",
            "headers": headers_list,
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
        }
        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(body_entered.wait(), timeout=5.0)
        app.state.users.delete("ann")
        app.state.users.create("ann", "viewer", "ann-password-1")
        ann_new = Person(app, "ann")
        assert ann_new.post("/api/me/holdings/track", {"keys": [ITC]}).status_code == 200
        body_gate.set()
        await task
        return captured

    result = asyncio.run(run_race())
    assert result["status"] == 412
    assert json.loads(result["body"]) == {"detail": STALE_ACCOUNT_MSG}


def test_list_tracking_requests_checks_account_id_and_admin_namespace(app, ann):
    old_id = ann.account_id
    assert ann.post("/api/me/holdings/track", {"keys": [ITC]}).status_code == 200
    assert len(app.state.db.list_tracking_requests("ann", expected_account_id=old_id, from_env=False)) == 1
    with pytest.raises(StaleAccountError):
        app.state.db.list_tracking_requests("ann", expected_account_id=ENV_ADMIN_ACCOUNT_ID, from_env=False)
    with pytest.raises(StaleAccountError):
        app.state.db.list_tracking_requests("admin", expected_account_id=old_id, from_env=True)
    app.state.users.delete("ann")
    app.state.users.create("ann", "viewer", "ann-password-1")
    with pytest.raises(StaleAccountError):
        app.state.db.list_tracking_requests("ann", expected_account_id=old_id, from_env=False)


def test_v8_to_v9_detaches_legacy_deleted_and_predating_tracking_links(tmp_path, monkeypatch):
    path = tmp_path / "v8_track.db"
    conn = sqlite3.connect(path)
    try:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 9)))
        conn.execute("DROP TABLE tracking_requests")
        conn.execute("PRAGMA user_version = 8")
        conn.execute(
            "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, updated_at, created_via) "
            "VALUES ('ann', 'viewer', 'h1', 0, 1, '2026-12-10T00:00:00+00:00', '2026-12-10T00:00:00+00:00', 'admin')"
        )
        conn.execute(
            "INSERT INTO reserved_usernames (username, reason, reserved_at) "
            "VALUES ('oldbob', 'deleted', '2026-12-05T00:00:00+00:00')"
        )
        conn.commit()
    finally:
        conn.close()

    # Seed Delta tracking table using the v8 DB's identity key before upgrading to v9.
    raw_conn = sqlite3.connect(path)
    try:
        identity_key = raw_conn.execute("SELECT secret FROM tracking_identity WHERE id = 1").fetchone()[0]
    finally:
        raw_conn.close()

    db = Db(path)
    db.tracking_path = app_settings.TRACKING_REQUESTS_PATH
    db._identity_key = identity_key
    rows = {}
    for uname, sym, when in (
        ("oldbob", "DABUR.NS", "2026-12-01T00:00:00+00:00"),
        ("ann", "VOLTAS.NS", "2026-12-02T00:00:00+00:00"),
        ("ann", "ITC.NS", "2026-12-12T00:00:00+00:00"),
        ("admin", "TCS.NS", "2026-12-01T00:00:00+00:00"),
    ):
        rid = db._id(uname, sym)
        rows[rid] = dict(
            request_id=rid, symbol=sym, name=sym, exchange="NSE", type="EQUITY",
            requested_at=when, configured=False, configured_at=None, last_checked_at=when,
            review_status=None, reviewed_at=None,
        )
    db._write_requests(rows, mode="error")

    # Simulate an interrupted detach on first upgrade: flag stays set and retry completes cleanly.
    real_write = db._write_requests

    def fail_write(_rows, mode="overwrite"):
        raise OSError("delta down")

    monkeypatch.setattr(db, "_write_requests", fail_write)
    with pytest.raises(OSError, match="delta down"):
        db.init(admin_username="admin")
    monkeypatch.setattr(db, "_write_requests", real_write)

    with sqlite3.connect(path) as check:
        assert check.execute("SELECT 1 FROM portfolio_meta WHERE key = 'tracking_detach_pending'").fetchone() is not None

    db.init(admin_username="admin")
    with sqlite3.connect(path) as check:
        assert check.execute("SELECT 1 FROM portfolio_meta WHERE key = 'tracking_detach_pending'").fetchone() is None

    # Idempotent repeat.
    db.detach_legacy_tracking_links(admin_username="admin")

    # Queue keeps all four anonymous requests.
    assert {r.symbol for r in db.list_requested_symbols()} == {"DABUR.NS", "VOLTAS.NS", "ITC.NS", "TCS.NS"}
    # Current ann keeps only her post-created_at request; admin keeps TCS.NS.
    assert {r.symbol for r in db.list_tracking_requests("ann")} == {"ITC.NS"}
    assert {r.symbol for r in db.list_tracking_requests("admin")} == {"TCS.NS"}
    # Recreated oldbob sees nothing.
    db.insert_user(UserRecord("oldbob", "viewer", "h2", False, 1, "2026-12-20T00:00:00+00:00", "2026-12-20T00:00:00+00:00"),
                   lift_reservation=True)
    assert db.list_tracking_requests("oldbob") == []


def test_rejected_key_instance_cannot_write_after_other_instance_deletes_last_row(
    tmp_path, warehouse_root, fake_queue, fake_scheduler, fake_sql
):
    make_config_store(tmp_path / "cfg")
    common = dict(password=TEST_PASSWORD, state_dir=tmp_path / "state",
                  repo_dir=Path(__file__).resolve().parents[2], log_retention_days=90, lock_wait_s=600,
                  spark_master_ui_url="http://spark-master:9080", server_host="localhost", username="admin",
                  return_origins=(UI_ORIGIN,))
    key_a = "a" * 40
    key_b = "b" * 40
    app_a = create_app(Settings(secret_key=key_a, **common), queue=fake_queue, scheduler=fake_scheduler,
                       sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                       config_store_path=tmp_path / "cfg")
    ann_a = Person(app_a, "ann")
    item = ann_a.create("OnlyRow").json()

    app_b = create_app(Settings(secret_key=key_b, **common), queue=fake_queue, scheduler=fake_scheduler,
                       sql_engine=fake_sql, start_background=False, warehouse=Warehouse(warehouse_root),
                       config_store_path=tmp_path / "cfg")
    assert app_b.state.portfolio_key_ok is False
    ann_b = Person(app_b, "ann")
    assert ann_b.create("MustFail").status_code == 503

    # Good instance deletes the last remaining row.
    assert ann_a.post(f"/api/me/portfolios/{item['id']}/delete", {"version": 1}).status_code == 200
    with app_a.state.db._conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0] == 0

    # Rejected instance MUST still refuse reads and writes until a restart replaces key_check on the empty store.
    assert ann_b.get("/api/me/portfolios").status_code == 503
    assert ann_b.create("StillMustFail").status_code == 503
    with app_a.state.db._conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM portfolios_sealed").fetchone()[0] == 0


@pytest.mark.parametrize("name", REFUSED_PORTFOLIO_NAMES)
def test_clean_name_refuses_shared_identifier_vectors(ann, name):
    item = ann.create("Valid Target").json()
    expected = {"detail": "Leave account numbers, PAN and e-mail addresses out of the name."}
    r_create = ann.create(name)
    assert r_create.status_code == 422 and r_create.json() == expected, name
    r_rename = ann.post(f"/api/me/portfolios/{item['id']}/rename", {"version": 1, "name": name})
    assert r_rename.status_code == 422 and r_rename.json() == expected, name


@pytest.mark.parametrize("name", ALLOWED_PORTFOLIO_NAMES)
def test_clean_name_allows_shared_safe_vectors(ann, name):
    r_create = ann.create(name)
    assert r_create.status_code == 201, name
    item = r_create.json()
    r_rename = ann.post(f"/api/me/portfolios/{item['id']}/rename", {"version": 1, "name": f"{name}!"})
    assert r_rename.status_code == 200, name


@pytest.mark.parametrize("qty", [1_000_000_000, 1234567890])
def test_quantity_at_or_above_billion_refused_as_account_number(ann, caplog, qty):
    item = ann.create("Qty Test", [(REL, 999_999_999, None)]).json()
    expected = {"detail": "That quantity looks like an account number"}
    with caplog.at_level(logging.DEBUG):
        r_create = ann.create("Too Big", [(REL, qty, None)])
        r_replace = ann.post(f"/api/me/portfolios/{item['id']}/holdings", {"version": 1, "holdings": _rows([(REL, qty, None)])})
    assert r_create.status_code == 422 and r_create.json() == expected
    assert r_replace.status_code == 422 and r_replace.json() == expected
    assert str(qty) not in r_create.text and str(qty) not in r_replace.text and str(qty) not in caplog.text
