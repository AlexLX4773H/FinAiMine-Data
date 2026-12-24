"""Uploaded portfolios: matching holdings to the official lists, private storage, valuation and tracking requests."""

import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from jobrunner import tracking, tracking_store
from jobrunner.config import Settings
from jobrunner.db import Db, StaleAccountError
from jobrunner.main import create_app
from jobrunner.platform.instruments import Query, load_instruments, match, valid_isin
from jobrunner.platform.portfolio import build_portfolio_overview
from jobrunner.platform.warehouse import Warehouse
from jobrunner.portfolio_store import Holding, PortfolioChanged, PortfolioNotFound, PortfolioStore
from jobrunner.users import CurrentUser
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
        self.headers = {**JSON_WRITE_HDR, "X-FinAiMine-Expected-User": name}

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
        assert conn.execute("SELECT COUNT(*) FROM portfolios").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM portfolio_holdings").fetchone()[0] == 0


def test_a_write_that_outlives_its_account_is_refused(app, ann):
    store = PortfolioStore(app.state.db)
    app.state.users.delete("ann")
    with pytest.raises(StaleAccountError):
        store.create(CurrentUser("ann", "viewer", False), "x", [])


def test_an_account_named_like_the_env_admin_is_somebody_else(app):
    store = PortfolioStore(app.state.db)
    admin = CurrentUser("boss", "admin", True)
    app.state.users.create("boss", "viewer", "boss-password-1")
    row = store.create(admin, "Admin's", [])
    with pytest.raises(PortfolioNotFound):
        store.holdings(CurrentUser("boss", "viewer", False), row.id)


def test_two_tabs_replacing_at_once_leave_one_winner(app, ann):
    item = ann.create().json()
    store, user = PortfolioStore(app.state.db), CurrentUser("ann", "viewer", False)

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
