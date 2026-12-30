"""US tracking requests: asking, reviewing, and what happens to them when an account goes."""

import json
from types import SimpleNamespace

import pytest
from deltalake import DeltaTable

from config import settings as cfg
from config import store
from config.markets import IN, US
from jobrunner import tracking
from jobrunner.db import TrackingDetachError
from tests.jobrunner.us_world import PASSWORD, workspace_login, world, WRITE

QUOTES = [
    {"symbol": "PLTR", "quoteType": "EQUITY", "exchange": "NMS", "exchDisp": "NASDAQ", "shortname": "Palantir"},
    {"symbol": "BRK-A", "quoteType": "EQUITY", "exchange": "NYQ", "exchDisp": "NYSE", "longname": "Berkshire A"},
    {"symbol": "SPY", "quoteType": "ETF", "exchange": "PCX", "exchDisp": "NYSEArca", "longname": "SPDR S&P 500"},
    {"symbol": "TCEHY", "quoteType": "EQUITY", "exchange": "PNK", "exchDisp": "OTC Markets"},
    {"symbol": "VFIAX", "quoteType": "MUTUALFUND", "exchange": "NAS", "exchDisp": "NASDAQ"},
    {"symbol": "RELIANCE.NS", "quoteType": "EQUITY", "exchange": "NSI", "exchDisp": "NSE", "longname": "Reliance"},
    {"symbol": "SAP.DE", "quoteType": "EQUITY", "exchange": "GER", "exchDisp": "XETRA"},
    {"symbol": "NOEXCH", "quoteType": "EQUITY", "exchDisp": "NASDAQ"},
    {"symbol": "ES=F", "quoteType": "FUTURE", "exchange": "CME"},
]


@pytest.fixture
def yahoo(world, monkeypatch):
    monkeypatch.setattr(tracking, "yf", SimpleNamespace(Search=lambda *a, **k: SimpleNamespace(quotes=QUOTES)))


def test_us_tracking_search_offers_only_us_listed_shares_and_etfs(world, yahoo):
    c = world.client("writer")
    assert c.get("/api/tracking/search?q=a&market=us").json() == [
        {"symbol": "PLTR", "name": "Palantir", "exchange": "NASDAQ", "type": "EQUITY"},
        {"symbol": "BRK-A", "name": "Berkshire A", "exchange": "NYSE", "type": "EQUITY"},
        {"symbol": "SPY", "name": "SPDR S&P 500", "exchange": "NYSEArca", "type": "ETF"}]
    india = [i["symbol"] for i in c.get("/api/tracking/search?q=a").json()]
    assert india == ["PLTR", "BRK-A", "SPY", "TCEHY", "VFIAX", "RELIANCE.NS", "SAP.DE", "NOEXCH"]


def test_us_tracking_search_asks_yahoo_for_a_share_class_its_way(world, monkeypatch):
    asked = []
    monkeypatch.setattr(tracking, "yf", SimpleNamespace(Search=lambda q, **k: asked.append(q) or SimpleNamespace(quotes=[])))
    c = world.client("writer")
    c.get("/api/tracking/search?q=BF.B&market=us"), c.get("/api/tracking/search?q=BF.B")
    assert asked == ["BF-B", "BF.B"]


def _ask(c, symbol, market="us"):
    return c.post(f"/api/tracking/requests?market={market}", json={"symbol": symbol}, headers=WRITE)


def test_us_requests_are_kept_apart_from_indias(world, yahoo):
    c = world.client("writer")
    before = DeltaTable(str(cfg.TRACKING_REQUESTS_PATH)).version()
    assert _ask(c, "PLTR").status_code == 201 and _ask(c, "PLTR").status_code == 200
    for symbol in ("TCEHY", "VFIAX", "RELIANCE.NS"):
        r = _ask(c, symbol)
        assert r.status_code == 422 and "US exchange" in r.json()["detail"], symbol
    assert [r["symbol"] for r in c.get("/api/tracking/requests?market=us").json()] == ["PLTR"]
    assert c.get("/api/tracking/requests").json() == []
    assert DeltaTable(str(cfg.TRACKING_REQUESTS_PATH)).version() == before
    world.app.state.users.set_role("writer1", "reader")
    assert _ask(c, "SPY").status_code == 403
    world.app.state.users.set_role("writer1", "writer")
    assert [r["symbol"] for r in c.get("/api/tracking/requests?market=us").json()] == ["PLTR"]


def test_enabling_a_us_request_edits_only_the_us_list(world, yahoo):
    _ask(world.client("writer"), "PLTR")
    _ask(world.client("writer"), "RELIANCE.NS", "in")
    india = (world.config / "universe.json").read_bytes()
    boss = workspace_login(world, "contributor1")
    page = boss.get("/tracking-requests?market=us").text
    assert "PLTR" in page and "RELIANCE.NS" not in page
    assert "PLTR" not in boss.get("/tracking-requests").text
    r = boss.post("/tracking-requests/PLTR/enable?market=us", headers={"X-CSRF-Token": boss.csrf},
                  follow_redirects=False)
    assert r.status_code == 303 and "market=us" in r.headers["location"]
    assert "PLTR is enabled" in boss.get(r.headers["location"]).text
    listed = json.loads((world.config / "us" / "universe.json").read_text(encoding="utf-8"))
    assert {"ticker": "PLTR", "name": "Palantir", "enabled": True} in listed["stocks"]
    assert listed["stocks"][0]["cik"] == "320193"
    assert (world.config / "universe.json").read_bytes() == india
    assert list((world.config / "us" / ".history").iterdir()) and not (world.config / ".history").exists()
    assert world.client("writer").get("/api/tracking/requests?market=us").json()[0]["configured"] is True


def test_us_bulk_review_stays_in_the_us(world, yahoo):
    for symbol in ("PLTR", "SPY"):
        _ask(world.client("writer"), symbol)
    boss = workspace_login(world, "contributor1")
    form = {"csrf_token": boss.csrf, "action": "reject", "symbols": ["PLTR"]}
    r = boss.post("/tracking-requests/bulk?market=us", data=form, follow_redirects=False)
    assert r.status_code == 303 and "market=us" in r.headers["location"]
    r = boss.post("/tracking-requests/bulk?market=us", data={**form, "action": "enable", "symbols": ["SPY"]},
                  follow_redirects=False)
    assert r.status_code == 303
    assert {r["symbol"]: (r["configured"], r["review_status"]) for r in
            world.client("writer").get("/api/tracking/requests?market=us").json()} == {
        "PLTR": (False, "rejected"), "SPY": (True, None)}
    assert boss.post("/tracking-requests/bulk", data=form, follow_redirects=False).status_code == 404


def test_a_full_us_list_takes_no_more(world, yahoo, monkeypatch):
    _ask(world.client("writer"), "PLTR")
    full = {"schema_version": 1, "stocks": [{"ticker": f"S{i}"} for i in range(store.MAX_STOCKS)]}
    path = world.config / "us" / "universe.json"
    path.write_text(json.dumps(full), encoding="utf-8")
    before = path.read_bytes()
    boss = workspace_login(world, "contributor1")
    for url, data in (("/tracking-requests/PLTR/enable?market=us", {}),
                      ("/tracking-requests/bulk?market=us", {"action": "enable", "symbols": ["PLTR"]})):
        r = boss.post(url, data={"csrf_token": boss.csrf, **data}, follow_redirects=False)
        assert r.status_code == 400 and "1000" in r.text
    assert path.read_bytes() == before


def test_review_pages_hide_the_us_from_a_reader(world, yahoo):
    _ask(world.client("writer"), "PLTR")
    _ask(world.client("writer"), "RELIANCE.NS", "in")
    (world.config / "universe.json").write_text(json.dumps({"schema_version": 1}), encoding="utf-8")
    reader, writer = workspace_login(world, "reader1"), workspace_login(world, "writer1")
    assert "market=us" not in reader.get("/tracking-requests").text
    assert "market=us" in writer.get("/tracking-requests").text
    assert reader.get("/tracking-requests?market=us").status_code == 403
    assert "(1<" in reader.get("/partials/tracking-pending").text
    assert "(2<" in writer.get("/partials/tracking-pending").text
    assert "(2<" in writer.get("/tracking-requests").text


# ------------------------------------------------------------------ account life
def _names(db, market, username):
    return [r.symbol for r in db.tracking(market).list_tracking_requests(username)]


def _versions():
    return [DeltaTable(str(p)).version() for p in (cfg.TRACKING_REQUESTS_PATH, cfg.tracking_requests_path(US))]


@pytest.fixture
def asked(world, yahoo):
    _ask(world.client("writer"), "PLTR")
    _ask(world.client("writer"), "RELIANCE.NS", "in")
    assert (_names(world.db, IN, "writer1"), _names(world.db, US, "writer1")) == (["RELIANCE.NS"], ["PLTR"])
    return world


def test_deleting_an_account_detaches_its_requests_in_both_countries(asked):
    asked.app.state.users.delete("writer1")
    asked.app.state.users.create("writer1", "writer", PASSWORD)
    for market, symbol in ((IN, "RELIANCE.NS"), (US, "PLTR")):
        assert _names(asked.db, market, "writer1") == []
        assert [r.symbol for r in asked.db.tracking(market).list_requested_symbols()] == [symbol]


@pytest.mark.parametrize("broken", [IN, US], ids=["india fails", "us fails"])
def test_a_failed_delete_leaves_both_tables_as_they_were(asked, monkeypatch, broken):
    rows = [asked.db.tracking(m)._read_requests() for m in (IN, US)]

    def boom(*a, **k):
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(asked.db.tracking(broken), "_write_requests", boom)
        with pytest.raises(TrackingDetachError):
            asked.app.state.users.delete("writer1")
    assert [asked.db.tracking(m)._read_requests() for m in (IN, US)] == rows
    assert asked.app.state.users.get("writer1") is not None
    asked.app.state.users.delete("writer1")
    assert _names(asked.db, IN, "writer1") == _names(asked.db, US, "writer1") == []


def test_a_write_that_landed_and_then_failed_is_undone_too(asked, monkeypatch):
    india = asked.db.tracking(IN)
    real, rows = india._write_requests, india._read_requests()
    calls = []

    def late(*a, **k):
        calls.append(real(*a, **k))
        if len(calls) == 1:
            raise OSError("lost the answer")

    monkeypatch.setattr(india, "_write_requests", late)
    with pytest.raises(TrackingDetachError):
        asked.app.state.users.delete("writer1")
    assert india._read_requests() == rows and _names(asked.db, US, "writer1") == ["PLTR"]


def test_when_the_undo_fails_nobody_inherits_the_requests(asked, monkeypatch):
    us, india = asked.db.tracking(US), asked.db.tracking(IN)
    real, writes = us._write_requests, []

    def once(*a, **k):
        writes.append(1)
        if len(writes) > 1:
            raise OSError("still broken")
        return real(*a, **k)

    with monkeypatch.context() as patch:
        patch.setattr(us, "_write_requests", once)
        patch.setattr(india, "_write_requests", lambda *a, **k: (_ for _ in ()).throw(OSError("broken")))
        with pytest.raises(TrackingDetachError):
            asked.app.state.users.delete("writer1")
    # The account and its Indian request stay; its US request is still there, under nobody's name.
    assert _names(asked.db, IN, "writer1") == ["RELIANCE.NS"] and _names(asked.db, US, "writer1") == []
    assert [r.symbol for r in us.list_requested_symbols()] == ["PLTR"]


def test_a_reserved_name_given_out_again_starts_without_us_requests(asked):
    with asked.db._conn() as conn:  # a name freed outside delete_user
        conn.execute("DELETE FROM users WHERE username = 'writer1'")
        conn.execute("INSERT INTO reserved_usernames VALUES ('writer1', 'historical', '2026-12-01T00:00:00+00:00')")
    asked.app.state.users.create("writer1", "writer", PASSWORD)
    assert _names(asked.db, IN, "writer1") == _names(asked.db, US, "writer1") == []


def test_the_upgrade_that_detaches_old_names_covers_both(asked):
    with asked.db._conn() as conn:
        conn.execute("UPDATE users SET created_at = '2099-01-01T00:00:00+00:00' WHERE username = 'writer1'")
        conn.execute("INSERT INTO portfolio_meta (key, value) VALUES ('tracking_detach_pending', X'31')")
    assert asked.db.detach_legacy_tracking_links(admin_username="admin") == 2
    assert _names(asked.db, IN, "writer1") == _names(asked.db, US, "writer1") == []
    before = _versions()
    assert asked.db.detach_legacy_tracking_links(admin_username="admin") == 0 and _versions() == before


def test_accounts_without_us_requests_never_create_the_us_table(world):
    world.app.state.users.delete("writer1")
    world.app.state.users.create("writer1", "writer", PASSWORD)
    assert world.client("contributor").get("/api/tracking/requests?market=us").json() == []
    assert not cfg.tracking_requests_path(US).exists()
