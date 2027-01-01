"""US stocks in the dashboard API: who may ask, what they get, and that India's answers never change."""

import dataclasses
import gc
import re
import threading
import weakref
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from config import store
from config.markets import IN, US
from jobrunner import tokens, tracking
from jobrunner.country import country
from jobrunner.intraday_live import IntradayLiveService, YahooBudget
from jobrunner.main import create_app
from jobrunner.platform import stock_rows
from jobrunner.platform.calc import dated, window_return_pct
from jobrunner.platform.company_financials import build_fundamentals
from jobrunner.platform.predictions import load_prediction_snapshot
from jobrunner.platform.universe import as_stored
from jobrunner.platform.warehouse import TABLES, Warehouse
from jobrunner.users import US_ACCESS_DENIED_MSG, CurrentUser, sees_us
from tests.jobrunner.us_world import LAST, login, PASSWORD, results_rows, workspace_login, world, WRITE

DENIED = "US stocks are not available to this account."
INDIAN = ("RELIANCE", "TCS", "INFY", "HDFCBANK", "^NSEI", ".NS")

# Every route that has US data: path (without market), and what a Writer's answer must contain.
US_ROUTES = [
    ("/api/market/overview", "AAPL"),
    ("/api/search?q=aapl", "AAPL"),
    ("/api/stocks", "AAPL"),
    ("/api/stocks/AAPL", "AAPL"),
    ("/api/stocks/AAPL/history", "AAPL"),
    ("/api/stocks/AAPL/intraday", "AAPL"),
    ("/api/stocks/AAPL/shareholding", "AAPL"),
    ("/api/stocks/AAPL/financial-performance", "AAPL"),
    ("/api/stocks/AAPL/scores", "AAPL"),
    ("/api/news", "AAPL"),
    ("/api/predictions/board", "pooled-gb"),
    ("/api/predictions/latest", "AAPL"),
    ("/api/predictions/stocks/AAPL", "AAPL"),
    ("/api/tracking/requests", "[]"),
]
SP500 = "/api/index/sp500/history"
US_KEYS = ("us:watchlist", "us:layouts", "us:prefs", "us:drawings:BRK-B")


def _us(path: str) -> str:
    return f"{path}{'&' if '?' in path else '?'}market=us"


US_PATHS = [(_us(path), text) for path, text in US_ROUTES] + [(SP500, "6002.0")]


def _is_private(r) -> bool:
    return r.headers.get("cache-control") == "private, no-store"


# ------------------------------------------------------------------ the rule
def test_only_listed_roles_see_the_us():
    allowed = {role for role in ("viewer", "reader", "reader_plus", "writer", "contributor", "admin", "owner", "", "Writer")
               if sees_us(CurrentUser("x", role, False, "id"))}
    assert allowed == {"reader_plus", "writer", "contributor", "admin"}
    assert US_ACCESS_DENIED_MSG == DENIED


def test_session_answers_say_who_sees_the_us(world):
    for role, sees in (("viewer", False), ("reader", False), ("reader_plus", True), ("writer", True), ("contributor", True), ("admin", True)):
        c = world.client(role)
        assert c.get("/api/me").json()["us_access"] is sees
        assert c.get("/ui/whoami").json()["us_access"] is sees


@pytest.mark.parametrize("public", [False, True], ids=["internal", "public"])
def test_viewer_and_reader_every_us_route_is_refused(world, public, monkeypatch):
    opened = []
    real = Warehouse._entry
    monkeypatch.setattr(Warehouse, "_entry", lambda self, key: opened.append(self.market.id) or real(self, key))
    for role in ("viewer", "reader"):
        c = world.client(role, public)
        for path, _ in US_PATHS:
            r = c.get(path)
            assert (r.status_code, r.json()) == (403, {"detail": DENIED}), f"{role} {path}"
            assert _is_private(r), path
    assert "US" not in opened  # a refusal never opens a US table


@pytest.mark.parametrize("public", [False, True], ids=["internal", "public"])
@pytest.mark.parametrize("role", ["reader_plus", "writer"])
def test_us_roles_get_only_us_data(world, public, role):
    c = world.client(role, public)
    for path, text in US_PATHS:
        r = c.get(path)
        assert r.status_code == 200 and text in r.text, f"{path}: {r.status_code} {r.text[:300]}"
        assert not any(name in r.text for name in INDIAN), path
        assert _is_private(r), path


def test_signed_out_is_401_before_anything_else(world):
    c = TestClient(world.app)
    for path in (*(p for p, _ in US_PATHS), "/api/stocks?market=uk", "/api/funds?market=us"):
        assert c.get(path).status_code == 401, path


@pytest.mark.parametrize("query", ["market=uk", "market=US", "market=", "market=%20us", "market=in&market=us",
                                   "market=us&market=in"])
def test_any_other_market_is_422_for_everyone(world, query):
    for role in ("reader", "writer"):
        c = world.client(role)
        for path, _ in US_ROUTES:
            r = c.get(f"{path}{'&' if '?' in path else '?'}{query}")
            assert r.status_code == 422, f"{role} {path} {query}"


def test_a_role_without_a_name_gets_nothing(world, monkeypatch):
    c = world.client("writer")
    monkeypatch.setattr("jobrunner.auth.ROLES", ("viewer", "reader", "reader_plus", "writer", "contributor", "admin", "guest"))
    monkeypatch.setattr("jobrunner.users.ROLES", ("viewer", "reader", "reader_plus", "writer", "contributor", "admin", "guest"))
    real = world.app.state.users._resolve
    monkeypatch.setattr(world.app.state.users, "_resolve",
                        lambda *a, **k: dataclasses.replace(real(*a, **k), role="guest"))
    for path, _ in US_PATHS:
        assert c.get(path).status_code == 403, path


# ------------------------------------------------------------------ India
def test_india_is_the_same_with_and_without_the_parameter(world):
    paths = ["/api/market/overview", "/api/search?q=re", "/api/search?q=nifty", "/api/stocks", "/api/stocks/RELIANCE",
             "/api/stocks/RELIANCE/history", "/api/stocks/RELIANCE/shareholding", "/api/news", "/api/funds",
             "/api/stocks/RELIANCE/financial-performance", "/api/predictions/board", "/api/predictions/latest",
             "/api/tracking/requests"]
    for role in ("viewer", "writer"):
        c = world.client(role)
        for path in paths:
            plain, asked = c.get(path), c.get(f"{path}{'&' if '?' in path else '?'}market=in")
            assert plain.status_code == 200 and plain.content == asked.content, path
            assert plain.headers.get("cache-control") == asked.headers.get("cache-control"), path
            assert "AAPL" not in plain.text and '"derived"' not in plain.text and "snapshots" not in plain.text
    assert c.get("/api/stocks/AAPL").status_code == 404
    assert "cache-control" not in c.get("/api/news").headers and "cache-control" not in c.get("/api/search").headers


def test_funds_are_not_found_for_the_us(world):
    for role in ("viewer", "writer"):
        c = world.client(role)
        for path in ("/api/funds", "/api/funds/120716", "/api/funds/120716/nav", "/api/funds/calculator/search?q=uti"):
            assert c.get(_us(path)).status_code == 404, path
        assert c.post("/api/funds/calculator/nav?market=us", content="not json").status_code == 404
        assert c.get("/api/funds?market=in").json() == c.get("/api/funds").json()


# ------------------------------------------------------------------ every registered route
def _api_routes(routes):
    for route in routes:
        inner = getattr(route, "original_router", None)
        if inner is not None:
            yield from _api_routes(inner.routes)
        elif isinstance(route, APIRoute) and route.path.startswith("/api/"):
            yield route


def _depends_on(dependant, call) -> bool:
    return any(d.call is call or _depends_on(d, call) for d in dependant.dependencies)


SAMPLE = {"{symbol}": "AAPL", "{key:path}": "watchlist", "{code}": "120716", "{portfolio_id}": "p1", "{request_id}": "1",
          "{name}": "universe", "{version}": "1", "{source}": "prices"}


CONFIG_ROUTES = {
    "/api/config", "/api/config/{name}", "/api/config/{name}/history",
    "/api/config/{name}/restore/{version}", "/api/state", "/api/state/{source}", "/api/state/{source}/reset",
}


def test_no_api_route_gives_a_reader_anything_of_the_us(world):
    """Asks every registered route for the US as a Reader. A new route must refuse, ignore the question, or 404."""
    c = world.client("reader")
    workspace = workspace_login(world, "reader1")
    seen = set()
    for route in _api_routes(world.app.routes):
        path = route.path
        for key, value in SAMPLE.items():
            path = path.replace(key, value)
        for method in sorted(route.methods | {"HEAD"}):
            for asker in (c, workspace):
                headers = {**WRITE, "Content-Type": "application/json"}
                r = asker.request(method, f"{path}?market=us&q=aapl", headers=headers,
                                  content=None if method in ("GET", "HEAD") else "{}")
                # The Wiki is this repository's own text about models and tables, not US data.
                assert route.path == "/api/wiki" or not any(word in r.text for word in ("Apple", "Berkshire", "BRK-B", "^GSPC", "us_gold")), path
                if _depends_on(route.dependant, country):
                    if method == "HEAD":
                        expected = 405
                    elif route.path in CONFIG_ROUTES and asker is c:
                        expected = 401
                    else:
                        expected = 403
                    assert r.status_code == expected, f"{method} {route.path}"
                    seen.add(route.path)
        reads_market = "market" in {p.alias for p in route.dependant.query_params}
        assert not reads_market, f"{route.path} reads market itself; use jobrunner.country.country"
    assert seen == {re.sub(r"AAPL", "{symbol}", p.partition("?")[0]) for p, _ in US_ROUTES} | {"/api/tracking/search"} | CONFIG_ROUTES


def test_a_readers_token_reaches_no_us_state_or_config(world, monkeypatch):
    monkeypatch.setattr(store, "root", lambda market=None: world.config / (market or IN).config_subdir)
    raw = tokens.create(world.db, "reader-token", "reader")
    c = TestClient(world.app, headers={"Authorization": f"Bearer {raw}"})
    for path in ("/api/config", "/api/config/universe", "/api/config/universe/history", "/api/state",
                 "/api/state/prices"):
        plain = c.get(path)
        assert plain.status_code == 200
        assert "AAPL" not in plain.text
        us = c.get(_us(path))
        assert (us.status_code, us.json()) == (403, {"detail": DENIED}), path
        assert _is_private(us), path
    for path in ("/api/config/us", "/api/config/us%2Funiverse", "/api/state/sec_filings", "/api/state/us%2Fprices"):
        assert c.get(path).status_code == 404, path
    for path, _ in US_PATHS:  # the dashboard's routes take no token at all
        assert c.get(path).status_code == 401, path


# ------------------------------------------------------------------ losing access
def test_a_writer_made_reader_is_refused_on_the_next_request(world):
    c = world.client("writer")
    assert c.get("/api/stocks?market=us").status_code == 200
    world.app.state.users.set_role("writer1", "reader")
    for path, _ in US_PATHS:
        assert c.get(path).status_code == 403, path
    assert c.get("/api/me/state/us%3Awatchlist").status_code == 403


@pytest.mark.parametrize("change, status, detail", [
    (lambda users: users.set_role("writer1", "reader"), 403, DENIED),
    (lambda users: users.set_disabled("writer1", True), 401, "login required"),
])
def test_a_request_waiting_on_yahoo_ends_when_access_is_lost(world, change, status, detail):
    asked, answer = threading.Event(), threading.Event()

    def slow(ticker, sessions, *, symbol):
        asked.set()
        assert answer.wait(10)
        return {"symbol": "AAPL", "source": "s", "interval_min": 5, "sessions": [], "prev_close": 1.0, "bars": [],
                "market": "open", "status": "live", "updated_at": None, "next_refresh_at": None}

    c = world.client("writer")
    world.app.state.us_intraday_live.get = slow
    got = []
    waiting = threading.Thread(target=lambda: got.append(c.get("/api/stocks/AAPL/intraday?market=us")))
    waiting.start()
    assert asked.wait(10)
    change(world.app.state.users)
    answer.set()
    waiting.join(10)
    assert (got[0].status_code, got[0].json()) == (status, {"detail": detail}) and _is_private(got[0])
    assert int(got[0].headers["content-length"]) == len(got[0].content)


def test_a_us_request_is_not_filed_once_access_is_lost(world, monkeypatch):
    def search(*a, **k):
        world.app.state.users.set_role("writer1", "reader")
        return SimpleNamespace(quotes=[{"symbol": "PLTR", "quoteType": "EQUITY", "exchange": "NMS"}])

    monkeypatch.setattr(tracking, "yf", SimpleNamespace(Search=search))
    r = world.client("writer").post("/api/tracking/requests?market=us", json={"symbol": "PLTR"}, headers=WRITE)
    assert r.status_code == 403
    assert world.db.tracking(US).list_requested_symbols() == []


# ------------------------------------------------------------------ saved state
@pytest.mark.parametrize("public", [False, True], ids=["internal", "public"])
def test_us_state_keys_need_us_access(world, public):
    writer = world.client("writer", public)
    for key in US_KEYS:
        url = f"/api/me/state/{key.replace(':', '%3A')}"
        assert writer.put(url, json={"value": ["AAPL"], "version": 0}).status_code == 200
        assert writer.get(url).json() == {"key": key, "value": ["AAPL"], "version": 1}
        for role in ("viewer", "reader"):
            c = world.client(role, public)
            assert (c.get(url).status_code, c.get(url).json()) == (403, {"detail": DENIED})
            assert c.put(url, json={"value": 1, "version": 0}).status_code == 403
    # Kept while the role is lower, and back with it.
    world.app.state.users.set_role("writer1", "reader")
    assert writer.get("/api/me/state/us%3Aprefs").status_code == 403
    assert writer.get("/api/me/state/prefs").status_code == 200
    world.app.state.users.set_role("writer1", "writer")
    assert writer.get("/api/me/state/us%3Aprefs").json()["version"] == 1


def test_keys_that_do_not_exist(world):
    for key in ("us:formulas", "us:", "US:watchlist", "us:us:watchlist", "in:watchlist", "us:drawings:brk-b"):
        for role in ("reader", "writer"):
            assert world.client(role).get(f"/api/me/state/{key.replace(':', '%3A')}").status_code == 400, key


# ------------------------------------------------------------------ what the answers say
def test_indian_only_fields_are_missing_not_zero(world):
    c = world.client("writer")
    row = next(r for r in c.get("/api/stocks?market=us").json()["stocks"] if r["symbol"] == "AAPL")
    assert row["delivery_pct"] is row["delivery_avg_20_pct"] is None and row["delivery_spike"] is False
    quote = c.get("/api/stocks/AAPL?market=us").json()["quote"]
    assert quote["delivery_qty"] is quote["delivery_pct"] is None and quote["close"] == 302.0
    overview = c.get("/api/market/overview?market=us").json()
    assert overview["breadth"]["delivery_spikes"] == 0 and overview["movers"]["delivery_spikes"] == []
    assert overview["nifty"]["close"] == 6002.0 and overview["as_of"] == LAST


def test_us_search_finds_the_index_and_no_funds(world):
    c = world.client("writer")
    for q in ("s&p", "sp500", "sp", "s&p 500", "SP500"):
        results = c.get("/api/search", params={"q": q, "market": "us"}).json()["results"]
        assert results[0] == {"kind": "index", "id": "sp500", "name": "S&P 500", "last": 6002.0,
                              "ret_1d_pct": pytest.approx(0.0333, abs=1e-3)}, q
    assert c.get("/api/search?q=nifty&market=us").json() == {"results": []}
    assert c.get("/api/search?q=120716&market=us").json() == {"results": []}


def test_us_financials_come_from_the_sec(world):
    body = world.client("writer").get("/api/stocks/AAPL/financial-performance?market=us").json()
    assert body["source"] == "SEC" and body["scope"] == "consolidated"
    assert [q.get("derived") for q in body["quarters"]] == [True, None, None, None, True]
    assert all(("derived" in q) == (q.get("derived") is True) for q in body["quarters"] + body["years"])
    assert {p["source"] for p in body["quarters"] + body["years"]} == {"SEC"}
    assert body["quarters"][-1]["comparison_end"] == "2026-06-27" and body["quarters"][-1]["revenue_change"] == 5.0


def test_us_fundamentals_use_four_quarters_that_end_on_saturdays(world):
    f = world.client("writer").get("/api/stocks/AAPL?market=us").json()["fundamentals"]
    assert (f["ttm_end"], f["revenue"], f["net_income"]) == ("2026-09-26", 477.0, 132.0)
    assert (f["eps"], f["market_cap"], f["face_value"], f["book_value"]) == (13.2, 3020.0, None, None)
    assert f["metric_sources"] == {
        "net_income": "SEC", "revenue": "SEC", "eps": "SEC", "profit_margin_pct": "SEC", "pe": "calculated",
        "issued_shares": "Yahoo Finance", "market_cap": "calculated", "dividend_yield_pct": "Yahoo Finance"}


def _fundamentals(results, market=US, **profile):
    return build_fundamentals(close=100.0, price_as_of=LAST, yahoo_row=None, market=market,
                              profile_row=pd.Series({"issued_shares": 10.0, "source": "yahoo", **profile}),
                              results_df=pd.DataFrame(results))


def test_a_missing_us_source_never_becomes_nse():
    f = _fundamentals(results_rows(source=None), source=None, face_value=1.0)
    assert f.net_income == 132.0 and "NSE" not in f.metric_sources.values()
    assert "net_income" not in f.metric_sources and "issued_shares" not in f.metric_sources


def test_us_quarters_still_need_to_follow_each_other():
    rows = [r for r in results_rows() if r["period_type"] == "quarter"]
    assert _fundamentals(rows).ttm_end == "2026-09-26"
    assert _fundamentals([r for r in rows if r["period_end"] != "2026-03-28"]).ttm_end is None
    assert _fundamentals(rows, market=IN).ttm_end is None  # India's own rule is unchanged: month ends only
    # The same quarter filed again with another last day is one quarter (NVIDIA did this in 2010).
    again = dict(rows[-1], period_end="2026-09-25", published_at="2026-12-01", filing_id="again")
    assert _fundamentals([*rows, again]).net_income == 132.0


def test_us_shareholding_is_snapshots_and_may_pass_100(world):
    body = world.client("writer").get("/api/stocks/AAPL/shareholding?market=us").json()
    assert body == {"symbol": "AAPL", "source": "Yahoo Finance", "snapshots": [
        {"as_of": LAST, "insiders_pct": None, "institutions_pct": 107.844},
        {"as_of": "2026-12-01", "insiders_pct": 1.7, "institutions_pct": 66.5}]}
    empty = world.client("writer").get("/api/stocks/BRK-B/shareholding?market=us").json()
    assert empty["snapshots"] == [] and "quarters" not in empty


def test_a_share_class_may_be_written_with_a_dot(world):
    """BRK.B, as most US sites write it. India's symbols are taken as they are."""
    c = world.client("writer")
    for path in ("", "/history", "/intraday", "/shareholding", "/financial-performance", "/predictions"):
        dash, dot = (c.get(f"/api/stocks/{symbol}{path}?market=us") for symbol in ("BRK-B", "brk.b"))
        assert (dot.status_code, dot.json()) == (dash.status_code, dash.json()), path
    assert c.get("/api/stocks/BRK.B?market=us").json()["symbol"] == "BRK-B"
    assert [r["id"] for r in c.get("/api/search?q=brk.b&market=us").json()["results"]] == ["BRK-B"]
    assert c.get("/api/stocks/BRK.B").status_code == 404 and as_stored("BRK.B", IN) == "BRK.B"
    assert [as_stored(text, US) for text in ("apple inc. b", "3.M", "BF.B", "BRK.")] == ["apple inc. b", "3.M", "BF-B", "BRK."]


def test_us_news_uses_new_yorks_day(world):
    c = world.client("writer")
    body = c.get("/api/news?market=us").json()
    assert [(i["headline"], i["published_at_ist"]) for i in body["items"]] == [
        ("Apple evening", "2026-12-08T20:30:00-05:00")]
    assert body["summary"]["daily_14"][-1]["date"] == "2026-12-08"  # today in New York
    summer = c.get("/api/news?market=us&from=2026-07-01&to=2026-07-01").json()["items"]
    assert summer[0]["published_at_ist"] == "2026-07-01T10:00:00-04:00"
    assert c.get("/api/news?market=us&from=2026-12-09&to=2026-12-09").json()["items"] == []


def test_the_us_board_never_mentions_indian_owners(world):
    c = world.client("writer")
    text = {market: {m["id"]: m["description"] for m in c.get(f"/api/predictions/board?market={market}").json()["models"]}
            for market in ("in", "us")}
    assert "promoter, DII and FII shareholding" in text["in"]["stock-gb"]
    assert not re.search(r"promoter|DII|FII", " ".join(text["us"].values()))
    assert text["us"]["pooled-gb"] == text["in"]["pooled-gb"]


# ------------------------------------------------------------------ an empty US side
def test_a_new_install_without_us_tables_or_list_answers_empty(tmp_path, world):
    app = create_app(dataclasses.replace(world.settings, state_dir=tmp_path / "state2"), queue=object(),
                     scheduler=object(), sql_engine=object(), warehouse=Warehouse(tmp_path / "empty"),
                     config_store_path=tmp_path / "no-config", start_background=False)
    app.state.users.create("writer1", "writer", PASSWORD)
    c = login(app, "writer1")
    assert c.get("/api/stocks?market=us").json()["stocks"] == []
    overview = c.get("/api/market/overview?market=us").json()
    assert overview["as_of"] is None and overview["map"] == []
    assert c.get("/api/news?market=us").json()["items"] == []
    assert c.get("/api/predictions/latest?market=us").json()["guesses"] == []
    assert c.get("/api/search?q=s%26p&market=us").json()["results"][0]["last"] is None
    assert c.get(SP500).json()["bars"] == []
    assert c.get("/api/stocks/AAPL?market=us").status_code == 404
    assert c.get("/api/tracking/requests?market=us").json() == []


# ------------------------------------------------------------------ live prices
def _live_app_services(tmp_path, now, calls, budget=None, market=US, **over):
    return IntradayLiveService(
        fetcher=lambda ticker, start, end: calls.append(ticker), now_fn=lambda: now, mono_fn=lambda: 1000.0,
        market=market, budget=budget, live_enabled_fn=lambda: True, table_path=tmp_path / market.id / "bars",
        prices_path=tmp_path / market.id / "prices", lock_path=tmp_path / f"{market.id}.lock", **over)


@pytest.mark.parametrize("now, fetches", [
    (datetime(2026, 12, 8, 15, 0, tzinfo=timezone.utc), 1),   # Tuesday 10:00 in New York
    (datetime(2026, 12, 8, 14, 29, tzinfo=timezone.utc), 0),  # 09:29
    (datetime(2026, 12, 8, 21, 30, tzinfo=timezone.utc), 0),  # 16:30, the day not loaded yet
    (datetime(2026, 12, 9, 5, 0, tzinfo=timezone.utc), 0),    # India trades, New York sleeps
    (datetime(2026, 12, 12, 16, 0, tzinfo=timezone.utc), 0),  # Saturday
])
def test_us_prices_are_fetched_only_while_the_us_market_is_open(tmp_path, world, now, fetches):
    calls = []
    service = _live_app_services(tmp_path / "live", now, calls, fetch_when_closed=False)
    write_deltalake(str(tmp_path / "live" / "US" / "prices"), pa.table({
        "ticker": ["^GSPC", "^GSPC"], "date": ["2026-12-07", "2026-12-08"], "close": [1.0, 2.0],
        "_ingested_at": ["2026-12-09T00:00:00+00:00"] * 2}), partition_by=["ticker"])
    world.app.state.us_intraday_live = service
    r = world.client("writer").get("/api/stocks/AAPL/intraday?market=us")
    assert r.status_code == 200 and calls == ["AAPL"] * fetches
    assert r.json()["market"] == ("open" if fetches else "closed")


def test_the_app_shares_one_yahoo_budget_and_never_fetches_a_closed_us_market(world, tmp_path):
    app = create_app(dataclasses.replace(world.settings, state_dir=tmp_path / "s3"), queue=object(), scheduler=object(),
                     sql_engine=object(), warehouse=Warehouse(world.root), config_store_path=world.config,
                     start_background=False)
    india, us = app.state.intraday_live, app.state.us_intraday_live
    assert india.budget is us.budget and us.market == US and india.market == IN
    assert (india.fetch_when_closed, us.fetch_when_closed) == (True, False)
    assert app.state.us_warehouse.root == app.state.warehouse.root and app.state.us_warehouse.market == US


def test_two_services_together_stay_within_one_budget(tmp_path):
    calls, budget = [], YahooBudget(3)
    monday = datetime(2026, 12, 7, 15, 0, tzinfo=timezone.utc)
    us = _live_app_services(tmp_path, monday, calls, budget)
    india = _live_app_services(tmp_path, datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc), calls, budget, IN)
    for ticker in ("A", "B"):
        us.get(ticker)
    assert india.get("C.NS").status != "delayed"
    assert india.get("D.NS").status == "delayed" and us.get("E").status == "delayed"
    assert calls == ["A", "B", "C.NS"]


def test_both_live_services_start_and_stop_with_the_app(world, tmp_path, fake_queue, fake_scheduler):
    log = []

    def spy(name):
        return SimpleNamespace(start=lambda: log.append(f"start {name}"), shutdown=lambda: log.append(f"stop {name}"),
                               budget=None)

    class Quiet:
        async def start(self):
            pass

        async def stop(self):
            pass

    app = create_app(dataclasses.replace(world.settings, state_dir=tmp_path / "s4"),
                     queue=Quiet(), scheduler=fake_scheduler, sql_engine=Quiet(), warehouse=Warehouse(world.root),
                     config_store_path=world.config, intraday_live=spy("IN"), us_intraday_live=spy("US"))
    with TestClient(app):
        assert log == ["start IN", "start US"]
    assert log[2:] == ["stop IN", "stop US"]


# ------------------------------------------------------------------ speed
def test_closes_read_the_quick_way_are_the_same_closes():
    """500 stocks share their dates, so those are parsed once; order, gaps and doubles must come out as before."""
    frame = pd.DataFrame({"date": ["2026-12-08", "2026-12-04", "2026-12-07", "2026-12-04"],
                          "close": [4.0, 1.0, None, 2.0]})
    calendar = pd.Index([date(2026, 12, d) for d in (3, 4, 7, 8)], dtype=object)
    old = dated(frame, "close")
    old = old[~old.index.duplicated(keep="last")].reindex(calendar)
    pd.testing.assert_series_equal(stock_rows.on_calendar(frame, "close", calendar), old)
    assert window_return_pct(old, days=1) == 100.0 and window_return_pct(old, days=5) is None


# ------------------------------------------------------------------ memory
def test_us_tables_stay_closed_until_a_us_request(world, monkeypatch):
    opened = []
    real = Warehouse._entry
    monkeypatch.setattr(Warehouse, "_entry", lambda self, key: opened.append(self.market.id) or real(self, key))
    c = world.client("writer")
    for path in ("/api/stocks", "/api/market/overview", "/api/news", "/api/search?q=re", "/api/predictions/board"):
        assert c.get(path).status_code == 200
    assert set(opened) == {"IN"}


@pytest.mark.parametrize("market", ["in", "us"])
def test_an_old_snapshot_is_freed_after_a_refresh(world, market):
    wh = world.app.state.warehouse if market == "in" else world.app.state.us_warehouse
    wh.recheck_s = 0
    symbol = "RELIANCE" if market == "in" else "AAPL"
    c = world.client("writer")

    def ask():
        for path in ("/api/market/overview", "/api/stocks", f"/api/stocks/{symbol}", f"/api/search?q={symbol}"):
            assert c.get(f"{path}{'&' if '?' in path else '?'}market={market}").status_code == 200

    ask()
    old = [weakref.ref(stock_rows.load_snapshot(wh)), weakref.ref(load_prediction_snapshot(wh))]
    assert stock_rows.load_snapshot(wh) is old[0]()
    path = str(wh.root / (wh.market.db_prefix + TABLES["gold_stock_features"]))
    table = DeltaTable(path)
    write_deltalake(path, table.to_pyarrow_table(), mode="overwrite", partition_by=table.metadata().partition_columns)
    if market == "us":
        guesses = str(wh.root / "us_gold/prediction_guesses")
        write_deltalake(guesses, DeltaTable(guesses).to_pyarrow_table(), mode="overwrite")
    else:
        old.pop()
    # Only the list is asked again: the memos of the other pages must not keep the old snapshot alive.
    assert c.get(f"/api/stocks/{symbol}?market={market}").status_code == 200
    gc.collect()
    assert [ref() for ref in old] == [None] * len(old)
