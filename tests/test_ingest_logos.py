"""Company logos: only confirmed companies, only logo files, and stored links survive an outage."""

import json

import pandas as pd
import pytest
import requests

from config import spark_config, store
from config.spark_config import read_delta_table, write_delta_table
from etl import ingest_logos as il

COMMONS = "https://thumb.wikimedia.org/wikipedia/commons/thumb/a/ab/%s/250px-%s.png"
THUMB = "https://upload.wikimedia.org/wikipedia/en/thumb/0/0e/%s/250px-%s.png"


def _binding(kind, key, item, logo=None, page=None):
    row = {"kind": kind, "key": key, "item": f"http://www.wikidata.org/entity/{item}"}
    if logo:
        row["logo"] = f"http://commons.wikimedia.org/wiki/Special:FilePath/{logo}"
    if page:
        row["page"] = f"https://en.wikipedia.org/wiki/{page}"
    return {name: {"value": value} for name, value in row.items()}


class FakeWikimedia:
    """Answers the three services from plain dicts, and records what was asked."""

    def __init__(self):
        self.bindings, self.pages, self.sites, self.redirects, self.deleted, self.calls = [], {}, {}, {}, set(), []

    def __call__(self, url, params):
        self.calls.append(url)
        if url == il.SPARQL_URL:
            return {"results": {"bindings": self.bindings}}
        if url == il.WIKIDATA_API:
            return {"entities": {i: {"claims": {"P856": [{"mainsnak": {"datavalue": {"value": s}}}
                                                         for s in self.sites.get(i, [])]}}
                                 for i in params["ids"].split("|")}}
        pages, asked = {}, params["titles"].split("|")
        if url == il.COMMONS_API:  # a name with an underscore comes back with a space, a deleted file without a picture
            titles = {t: t.replace("_", " ") for t in asked}
            names = {t: t.removeprefix("File:").replace(" ", "_") for t in titles.values()}
            return {"query": {"normalized": [{"from": a, "to": b} for a, b in titles.items() if a != b], "pages": {
                str(n): {"title": t, "missing": ""} if name in self.deleted else
                {"title": t, "imageinfo": [{"thumburl": (COMMONS % (name, name)) + "?utm_source=x"}]}
                for n, (t, name) in enumerate(names.items())}}}
        for n, title in enumerate(self.redirects.get(t, t) for t in asked):
            page = self.pages.get(title)
            pages[str(n)] = {"title": title, "missing": ""} if page is None else {
                "title": title, "pageprops": {"wikibase_item": page[0]}, "pageimage": page[1],
                "thumbnail": {"source": (THUMB % (page[1], page[1])) + "?utm_source=x"}}
        return {"query": {"redirects": [{"from": a, "to": b} for a, b in self.redirects.items() if a in asked],
                          "pages": pages}}


@pytest.fixture
def wiki(monkeypatch):
    fake = FakeWikimedia()
    monkeypatch.setattr(il, "_get_json", fake)
    monkeypatch.setattr(il, "yahoo_website", lambda ticker: "https://www.example.com/in")
    return fake


def _stock(isin=None, symbol=None, name=""):
    return {"isin": isin, "symbol": symbol, "name": name}


def test_an_isin_match_uses_the_logo_image_and_beats_the_symbol(wiki):
    wiki.bindings = [_binding("isin", "INE002A01018", "Q1", logo="Right%20logo.svg"),
                     _binding("symbol", "RELIANCE", "Q2", logo="Wrong.svg")]
    row = il.find_logos({"RELIANCE.NS": _stock("INE002A01018", "RELIANCE")})["RELIANCE.NS"]
    assert row == {"logo_url": COMMONS % ("Right_logo.svg", "Right_logo.svg"),
                   "logo_source": "wikidata", "source_page": "https://www.wikidata.org/wiki/Q1", "item_id": "Q1"}


def test_a_logo_whose_file_is_gone_is_left_out(wiki):
    wiki.bindings = [_binding("isin", "INE002A01018", "Q1", logo="Gone_logo.svg")]
    wiki.deleted = {"Gone_logo.svg"}
    row = il.find_logos({"A.NS": _stock("INE002A01018", "A")})["A.NS"]
    assert row["logo_url"] is None and row["logo_source"] is None and row["item_id"] == "Q1"


def test_a_symbol_on_two_companies_counts_for_neither(wiki):
    wiki.bindings = [_binding("symbol", "TATA", "Q1", logo="A.svg"), _binding("symbol", "TATA", "Q2", logo="B.svg")]
    assert il.find_logos({"TATA.NS": _stock(None, "TATA")})["TATA.NS"]["logo_url"] is None


def test_the_article_image_counts_only_when_its_file_is_a_logo(wiki):
    wiki.bindings = [_binding("symbol", "A", "Q1", page="Alpha_Company"), _binding("symbol", "B", "Q2", page="Beta")]
    wiki.pages = {"Alpha Company": ("Q1", "Alpha_Logo.svg"), "Beta": ("Q2", "Beta_Head_Office,_Pune.jpg")}
    rows = il.find_logos({"A.NS": _stock(None, "A"), "B.NS": _stock(None, "B")})
    assert rows["A.NS"]["logo_url"] == THUMB % ("Alpha_Logo.svg", "Alpha_Logo.svg")  # no utm_ query
    assert rows["A.NS"]["source_page"] == "https://en.wikipedia.org/wiki/Alpha_Company"
    assert rows["B.NS"]["logo_url"] is None and rows["B.NS"]["item_id"] == "Q2"


def test_a_name_match_needs_the_same_official_website(wiki):
    wiki.pages = {"Gamma": ("Q3", "Gamma_logo.png"), "Delta": ("Q4", "Delta_logo.png")}
    wiki.redirects = {"Gamma Limited": "Gamma", "Delta Ltd": "Delta"}
    wiki.sites = {"Q3": ["http://example.com/"], "Q4": ["https://delta-airlines.test/"]}
    rows = il.find_logos({"G.NS": _stock(None, "G", "Gamma Limited"), "D.NS": _stock(None, "D", "Delta Ltd")})
    assert rows["G.NS"]["logo_source"] == "wikipedia" and rows["D.NS"]["logo_url"] is None


@pytest.mark.parametrize("name,ok", [("Reliance_Industries.svg", True), ("X_logo_2020.png", True), ("Logo.jpg", True),
                                     ("JSW_Works.png", False), ("India_map.svg", False), (None, False)])
def test_logo_file_names(name, ok):
    assert il.is_logo_file(name) is ok


def test_only_wikimedia_image_links_are_kept():
    assert il.image_link("https://thumb.wikimedia.org/a/b.png?utm_source=x") == "https://thumb.wikimedia.org/a/b.png"
    for bad in ("http://upload.wikimedia.org/a.png", "https://evil.test/a.png",
                "https://upload.wikimedia.org@evil.test/a.png", "https://upload.wikimedia.org:444/a.png", None):
        assert il.image_link(bad) is None


@pytest.fixture
def job(load_settings, tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    for key in ("bronze_instruments", "silver_company_logos"):
        monkeypatch.setitem(il.TABLE_PATHS, key, str(tmp_path / key))
    store.ensure_seeded(env={})
    text, tag = store.read_text("universe")
    data = {"schema_version": 1, "stocks": [{"ticker": "A.NS"}, {"ticker": "B.NS"},
                                            {"ticker": "C.NS", "logo_url": "https://example.com/c.png"},
                                            {"ticker": "OFF.NS", "enabled": False}]}
    store.save_text("universe", json.dumps(data), if_match=tag, who="test")
    write_delta_table(pd.DataFrame([{"source": "nse_equity", "symbol": s, "name": f"{s} Limited", "isin": i}
                                    for s, i in (("A", "INE002A01018"), ("B", "INE101A01026"))]),
                      str(tmp_path / "bronze_instruments"))
    return lambda: read_delta_table(str(tmp_path / "silver_company_logos")).set_index("ticker")


def test_the_job_stores_links_skips_fresh_ones_and_keeps_them_through_an_outage(job, wiki, monkeypatch):
    monkeypatch.setattr(il, "website_icon", lambda url: None)
    wiki.bindings = [_binding("isin", "INE002A01018", "Q1", logo="A.svg")]
    il.run_ingest_logos("r1")
    table = job()
    assert sorted(table.index) == ["A.NS", "B.NS", "C.NS"]
    assert table.loc["A.NS", "logo_source"] == "wikidata" and pd.isna(table.loc["B.NS", "logo_url"])
    assert table.loc["C.NS", "logo_url"] == "https://example.com/c.png"
    asked = len(wiki.calls)
    il.run_ingest_logos("r2")
    assert len(wiki.calls) > asked  # B.NS has no logo yet, so it is checked again on every run
    assert job().loc["A.NS", "_run_id"] == "r1"  # A.NS already has a logo and stays fresh for 30 days

    monkeypatch.setattr(il, "RECHECK_FOUND_DAYS", -1)

    def down(url, params):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(il, "_get_json", down)
    il.run_ingest_logos("r3")
    assert job().loc["A.NS", "logo_url"] == COMMONS % ("A.svg", "A.svg") and job().loc["A.NS", "_run_id"] == "r1"
    assert store.load_state("logos").last_attempt.no_data == ["A.NS", "B.NS"]


def test_missing_logo_is_rechecked_on_every_run_while_found_waits_30_days(job, wiki, monkeypatch):
    wiki.bindings = [_binding("isin", "INE002A01018", "Q1", logo="A.svg")]
    monkeypatch.setattr(il, "website_icon", lambda url: None)
    il.run_ingest_logos("r1")
    # Run again immediately: A.NS already has a logo so it is skipped, B.NS has none so it is retried.
    asked = []

    def track(url, params):
        asked.append((url, params))
        return wiki(url, params)

    monkeypatch.setattr(il, "_get_json", track)
    wiki.bindings = [_binding("isin", "INE101A01026", "Q2", logo="B.svg")]
    il.run_ingest_logos("r2")
    table = job()
    assert table.loc["A.NS", "_run_id"] == "r1"
    assert table.loc["B.NS", "logo_url"] == COMMONS % ("B.svg", "B.svg")
    assert table.loc["B.NS", "_run_id"] == "r2"
    assert any("INE101A01026" in str(p) for _, p in asked)
    assert not any("INE002A01018" in str(p) for _, p in asked)


def test_companies_by_name_strips_leading_the(wiki):
    wiki.pages = {"Federal Bank": ("Q2044983", "Federal_bank_head_office_aluva.JPG")}
    wiki.sites = {"Q2044983": ["https://www.federal.bank.in/"]}
    got = il.companies_by_name(
        {"FEDERALBNK.NS": "The Federal Bank Limited"},
        website_for=lambda t: "https://www.federal.bank.in",
    )
    assert got == {"FEDERALBNK.NS": {"item": "Q2044983", "logo": None, "title": "Federal Bank"}}


def test_article_image_fallback_picks_logo_with_distinctive_word(wiki, monkeypatch):
    wiki.bindings = [_binding("isin", "INE171A01029", "Q2044983", page="Federal_Bank")]
    wiki.pages = {"Federal Bank": ("Q2044983", "Federal_bank_head_office_aluva.JPG")}
    monkeypatch.setattr(il, "wikipedia_article_images", lambda titles: {
        "Federal Bank": [
            "File:Commons-logo.svg",
            "File:Edit-icon-logo.svg",
            "File:Bank_logo_generic.svg",
            "File:Federal bank.logo.svg",
            "File:Federal_bank_office.jpg",
        ]
    })
    monkeypatch.setattr(il, "wikipedia_images", lambda files: {
        "Federal bank.logo.svg": "https://upload.wikimedia.org/wikipedia/en/thumb/a/ab/Federal_bank.logo.svg/250px-Federal_bank.logo.svg.png"
    })
    monkeypatch.setattr(il, "website_icon", lambda url: pytest.fail("should not fall back to website"))
    row = il.find_logos({"FEDERALBNK.NS": _stock("INE171A01029", "FEDERALBNK", "The Federal Bank Limited")})["FEDERALBNK.NS"]
    assert row["logo_source"] == "wikipedia"
    assert row["logo_url"].endswith("Federal_bank.logo.svg.png")
    assert row["source_page"] == "https://en.wikipedia.org/wiki/Federal_Bank"


def test_pick_article_logo_ignores_icons_and_other_companies():
    assert il.pick_article_logo(
        ["File:Commons-logo.svg", "File:Zomato_logo.svg", "File:Eternal_headquarters.jpg"],
        "ETERNAL LIMITED", "Eternal Limited",
    ) is None
    assert il.pick_article_logo(
        ["File:Executive_logo.svg", "File:Solution_logo.png"],
        "UTI Asset Management Company Limited", "UTI Asset Management",
    ) is None
    assert il.pick_article_logo(
        ["File:Eternal_old_logo.png", "File:Eternal logo.png"],
        "ETERNAL LIMITED", "Eternal Limited",
    ) == "Eternal logo.png"
    assert il.pick_article_logo(
        ["File:Federal_bank_logo.png", "File:Federal bank.logo.svg"],
        "The Federal Bank Limited", "Federal Bank",
    ) == "Federal bank.logo.svg"


def test_choose_icon_candidates_priority_and_small_fallback():
    html = """
    <html><head>
      <link rel="icon" sizes="16x16" href="/tiny.png">
      <link rel="icon" sizes="32x32" href="/small.png">
      <link rel="icon" type="image/svg+xml" href="/mark.svg">
      <link rel="icon" sizes="192x192" href="/big.png">
      <link rel="apple-touch-icon" sizes="180x180" href="/apple.png">
      <link rel="icon" href="data:image/png;base64,AAAA">
      <link rel="icon" href="http://insecure.example.com/bad.png">
    </head></html>
    """
    cands = il.choose_icon_candidates(html, "https://example.com/")
    assert cands == [
        "https://example.com/apple.png",
        "https://example.com/mark.svg",
        "https://example.com/big.png",
        "https://example.com/small.png",
        "https://example.com/tiny.png",
    ]
    # Only small icons declared -> tries /apple-touch-icon.png before the small ones.
    small_html = '<link rel="icon" sizes="32x32" href="/small.png"><link rel="icon" sizes="16x16" href="/tiny.png">'
    assert il.choose_icon_candidates(small_html, "https://example.com/home") == [
        "https://example.com/apple-touch-icon.png",
        "https://example.com/small.png",
        "https://example.com/tiny.png",
    ]
    # None declared -> tries /apple-touch-icon.png.
    assert il.choose_icon_candidates("<html></html>", "https://example.com/") == [
        "https://example.com/apple-touch-icon.png",
    ]


@pytest.mark.parametrize("url,ip,expected", [
    ("https://example.com/", "93.184.216.34", True),
    ("http://example.com/", "93.184.216.34", False),
    ("https://127.0.0.1/", "127.0.0.1", False),
    ("https://[::1]/", "::1", False),
    ("https://localhost/", "127.0.0.1", False),
    ("https://router.local/", "192.168.1.1", False),
    ("https://secret.internal/", "93.184.216.34", False),
    ("https://evil.example/", "10.0.0.5", False),
    ("https://evil.example/", "169.254.169.254", False),
    ("https://evil.example/", "192.168.1.10", False),
    ("https://evil.example/", "100.64.0.1", False),
    ("https://user:pass@example.com/", "93.184.216.34", False),
    ("https://example.com:8443/", "93.184.216.34", False),
])
def test_is_safe_public_https(monkeypatch, url, ip, expected):
    monkeypatch.setattr(il.socket, "getaddrinfo", lambda host, port, type=0: [(2, 1, 6, "", (ip, 443))])
    assert il.is_safe_public_https(url) is expected


class _FakeResp:
    def __init__(self, status, headers=None, body=b""):
        self.status_code = status
        self.headers = headers or {}
        self._body = body
        self.closed = False

    def iter_content(self, chunk_size=4096):
        for i in range(0, len(self._body), chunk_size):
            yield self._body[i:i + chunk_size]

    def close(self):
        self.closed = True


def test_website_icon_checks_status_type_body_and_blocks_bad_redirects(monkeypatch):
    monkeypatch.setattr(il, "is_safe_public_https", lambda u: u.startswith("https://good.example/"))

    # Happy path with page size cap and image check.
    def fake_get(url, headers=None, timeout=None, allow_redirects=False, stream=False):
        assert allow_redirects is False and stream is True
        if url == "https://good.example/":
            html = b'<link rel="apple-touch-icon" href="/icon.png">'
            return _FakeResp(200, {"Content-Type": "text/html"}, html)
        if url == "https://good.example/icon.png":
            return _FakeResp(200, {"Content-Type": "image/png; charset=binary"}, b"\x89PNG")
        return _FakeResp(404, {"Content-Type": "text/html"}, b"nope")

    monkeypatch.setattr(il.requests, "get", fake_get)
    assert il.website_icon("https://good.example/") == ("https://good.example/icon.png", "https://good.example/")

    # Rejects redirect to private host / http.
    def bad_redirect(url, **kw):
        return _FakeResp(302, {"Location": "http://127.0.0.1/secret"})

    monkeypatch.setattr(il.requests, "get", bad_redirect)
    assert il.website_icon("https://good.example/") is None

    # Rejects text/html or empty body on icon URL.
    for hdrs, body in (({"Content-Type": "text/html"}, b"<html>"), ({"Content-Type": "image/png"}, b"")):
        def bad_icon(url, _hdrs=hdrs, _body=body, **kw):
            if url == "https://good.example/":
                return _FakeResp(200, {"Content-Type": "text/html"}, b'<link rel="icon" href="/icon.png">')
            return _FakeResp(200, _hdrs, _body)

        monkeypatch.setattr(il.requests, "get", bad_icon)
        assert il.website_icon("https://good.example/") is None


def test_etf_fund_house_mapping_and_per_run_caching(wiki, monkeypatch):
    assert il.fund_house_site("NIPINDETFGOLDBEES") == "https://mf.nipponindiaim.com/"
    assert il.fund_house_site("NIPPONAMC-SILVERBEES") == "https://mf.nipponindiaim.com/"
    assert il.fund_house_site("GROWWAMC - GROWWGOLD") == "https://growwmf.in/"
    assert il.fund_house_site("KOTAKMAMC-KOTAKSILVE") == "https://www.kotakmf.com/"
    assert il.fund_house_site("UTI Asset Management Company Limited") is None

    calls = []

    def fake_site(url):
        calls.append(url)
        return (url + "favicon.ico", url)

    monkeypatch.setattr(il, "website_icon", fake_site)
    rows = il.find_logos({
        "GOLDBEES.NS": _stock(None, "GOLDBEES", "NIPINDETFGOLDBEES"),
        "SILVERBEES.NS": _stock(None, "SILVERBEES", "NIPPONAMC-SILVERBEES"),
        "GROWWGOLD.NS": _stock(None, "GROWWGOLD", "GROWWAMC - GROWWGOLD"),
    })
    assert calls == ["https://mf.nipponindiaim.com/", "https://growwmf.in/"]
    assert rows["GOLDBEES.NS"]["logo_source"] == "website"
    assert rows["SILVERBEES.NS"]["logo_url"] == "https://mf.nipponindiaim.com/favicon.ico"
    assert rows["GROWWGOLD.NS"]["logo_url"] == "https://growwmf.in/favicon.ico"


def test_the_switch_in_ingestion_json_turns_logos_off(job, wiki):
    text, tag = store.read_text("ingestion")
    data = json.loads(text)
    data["sources"]["logos"]["enabled"] = False
    store.save_text("ingestion", json.dumps(data), if_match=tag, who="test")
    assert il.run_ingest_logos("r1").empty and wiki.calls == []


def test_a_429_waits_once_as_long_as_asked_then_gives_up(monkeypatch):
    waits, answers = [], [429, 200]

    class Answer:
        headers = {"Retry-After": "7"}

        def __init__(self, code):
            self.status_code = code

        def raise_for_status(self):
            pass

        def json(self):
            return {"ok": True}

    monkeypatch.setattr(il.time, "sleep", waits.append)
    monkeypatch.setattr(il.requests, "get", lambda *a, **k: Answer(answers.pop(0)))
    assert il._get_json(il.WIKIDATA_API, {}) == {"ok": True} and 7 in waits
    answers[:] = [429, 429]
    with pytest.raises(il.Throttled):
        il._get_json(il.WIKIDATA_API, {})


@pytest.mark.parametrize("url", ["http://example.com/a.png", "javascript:alert(1)", "https://example.com/a b.png",
                                 "https://user@example.com/a.png"])
def test_a_logo_link_in_the_universe_must_be_plain_https(url):
    with pytest.raises(ValueError):
        store.Stock(ticker="A.NS", logo_url=url)
