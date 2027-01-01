"""Country-specific config, defaults and state."""

import hashlib
import json
from decimal import Decimal

import pytest

from config import settings, store
from config.markets import IN, US
from etl import run_state
from scripts import build_us_universe
from scripts import run_state as state_cli


@pytest.mark.parametrize("market", [IN, US])
def test_stock_limit(market):
    stocks = [{"ticker": f"T{i}", "name": "x" * 80, "enabled": True} for i in range(1000)]
    data = {"schema_version": 1, "stocks": stocks}
    text = json.dumps(data, indent=2)
    store.save_text("universe", text, if_match="", who="test", market=market)
    assert len(store.load("universe", market=market).stocks) == 1000
    stocks.append({"ticker": "EXTRA"})
    with pytest.raises(store.ConfigError, match="1000"):
        store.validate_text("universe", json.dumps(data), market=market)


def test_indian_logo_budget():
    logo = "https://example.org/".ljust(200, "x")
    stocks = [{"ticker": f"T{i}.NS", "enabled": True, "name": "x" * 80, "logo_url": logo}
              for i in range(1000)]
    text = json.dumps({"schema_version": 1, "stocks": stocks}, indent=2)
    store.save_text("universe", text, if_match="", who="test")
    assert store.read_text("universe")[0] == text


def test_existing_india_and_us_history():
    folder = store.root()
    folder.mkdir(parents=True, exist_ok=True)
    original = {}
    for name in store.CONFIG_NAMES:
        path = folder / f"{name}.json"
        data = b"\xef\xbb\xbf" + (store.DEFAULTS_DIR / path.name).read_bytes() + b"  "
        path.write_bytes(data)
        original[path] = data, path.stat().st_mtime_ns
        store.load(name)
        assert store.read_text(name)[1] == hashlib.sha256(data).hexdigest()
    assert not (folder / "us").exists()
    store.ensure_seeded(market=US)
    text, tag = store.read_text("universe", market=US)
    store.save_text("universe", '{"schema_version":1}', if_match=tag, who="test", market=US)
    version = store.list_history("universe", market=US)[0].version
    assert store.restore("universe", version, who="test", market=US) == tag
    assert store.read_text("universe", market=US)[0] == text
    assert not (folder / ".history").exists()
    assert {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in original} == original


def test_us_seed_ignores_indian_env(monkeypatch, caplog):
    monkeypatch.setenv("TRACKED_TICKERS", "TCS.NS")
    monkeypatch.setenv("TRACKED_MF_SCHEMES", "123456")
    monkeypatch.setenv("GOOGLE_NEWS_RSS_ENABLED", "false")
    monkeypatch.setattr(settings, "MARKET_PROFILE", US)
    u = store.load("universe")
    assert store.root() == store.root(IN) / "us"
    assert set(store.root(IN).iterdir()) == {store.root()}
    assert isinstance(u, store.USUniverse)
    assert len(u.stocks) == 503 and all(s.cik and s.name and s.enabled for s in u.stocks)
    tickers = store.tracked_tickers()
    assert tickers[:-1] == sorted(set(tickers[:-1]))
    assert {"BRK-B", "BF-B"} <= set(tickers)
    assert [(i.ticker, i.name) for i in u.indices] == [("^GSPC", "S&P 500")]
    assert store.tracked_schemes() == []
    assert store.load("ingestion").sources.news.google_news_rss
    assert "set but ignored" not in caplog.text


def test_us_ingestion_and_scoring():
    store.ensure_seeded(env={})
    sources = store.load("ingestion", market=US).sources.model_dump()
    assert set(sources) == {"prices", "intraday", "news", "fundamentals", "sec_filings", "logos"}
    for key, value in sources.items():
        if key != "sec_filings":
            assert value == store.load("ingestion").sources.model_dump()[key]
    profile = store.load("scoring", market=US).profiles["default"]
    weights = store.load("scoring").profiles["default"].weights
    weights.pop("delivery_spike")
    assert "delivery" not in profile.description.lower()
    assert profile.weights == pytest.approx({k: v / .85 for k, v in weights.items()}, abs=.0001)
    assert sum(Decimal(str(v)) for v in profile.weights.values()) == 1


@pytest.mark.parametrize("source", ["bhavcopy", "mutual_funds", "nse_filings"])
def test_no_indian_sources(source):
    with pytest.raises(store.ConfigError, match="us/ingestion.json"):
        store.validate_text("ingestion", json.dumps({"schema_version": 1, "sources": {source: {}}}), market=US)


@pytest.mark.parametrize("stock", [{"ticker": t} for t in ("BRK.B", "TCS.NS", "TCS.BO")] +
                         [{"ticker": "A", "cik": c} for c in ("", "12a", "12345678901", 123)])
def test_us_stock_validation(stock):
    with pytest.raises(store.ConfigError, match="cik" if "cik" in stock else "BRK-B"):
        store.validate_text("universe", json.dumps({"schema_version": 1, "stocks": [stock]}), market=US)


def test_explicit_root_still_validates_market(tmp_path):
    with pytest.raises(store.ConfigError, match="us/universe.json.*mutual_funds"):
        store.save_text("universe", '{"schema_version":1,"mutual_funds":[]}', market=US,
                        root_path=tmp_path, who="test", if_match="")
    store.save_text("universe", '{"schema_version":1}', market=US, root_path=tmp_path, who="test", if_match="")
    assert (tmp_path / "universe.json").is_file()
    assert not (tmp_path / "us").exists()


def test_sources_and_state(monkeypatch):
    assert store.state_sources(IN)[9:11] == ("logos", "fx_rates")
    store.save_state("prices", store.SourceState(source="prices"))
    monkeypatch.setattr(settings, "MARKET_PROFILE", US)
    assert store.state_sources() == ("prices", "intraday", "news", "fundamentals", "sec_filings",
                                     "instruments", "stocks", "logos", "fx_rates", "annual_statements",
                                     "transform_silver", "transform_gold", "stock_scores", "train", "qa")
    assert store.windowed_sources() == ("prices", "intraday")
    assert not store.has_state("prices")
    store.save_state("prices", store.SourceState(source="prices", schema_version=1))
    (store.root() / "state/prices.json").write_text("{")
    with pytest.raises(store.ConfigError, match="us/state/prices.json"):
        store.load_state("prices")
    assert store.load_state("prices", market=IN).source == "prices"
    assert store.has_state("prices", market=IN)
    with pytest.raises(ValueError):
        store.load_state("mutual_funds")
    assert tuple(run_state.bootstrap_tables()) == store.windowed_sources()
    with pytest.raises(KeyError):
        run_state.bootstrap("bhavcopy")
    with pytest.raises(SystemExit):
        state_cli.main(["rebuild", "--source", "mutual_funds"])


def test_builder_preserves_cik_and_sorts(tmp_path):
    html = tmp_path / "sample.html"
    html.write_text("""<table id="constituents"><tr><th>Symbol</th><th>Security</th><th>CIK</th></tr>
        <tr><td><a>MMM</a></td><td>3M</td><td>0000066740</td></tr>
        <tr><td>BRK.B</td><td>Berkshire Hathaway</td><td>0001067983</td></tr></table>""")
    output = tmp_path / "result.json"
    args = ["--html", str(html), "--out", str(output)]
    build_us_universe.main(args)
    data = output.read_bytes()
    build_us_universe.main(args)
    assert output.read_bytes() == data
    assert [(s["ticker"], s["cik"]) for s in json.loads(data)["stocks"]] == [
        ("BRK-B", "0001067983"), ("MMM", "0000066740")]
