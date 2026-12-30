"""Tests for US Task 6a: profiles, ownership, fundamentals, news, instruments, and logos.

No network calls: every external response is recorded/mocked.
India's paths are also verified to stay unchanged.
"""

import datetime
import io
import json
import logging
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import numpy as np
import pandas as pd
import pytest
import yfinance as yf

from config import settings, spark_config, store
from config.markets import IN, US
from config.spark_config import read_delta_table, write_delta_table
from etl import (
    ingest_fundamentals as ifund,
    ingest_instruments as ii,
    ingest_logos as il,
    ingest_news as inews,
    us_profile as up,
)


@pytest.fixture
def us_env(tmp_path, monkeypatch):
    """Switch settings to US with a clean temp warehouse and deltalake engine."""
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    monkeypatch.setattr(settings, "MARKET", "US")
    monkeypatch.setattr(settings, "MARKET_PROFILE", US)
    monkeypatch.setattr(settings, "CURRENCY", "USD")
    monkeypatch.setattr(ifund, "TARGET_CURRENCY", "USD")
    monkeypatch.setattr(ifund, "FMP_KEY", "fake-fmp-key-should-not-be-used")
    monkeypatch.setattr(inews, "NEWSAPI_KEY", "fake-newsapi-key-should-not-be-used")

    paths = {}
    for key in (
        "bronze_fundamentals",
        "bronze_company_profile",
        "silver_company_profile",
        "bronze_shareholding",
        "silver_shareholding",
        "bronze_news",
        "bronze_instruments",
        "silver_company_logos",
    ):
        paths[key] = str(tmp_path / f"us_{key}")

    for mod in (ifund, inews, ii, il):
        for k, v in paths.items():
            monkeypatch.setitem(mod.TABLE_PATHS, k, v)
    return paths


@pytest.fixture
def in_env(tmp_path, monkeypatch):
    """Explicit India mode with a clean temp warehouse."""
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    monkeypatch.setattr(settings, "MARKET", "IN")
    monkeypatch.setattr(settings, "MARKET_PROFILE", IN)
    monkeypatch.setattr(settings, "CURRENCY", "INR")
    monkeypatch.setattr(ifund, "TARGET_CURRENCY", "INR")
    monkeypatch.setattr(ifund, "FMP_KEY", "")
    monkeypatch.setattr(inews, "NEWSAPI_KEY", "")
    paths = {}
    for key in (
        "bronze_fundamentals",
        "bronze_company_profile",
        "silver_company_profile",
        "bronze_shareholding",
        "silver_shareholding",
        "bronze_news",
        "bronze_instruments",
        "silver_company_logos",
    ):
        paths[key] = str(tmp_path / f"in_{key}")
    for mod in (ifund, inews, ii, il):
        for k, v in paths.items():
            monkeypatch.setitem(mod.TABLE_PATHS, k, v)
    return paths


class _FakeYFTicker:
    def __init__(self, symbol, infos=None, fx_frames=None, news_map=None, info_calls=None, fx_calls=None):
        self.symbol = symbol
        self._infos = infos or {}
        self._fx_frames = fx_frames or {}
        self._news_map = news_map or {}
        self._info_calls = info_calls
        self._fx_calls = fx_calls

    @property
    def info(self):
        if self._info_calls is not None:
            self._info_calls.append(self.symbol)
        val = self._infos.get(self.symbol, {})
        if isinstance(val, Exception):
            raise val
        if callable(val):
            return val()
        return val

    @property
    def news(self):
        val = self._news_map.get(self.symbol, [])
        if isinstance(val, Exception):
            raise val
        if callable(val):
            return val()
        return val

    def history(self, start=None, end=None):
        if self._fx_calls is not None:
            self._fx_calls.append((self.symbol, start, end))
        return self._fx_frames.get(self.symbol, pd.DataFrame())


def _fx_df(rate, days=250):
    return pd.DataFrame({"Close": [rate] * days})


def _recorded_us_infos():
    return {
        "AAPL": {
            "quoteType": "EQUITY",
            "currency": "USD",
            "financialCurrency": "USD",
            "sector": "Technology",
            "industry": "Consumer Electronics",
            "totalRevenue": 416_000_000_000.0,
            "netIncomeToCommon": 112_000_000_000.0,
            "trailingEps": 7.45,
            "trailingPE": 33.5,
            "marketCap": 3_750_000_000_000.0,
            "debtToEquity": 152.0,
            "priceToBook": 58.0,
            "dividendYield": 0.42,
            "impliedSharesOutstanding": 14_950_000_000.0,
            "sharesOutstanding": 14_900_000_000.0,
            "heldPercentInsiders": 0.017,
            "heldPercentInstitutions": 0.66534,
        },
        "BRK-B": {
            "quoteType": "EQUITY",
            "currency": "USD",
            "financialCurrency": "USD",
            "sector": "Financial Services",
            "industry": "Insurance - Diversified",
            "totalRevenue": 371_000_000_000.0,
            "netIncomeToCommon": 89_000_000_000.0,
            "trailingEps": 41.2,
            "trailingPE": 11.4,
            "marketCap": 1_010_000_000_000.0,
            "debtToEquity": 19.5,
            "bookValue": 536413.0,
            "priceToBook": 0.0011,
            "impliedSharesOutstanding": 2_150_000_000.0,
            "heldPercentInsiders": 0.0005,
            "heldPercentInstitutions": 0.654,
        },
        "GOOG": {
            "quoteType": "EQUITY",
            "currency": "USD",
            "financialCurrency": "USD",
            "sector": "Communication Services",
            "industry": "Internet Content & Information",
            "totalRevenue": 350_000_000_000.0,
            "netIncomeToCommon": 100_000_000_000.0,
            "impliedSharesOutstanding": 12_294_000_000.0,
            "sharesOutstanding": 5_579_000_000.0,
            "marketCap": 2_300_000_000_000.0,
            "heldPercentInsiders": 0.06,
            "heldPercentInstitutions": 0.61,
        },
        "CCEP": {
            "quoteType": "EQUITY",
            "currency": "USD",
            "financialCurrency": "EUR",
            "sector": "Consumer Defensive",
            "industry": "Beverages - Non-Alcoholic",
            "totalRevenue": 20_000_000_000.0,
            "netIncomeToCommon": 1_500_000_000.0,
            "trailingEps": 3.8,
            "trailingPE": 21.0,
            "marketCap": 36_000_000_000.0,
            "priceToBook": 4.2,
            "sharesOutstanding": 460_000_000.0,
            "heldPercentInstitutions": 0.312,
        },
        "NWSA": {
            "quoteType": "EQUITY",
            "currency": "USD",
            "financialCurrency": "USD",
            "sector": "Communication Services",
            "industry": "Entertainment",
            "totalRevenue": 10_000_000_000.0,
            "netIncomeToCommon": 500_000_000.0,
            "marketCap": 16_000_000_000.0,
            "impliedSharesOutstanding": 570_000_000.0,
            "heldPercentInsiders": 0.145,
            "heldPercentInstitutions": 1.07844,
        },
        "SPY": {
            "quoteType": "ETF",
            "currency": "USD",
            "marketCap": 600_000_000_000.0,
            "trailingPE": 25.0,
            "dividendYield": 1.2,
        },
    }


# ---------------------------------------------------------------------------
# Profile, ownership & fundamentals
# ---------------------------------------------------------------------------

def test_us_profile_shares_macro_ownership_and_clock(us_env, monkeypatch):
    from etl import us_profile

    infos = _recorded_us_infos()
    monkeypatch.setattr(us_profile.yf, "Ticker", lambda sym: _FakeYFTicker(sym, infos=infos))
    monkeypatch.setitem(us_profile.TABLE_PATHS, "bronze_company_profile", us_env["bronze_company_profile"])
    monkeypatch.setitem(us_profile.TABLE_PATHS, "silver_company_profile", us_env["silver_company_profile"])
    monkeypatch.setitem(us_profile.TABLE_PATHS, "bronze_shareholding", us_env["bronze_shareholding"])
    monkeypatch.setitem(us_profile.TABLE_PATHS, "silver_shareholding", us_env["silver_shareholding"])

    # 2026-12-30 03:00 UTC is 2026-12-29 22:00 EST in New York.
    clock = datetime.datetime(2026, 12, 30, 3, 0, tzinfo=datetime.timezone.utc)
    us_profile.run_ingest_us_profile(["AAPL", "BRK-B", "GOOG", "CCEP", "NWSA", "SPY"], run_id="r1", now=clock)

    for layer in ("bronze", "silver"):
        prof = read_delta_table(us_env[f"{layer}_company_profile"]).set_index("ticker")
        assert len(prof) == 6
        assert "BRK-B" in prof.index
        # macro mirrors sector; basic_industry null; ratios null; source yahoo
        assert prof.loc["AAPL", "macro"] == "Technology"
        assert prof.loc["AAPL", "sector"] == "Technology"
        assert prof.loc["AAPL", "industry"] == "Consumer Electronics"
        assert pd.isna(prof.loc["AAPL", "basic_industry"])
        assert prof.loc["AAPL", "source"] == "yahoo"
        assert pd.isna(prof.loc["AAPL", "book_value"])
        assert pd.isna(prof.loc["AAPL", "price_to_book"])
        assert pd.isna(prof.loc["AAPL", "trailing_pe"])
        assert prof.loc["AAPL", "as_of_date"] == "2026-12-29"
        # GOOG uses impliedSharesOutstanding (12.294B), not sharesOutstanding (5.579B)
        assert prof.loc["GOOG", "issued_shares"] == pytest.approx(12_294_000_000.0)
        # CCEP falls back to sharesOutstanding when impliedSharesOutstanding absent
        assert prof.loc["CCEP", "issued_shares"] == pytest.approx(460_000_000.0)
        # SPY (ETF) gets a profile row with null macro
        assert "SPY" in prof.index and pd.isna(prof.loc["SPY", "macro"])

        sh_raw = read_delta_table(us_env[f"{layer}_shareholding"])
        assert set(sh_raw.columns) >= {
            "ticker", "as_of_date", "insiders_pct", "institutions_pct", "source", "_run_id", "_ingested_at"
        }
        sh = sh_raw.set_index("ticker")
        assert "SPY" not in sh.index  # ETF with both missing -> no row
        assert sh.loc["AAPL", "as_of_date"] == "2026-12-29"
        assert sh.loc["AAPL", "institutions_pct"] == pytest.approx(66.534)
        assert sh.loc["AAPL", "insiders_pct"] == pytest.approx(1.7)
        # NWSA > 100% is stored as reported, never clamped
        assert sh.loc["NWSA", "institutions_pct"] == pytest.approx(107.844)
        # CCEP has only institutions -> insiders stays null
        assert pd.isna(sh.loc["CCEP", "insiders_pct"])
        assert sh.loc["CCEP", "institutions_pct"] == pytest.approx(31.2)
        assert sh.loc["AAPL", "source"] == "yahoo"

    # Second run on the same NY day updates rows rather than adding duplicates
    clock2 = datetime.datetime(2026, 12, 30, 4, 0, tzinfo=datetime.timezone.utc)  # still 2026-12-29 NY
    us_profile.run_ingest_us_profile(["AAPL", "NWSA"], run_id="r2", now=clock2)
    prof2 = read_delta_table(us_env["silver_company_profile"])
    sh2 = read_delta_table(us_env["silver_shareholding"])
    assert len(prof2) == 6
    assert len(sh2) == 5
    assert sh2.loc[sh2["ticker"] == "AAPL", "_run_id"].iloc[0] == "r2"


def test_us_fundamentals_single_info_call_currency_pb_and_no_fmp(us_env, monkeypatch, caplog):
    from etl import us_profile

    caplog.set_level(logging.INFO)
    infos = _recorded_us_infos()
    infos["EMPTY"] = {}
    infos["BAD"] = RuntimeError("HTTP 404 Not Found")
    info_calls, fx_calls, fmp_calls = [], [], []

    def fake_ticker(sym):
        return _FakeYFTicker(
            sym, infos=infos, fx_frames={"EURUSD=X": _fx_df(1.10)}, info_calls=info_calls, fx_calls=fx_calls
        )

    monkeypatch.setattr(us_profile.yf, "Ticker", fake_ticker)
    monkeypatch.setattr(ifund.yf, "Ticker", fake_ticker)
    monkeypatch.setattr(ifund.requests, "get", lambda *a, **k: fmp_calls.append(a))
    for k in ("bronze_company_profile", "silver_company_profile", "bronze_shareholding", "silver_shareholding"):
        monkeypatch.setitem(us_profile.TABLE_PATHS, k, us_env[k])

    clock = datetime.datetime(2026, 12, 30, 3, 0, tzinfo=datetime.timezone.utc)
    ifund.run_ingest_fundamentals(["AAPL", "BRK-B", "CCEP", "NWSA", "EMPTY", "BAD"], run_id="r1", now=clock)

    assert fmp_calls == []
    # Exactly one info call per ticker (shared by fundamentals, profile and ownership)
    assert sorted(info_calls) == sorted(["AAPL", "BRK-B", "CCEP", "NWSA", "EMPTY", "BAD"])
    assert [c[0] for c in fx_calls] == ["EURUSD=X"]  # USD stocks not converted

    fund = read_delta_table(us_env["bronze_fundamentals"]).set_index("ticker")
    assert fund.loc["AAPL", "revenue"] == pytest.approx(416_000_000_000.0)
    assert fund.loc["AAPL", "pb_ratio"] == pytest.approx(58.0)
    assert fund.loc["BRK-B", "pb_ratio"] != fund.loc["BRK-B", "pb_ratio"]  # NaN (< 0.02)
    assert fund.loc["CCEP", "revenue"] == pytest.approx(20_000_000_000.0 * 1.10)
    assert fund.loc["CCEP", "net_income"] == pytest.approx(1_500_000_000.0 * 1.10)
    assert pd.isna(fund.loc["CCEP", "pb_ratio"])  # EUR book value beside USD price
    assert "BRK-B" in fund.index
    assert "EMPTY" not in fund.index and "BAD" not in fund.index
    assert "2" in caplog.text and "pb_ratio" in caplog.text.lower()

    # Profile and ownership also written under the same run_state source "fundamentals"
    prof = read_delta_table(us_env["silver_company_profile"]).set_index("ticker")
    assert set(prof.index) == {"AAPL", "BRK-B", "CCEP", "NWSA"}
    assert store.load_state("fundamentals").last_attempt.no_data == ["BAD", "EMPTY"]


def test_us_fetch_infos_throttles_30s_and_stops_after_three(us_env, monkeypatch):
    from etl import us_profile

    sleeps = []
    attempts = {}
    yf_rate_err = yf.exceptions.YFRateLimitError

    def make_info(sym):
        n = attempts.get(sym, 0) + 1
        attempts[sym] = n
        if sym == "OK1":
            return {"quoteType": "EQUITY", "marketCap": 100.0}
        if sym == "RETRY_OK" and n == 1:
            raise yf_rate_err()
        if sym == "RETRY_OK":
            return {"quoteType": "EQUITY", "marketCap": 200.0}
        raise yf_rate_err()

    infos_map = {t: (lambda s=t: make_info(s)) for t in ["OK1", "RETRY_OK", "T1", "T2", "T3", "T4"]}
    monkeypatch.setattr(us_profile.yf, "Ticker", lambda sym: _FakeYFTicker(sym, infos=infos_map))
    monkeypatch.setattr(us_profile.time, "sleep", sleeps.append)

    loaded, failed = us_profile.fetch_infos(["OK1", "RETRY_OK", "T1", "T2", "T3", "T4"], max_workers=1)
    assert "OK1" in loaded
    assert "RETRY_OK" in loaded
    assert set(failed) == {"T1", "T2", "T3", "T4"}
    assert 30.0 in sleeps
    assert sleeps.count(30.0) == 2  # paused on 1st and 2nd throttle; stopped on 3rd


def test_india_fundamentals_keeps_pb_and_does_not_write_profile(in_env, monkeypatch):
    infos = {
        "TCS.NS": {
            "currency": "INR",
            "financialCurrency": "INR",
            "totalRevenue": 1e12,
            "netIncomeToCommon": 2e11,
            "priceToBook": 0.0011,
        }
    }
    monkeypatch.setattr(ifund.yf, "Ticker", lambda sym: _FakeYFTicker(sym, infos=infos))
    df = ifund.run_ingest_fundamentals(["TCS.NS"], run_id="in1")
    assert df.iloc[0]["pb_ratio"] == pytest.approx(0.0011)
    assert read_delta_table(in_env["silver_company_profile"]).empty
    assert read_delta_table(in_env["silver_shareholding"]).empty


# ---------------------------------------------------------------------------
# News
# ---------------------------------------------------------------------------

def test_us_company_name_handles_all_odd_wikipedia_names():
    cases = {
        "Lilly (Eli)": "Eli Lilly",
        "Walt Disney Company (The)": "Walt Disney",
        "Fox Corporation (Class B)": "Fox",
        "Alphabet Inc. (Class A)": "Alphabet",
        "Alphabet Inc. (Class C)": "Alphabet",
        "Hartford (The)": "Hartford",
        "Brown\u2013Forman": "Brown-Forman",
        "Est\u00e9e Lauder Companies (The)": "Est\u00e9e Lauder",
        "Deere & Company": "Deere",
        "News Corp (Class A)": "News Corp",
        "News Corp (Class B)": "News Corp",
        "BXP, Inc.": "BXP",
        "F5, Inc.": "F5",
        "Aon plc": "Aon",
        "Chubb Limited": "Chubb",
        "Hubbell Incorporated": "Hubbell",
        "Flex Ltd.": "Flex",
        "Block, Inc.": "Block",
        "Target Corporation": "Target",
        "Apple Inc.": "Apple",
        "Cooper Companies (The)": "Cooper",
        "Arthur J. Gallagher & Co.": "Arthur J. Gallagher",
        "Merck & Co.": "Merck",
        "Procter & Gamble": "Procter & Gamble",
        "Johnson & Johnson": "Johnson & Johnson",
    }
    for raw, expected in cases.items():
        assert inews.us_company_name(raw) == expected, f"{raw!r} -> {inews.us_company_name(raw)!r}"


def test_us_company_name_runs_cleanly_over_all_503_stocks():
    data = json.loads((store.DEFAULTS_DIR / "us" / "universe.json").read_text(encoding="utf-8"))
    assert len(data["stocks"]) == 503
    for s in data["stocks"]:
        cleaned = inews.us_company_name(s["name"])
        assert cleaned and "(" not in cleaned and ")" not in cleaned and "," not in cleaned


def test_us_rss_feeds_and_ny_offsets(us_env, monkeypatch):
    assert inews.US_RSS_FEEDS == [
        ("YahooFinance", "https://feeds.finance.yahoo.com/rss/2.0/headline?s=%5EGSPC&region=US&lang=en-US"),
        ("CNBC", "https://www.cnbc.com/id/100003114/device/rss/rss.html"),
        ("CNBCFinance", "https://www.cnbc.com/id/10000664/device/rss/rss.html"),
        ("MarketWatch", "https://feeds.content.dowjones.io/public/rss/mw_topstories"),
    ]
    seen_urls = []
    sample_xml = b"""<?xml version="1.0"?><rss><channel>
    <item><title>Apple launches new chip</title><link>https://example.com/1</link>
    <description>Summer news</description><pubDate>Wed, 15 Jul 2026 18:00:00 GMT</pubDate></item>
    <item><title>Winter update on (NYSE: JPM)</title><link>https://example.com/2</link>
    <description>Winter news</description><pubDate>Tue, 29 Dec 2026 18:00:00 GMT</pubDate></item>
    </channel></rss>"""

    def fake_urlopen(req, timeout):
        seen_urls.append(req.full_url)
        return io.BytesIO(sample_xml)

    monkeypatch.setattr(inews, "urlopen", fake_urlopen)
    articles = inews.fetch_rss_news(["AAPL", "JPM"], names_by_ticker={"AAPL": "Apple Inc.", "JPM": "JPMorgan Chase"})
    assert seen_urls == [u for _, u in inews.US_RSS_FEEDS]
    summer = next(a for a in articles if a["url"] == "https://example.com/1")
    winter = next(a for a in articles if a["url"] == "https://example.com/2")
    assert "published_at_local" in summer and "published_at_ist" not in summer
    assert summer["published_at_local"].endswith("-04:00")  # EDT
    assert winter["published_at_local"].endswith("-05:00")  # EST
    assert summer["ticker"] == "AAPL"
    assert winter["ticker"] == "JPM"


def test_us_google_news_locale_and_deduplicates_share_classes(us_env, monkeypatch):
    url = inews.google_news_url("GOOG", lookback_days=7, company_name="Alphabet Inc. (Class C)")
    assert "hl=en-US&gl=US&ceid=US:en" in url
    assert "q=Alphabet+stock+when%3A7d" in url
    assert "%22" not in url  # not in quotes

    fallback_url = inews.google_news_url("ZZZ", lookback_days=7, company_name=None)
    assert "q=ZZZ+stock+when%3A7d" in fallback_url

    calls = []
    xml = b"""<?xml version="1.0"?><rss><channel>
    <item><title>Alphabet posts strong cloud growth</title><link>https://news.google.com/a1</link>
    <pubDate>Tue, 29 Dec 2026 15:00:00 GMT</pubDate><source>Reuters</source></item>
    </channel></rss>"""

    def fake_urlopen(req, timeout):
        calls.append(parse_qs(urlsplit(req.full_url).query)["q"][0])
        return io.BytesIO(xml)

    monkeypatch.setattr(inews, "urlopen", fake_urlopen)
    monkeypatch.setattr(inews.random, "shuffle", lambda x: None)
    names_map = {
        "GOOG": "Alphabet Inc. (Class C)",
        "GOOGL": "Alphabet Inc. (Class A)",
        "FOX": "Fox Corporation (Class B)",
        "FOXA": "Fox Corporation (Class A)",
        "NWS": "News Corp (Class B)",
        "NWSA": "News Corp (Class A)",
    }
    rows = inews.fetch_google_news(list(names_map), pause_s=0, names_by_ticker=names_map)
    assert sorted(calls) == ["Alphabet stock when:7d", "Fox stock when:7d", "News Corp stock when:7d"]
    # An Alphabet story found by the Fox and News Corp searches is not about them.
    assert sorted(r["ticker"] for r in rows) == ["GOOG", "GOOGL"]
    assert all("published_at_local" in r and "published_at_ist" not in r for r in rows)


def test_us_feed_matching_rules(us_env):
    data = json.loads((store.DEFAULTS_DIR / "us" / "universe.json").read_text(encoding="utf-8"))
    tickers = [s["ticker"] for s in data["stocks"]]
    names = {s["ticker"]: s["name"] for s in data["stocks"]}

    # Bare short tickers and lowercase words must stay MARKET
    for headline in (
        "A big week for stocks",
        "IT spending slows in Europe",
        "Markets ON track for record",
        "ALL eyes on the Fed",
        "NOW is the time to buy bonds",
        "KEY indicator rises",
        "Record apple harvest lifts exports",
        "Target inflation remains at 2%",
        "Block trade moves market",
        "Ball drops in Times Square",
        "Progressive tax plan debated",
        "Southern storms hit shipping",
        "Hartford mayor announces budget",
        "Dow falls 300 points",
        "Nasdaq jumps 1.4% led by chips",
        "Fox News hosts debate",
    ):
        assert inews._match_ticker_us(headline, "", tickers, names) == "MARKET", headline

    # Ticker forms match even for ambiguous names
    assert inews._match_ticker_us("$AAPL hits record", "", tickers, names) == "AAPL"
    assert inews._match_ticker_us("Agilent (A) raises outlook", "", tickers, names) == "A"
    assert inews._match_ticker_us("Gartner (IT) beats estimates", "", tickers, names) == "IT"
    assert inews._match_ticker_us("ON Semi (NASDAQ: ON) climbs", "", tickers, names) == "ON"
    assert inews._match_ticker_us("Boeing NYSE: BA orders surge", "", tickers, names) == "BA"
    assert inews._match_ticker_us("$BRK-B earnings beat", "", tickers, names) == "BRK-B"
    assert inews._match_ticker_us("Berkshire (NYSE: BRK.B) buys back stock", "", tickers, names) == "BRK-B"

    # Full legal name matches ambiguous short names
    assert inews._match_ticker_us("Target Corporation cuts forecast", "", tickers, names) == "TGT"
    assert inews._match_ticker_us("Block, Inc. launches payments tool", "", tickers, names) == "XYZ"
    assert inews._match_ticker_us("The Hartford reports quarterly profit", "", tickers, names) == "HIG"
    assert inews._match_ticker_us("Dow Inc. declares dividend", "", tickers, names) == "DOW"
    assert inews._match_ticker_us("Nasdaq, Inc. expands index unit", "", tickers, names) == "NDAQ"

    # Case-sensitive whole-word company name
    assert inews._match_ticker_us("Apple unveils new laptop", "", tickers, names) == "AAPL"
    assert inews._match_ticker_us("Eli Lilly drug approved by FDA", "", tickers, names) == "LLY"
    assert inews._match_ticker_us("Brown–Forman sales climb", "", tickers, names) == "BF-B"
    assert inews._match_ticker_us("Brown-Forman sales climb", "", tickers, names) == "BF-B"

    # First named in headline wins; else first named in description
    assert inews._match_ticker_us("Microsoft and Apple partner", "Nvidia also mentioned", tickers, names) == "MSFT"
    assert inews._match_ticker_us("Tech earnings recap", "Boeing and Apple report today", tickers, names) == "BA"

    # Share classes: first in list wins
    assert inews._match_ticker_us("Alphabet reports earnings", "", ["GOOGL", "GOOG"], names) == "GOOGL"
    assert inews._match_ticker_us("Alphabet reports earnings", "", ["GOOG", "GOOGL"], names) == "GOOG"


def test_us_news_skips_newsapi_and_uses_threaded_yahoo(us_env, monkeypatch):
    newsapi_calls = []
    yahoo_calls = []
    monkeypatch.setattr(inews.requests, "get", lambda *a, **k: newsapi_calls.append(a))
    monkeypatch.setattr(inews, "fetch_rss_news", lambda *a, **k: [])
    monkeypatch.setattr(inews, "fetch_google_news", lambda *a, **k: [])

    def fake_yf(sym):
        yahoo_calls.append(sym)
        return _FakeYFTicker(
            sym,
            news_map={sym: [{"title": f"{sym} story", "link": f"https://y.test/{sym}", "providerPublishTime": 1767000000}]},
        )

    monkeypatch.setattr(inews.yf, "Ticker", fake_yf)
    df = inews.run_ingest_news(["AAPL", "BRK-B"], run_id="r1")
    assert newsapi_calls == []
    assert sorted(yahoo_calls) == ["AAPL", "BRK-B"]
    assert "published_at_local" in df.columns
    assert "published_at_ist" not in df.columns


# ---------------------------------------------------------------------------
# Instruments
# ---------------------------------------------------------------------------

NASDAQ_LISTED_SAMPLE = "\n".join([
    "Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares",
    "AAPL|Apple Inc. - Common Stock|Q|N|N|100|N|N",
    "GOOGL|Alphabet Inc. - Class A Common Stock|Q|N|N|100|N|N",
    "AACG|ATA Creativity Global - American Depositary Shares, each representing two common shares|S|N|N|100|N|N",
    "UNIT|Unit Corporation Common Stock|Q|N|N|100|N|N",
    "QQQ|Invesco QQQ Trust, Series 1|G|N|N|100|Y|N",
    "ZAZZT|Tick Pilot Test Stock|Q|Y|N|100|N|N",
    "AACIW|Armada Acquisition Corp. III - Warrant|S|N|N|100|N|N",
    "AACPR|Apogee Acquisition Corp - Rights|S|N|N|100|N|N",
    "AACIU|Armada Acquisition Corp. III - Units|S|N|N|100|N|N",
    "BLUWU|Blue Water Acquisition Corp. III - Unit.|S|N|N|100|N|N",
    "ACGLN|Arch Capital Group Ltd. - Depositary Shares, each Representing Preferred Share|Q|N|N|100|N|N",
    "ADAMG|Adamas Trust, Inc. - 9.125% Senior Notes Due 2030|S|N|N|100|N|N",
    "PSNYW|Polestar Automotive - Class C-1 ADS (ADW)|S|N|N|100|N|N",
    "File Creation Time: 1230202603:01|||||||",
])

NASDAQ_OTHER_SAMPLE = "\n".join([
    "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol",
    "BRK.B|Berkshire Hathaway Inc. New Common Stock|N|BRK.B|N|100|N|BRK.B",
    "URI|United Rentals, Inc. Common Stock|N|URI|N|100|N|URI",
    "SPY|State Street SPDR S&P 500 ETF Trust|P|SPY|Y|100|N|SPY",
    "ITUB|Itau Unibanco Banco Holding SA American Depositary Shares (Each repstg 500 Preferred shares)|N|ITUB|N|100|N|ITUB",
    "ATEST.A|Tick Pilot Test Group 1 Common Stock|N|ATEST.A|N|100|Y|ATEST.A",
    "ABR$D|Arbor Realty Trust 6.375% Series D Cumulative Redeemable Preferred Stock|N|ABRpD|N|100|N|ABR-D",
    "AAC.W|Ares Acquisition Corporation III Redeemable warrants|N|AAC.WS|N|100|N|AAC+",
    "AIIA.R|AI Infrastructure Acquisition Corp. Rights|N|AIIA.RT|N|100|N|AIIA^",
    "AAC.U|Ares Acquisition Corporation III Units|N|AAC.U|N|100|N|AAC=",
    "AEFC|Aegon Funding Company LLC 5.10% Subordinated Notes due 2049|N|AEFC|N|100|N|AEFC",
    "EAI|Entergy Arkansas, LLC First Mortgage Bonds, 4.875% Series Due September 1, 2066|N|EAI|N|100|N|EAI",
    "File Creation Time: 1230202603:01||||||",
])


def test_us_feed_matching_uses_press_names_and_skips_look_alikes(us_env):
    data = json.loads((store.DEFAULTS_DIR / "us" / "universe.json").read_text(encoding="utf-8"))
    tickers = [s["ticker"] for s in data["stocks"]]
    names = {s["ticker"]: s["name"] for s in data["stocks"]}

    def match(headline):
        return inews._match_ticker_us(headline, "", tickers, names)

    # Every press name belongs to a company on the list
    assert set(inews.US_PRESS_NAMES) <= set(tickers)
    for headline, ticker in (
        ("Google fined in Europe", "GOOG"),
        ("Facebook parent Meta slips", "META"),
        ("What memory prices mean for Micron", "MU"),
        ("JPMorgan profit rises", "JPM"),
        ("J&J wins case", "JNJ"),
        ("Ford recalls trucks", "F"),
        ("GM raises outlook", "GM"),
        ("Disney adds subscribers", "DIS"),
        ("Exxon buys driller", "XOM"),
        ("Cooper Companies beats estimates", "COO"),
        ("Visa stock slips", "V"),
        ("Ball Corp. raises prices", "BALL"),
    ):
        assert match(headline) == ticker, headline

    for headline in (
        "Visa rules tighten for students",
        "Oracle of Omaha buys more",
        "Metals rally",
        "Micronesia signs deal",
    ):
        assert match(headline) == "MARKET", headline

    # A bank named beside another company is usually the analyst, not the subject
    assert match("Morgan Stanley upgrades Nvidia") == "NVDA"
    assert match("Goldman Sachs says buy Tesla") == "TSLA"
    assert match("Morgan Stanley profit jumps") == "MS"


def test_us_feed_matching_names_the_subject(us_env):
    data = json.loads((store.DEFAULTS_DIR / "us" / "universe.json").read_text(encoding="utf-8"))
    tickers = [s["ticker"] for s in data["stocks"]]
    names = {s["ticker"]: s["name"] for s in data["stocks"]}

    for headline, description, ticker in (
        # The longer of two names at one place
        ("FedEx Freight shares rally", "", "FDXF"),
        ("FedEx shares rally", "", "FDX"),
        ("Honeywell Aerospace wins deal", "", "HONA"),
        # A bank as the source, and as the subject
        ("Goldman Sachs upgrades Morgan Stanley", "", "MS"),
        ("JPMorgan upgraded by Goldman Sachs", "", "JPM"),
        ("Morgan Stanley profit rises as Apple falls", "", "MS"),
        ("Goldman Sachs' top stock picks include Nvidia", "", "NVDA"),
        ("According to Goldman Sachs, Nvidia is cheap", "", "NVDA"),
        ("Goldman Sachs raises S&P 500 target", "", "MARKET"),
        ("Goldman Sachs raises dividend", "", "GS"),
        ("JPMorgan says profit will rise", "", "JPM"),
        ("JPMorgan raises price target for this chipmaker", "Analysts at the bank rate Nvidia a buy.", "NVDA"),
        # Look-alikes
        ("3M Americans file tax returns", "", "MARKET"),
        ("Startup raises $3M", "", "MARKET"),
        ("3M shares fall", "", "MMM"),
        ("MSCI World Index closes higher", "", "MARKET"),
        ("MSCI Inc. beats estimates", "", "MSCI"),
        ("Harrison Ford wins award", "", "MARKET"),
        ("Paris Hilton launches new show", "", "MARKET"),
        ("Hilton opens hotels", "", "HLT"),
        ("Berkshire towns hit by storm", "", "MARKET"),
        ("Berkshire Hathaway buys stake", "", "BRK-B"),
        ("The Hartford mayor announces budget", "", "MARKET"),
        ("The Hartford raises outlook", "", "HIG"),
    ):
        assert inews._match_ticker_us(headline, description, tickers, names) == ticker, headline


def test_every_us_company_name_finds_its_own_company(us_env):
    data = json.loads((store.DEFAULTS_DIR / "us" / "universe.json").read_text(encoding="utf-8"))
    tickers = [s["ticker"] for s in data["stocks"]]
    names = {s["ticker"]: s["name"] for s in data["stocks"]}
    same_company = {"GOOGL": "GOOG", "FOXA": "FOX", "NWSA": "NWS"}
    wrong = {}
    for ticker in tickers:
        if ticker in inews.US_AMBIGUOUS_NAME_TICKERS:
            continue
        found = inews._match_ticker_us(f"{inews.us_company_name(names[ticker])} shares rise", "", tickers, names)
        if same_company.get(found, found) != same_company.get(ticker, ticker):
            wrong[ticker] = found
    assert wrong == {}


@pytest.mark.parametrize("headline, group, fits", [
    ("Analysts raise Nvidia stock price target", ["TGT"], False),
    ("Nvidia Price Target raised", ["TGT"], False),
    ("Target stock slips after earnings", ["TGT"], True),
    ("US visa rules tighten", ["V"], False),
    ("Visa shares hit a record", ["V"], True),
    ("Nvidia and AMD rally", ["AMD"], True),
    ("Nvidia rallies", ["AMD"], False),
    ("AMD vs. Nvidia: the better buy", ["AMD"], True),
    ("Why this chip stock is soaring", ["AMD"], False),
    ("Honeywell Aerospace shares rise", ["HON"], False),
    ("Honeywell Aerospace leaves Honeywell", ["HON"], True),
    ("Goldman Sachs profit jumps", ["GS"], True),
    ("Goldman Sachs raises Nvidia target", ["GS"], False),
    ("Is Block Stock a buy?", ["XYZ"], True),
    ("H&R Block stock climbs", ["XYZ"], False),
    ("AMC CEO urges the SEC to Block tokenized stocks", ["XYZ"], False),
    ("Norfolk Southern Corp. stock slips", ["SO"], False),
    ("Southern Copper stock slips", ["SO"], False),
    ("iShares MSCI World ETF stock price", ["MSCI"], False),
    ("Dow Jones futures rise", ["DOW"], False),
    ("Is Lowe\u2019s stock a buy?", ["LOW"], True),
    ("Cadence stock has its worst day", ["CDNS"], True),
    ("A cadence of rate cuts", ["CDNS"], False),
    ("Constellation stock slips", ["STZ"], False),
    ("Genuine Parts Co. stock outperforms", ["GPC"], True),
    ("Duolingo, Inc.: Target Price Consensus", ["TGT"], False),
    ("Fox shares climb", ["FOX", "FOXA"], True),
    ("Fox spotted in London", ["FOX", "FOXA"], False),
])
def test_us_search_results_must_fit_the_company(us_env, headline, group, fits):
    data = json.loads((store.DEFAULTS_DIR / "us" / "universe.json").read_text(encoding="utf-8"))
    names = {s["ticker"]: s["name"] for s in data["stocks"]}
    assert inews._us_result_fits(headline, group, names) is fits


def test_us_news_without_a_date_is_dropped_and_reruns_add_nothing(us_env, monkeypatch):
    items = [
        {"title": "Company releases results"},
        {"title": "Company releases results", "providerPublishTime": 1700000000},
        {"title": "Company releases results", "providerPublishTime": 1731536000},
    ]
    monkeypatch.setattr(inews, "fetch_rss_news", lambda *a, **k: [])
    monkeypatch.setattr(inews.yf, "Ticker", lambda sym: _FakeYFTicker(sym, news_map={"AAPL": items}))
    for run in ("r1", "r2"):
        inews._ingest_news(["AAPL"], run, False, 7)
        stored = read_delta_table(us_env["bronze_news"])
        assert sorted(stored["published_at"].str[:10]) == ["2023-11-14", "2024-11-13"]


def test_us_profiles_refuse_to_run_for_india(in_env):
    with pytest.raises(ValueError, match="MARKET=US"):
        up.run_ingest_us_profile(["AAPL"])
    with pytest.raises(ValueError, match="MARKET=US"):
        up.store_profiles({"AAPL": {"quoteType": "EQUITY", "sector": "Technology"}}, "r1")
    assert read_delta_table(in_env["silver_company_profile"]).empty
    assert read_delta_table(in_env["bronze_shareholding"]).empty


def test_us_accounts_without_a_currency_stay_missing(us_env):
    info = {"quoteType": "EQUITY", "currency": "USD", "totalRevenue": 20e9, "netIncomeToCommon": 1.5e9, "priceToBook": 4.2,
            "marketCap": 40e9}
    (row,), cleared = ifund._fundamentals_from_info("CCEP", info, is_us=True)
    assert (row["revenue"], row["net_income"], row["pb_ratio"], cleared) == (None, None, None, True)
    assert row["market_cap"] == 40e9
    (known,), _ = ifund._fundamentals_from_info("AAPL", {**info, "financialCurrency": "USD"}, is_us=True)
    assert (known["revenue"], known["pb_ratio"]) == (20e9, 4.2)


def test_us_almost_empty_yahoo_answer_keeps_the_stored_profile(us_env, monkeypatch):
    infos = {"AAPL": {"quoteType": "EQUITY", "sector": "Technology", "marketCap": 1e9}}
    monkeypatch.setattr(up.yf, "Ticker", lambda sym: _FakeYFTicker(sym, infos=infos))
    up.run_ingest_us_profile(["AAPL"], run_id="r1")
    infos["AAPL"] = {"quoteType": "EQUITY"}
    up.run_ingest_us_profile(["AAPL"], run_id="r2")
    row = read_delta_table(us_env["silver_company_profile"]).iloc[0]
    assert (row["sector"], row["market_cap"]) == ("Technology", 1e9)


def test_nasdaq_file_cut_short_is_refused(us_env):
    cut = "\n".join(NASDAQ_LISTED_SAMPLE.strip().splitlines()[:-1])
    with pytest.raises(ValueError, match="cut short"):
        ii.parse_nasdaq_listed(cut)


@pytest.mark.parametrize("market, found", [("US", {"AAPL": "Q312"}), ("IN", {})])
def test_logo_name_search_checks_every_article_for_the_us(us_env, monkeypatch, market, found):
    monkeypatch.setattr(il.settings, "MARKET", market)
    monkeypatch.setattr(il, "_name_candidates", lambda name: ["Apple", "Apple Inc."])
    monkeypatch.setattr(il, "wikipedia_pages", lambda titles: {
        "Apple": {"item": "Q89", "title": "Apple"}, "Apple Inc.": {"item": "Q312", "title": "Apple Inc."}})
    monkeypatch.setattr(il, "official_hosts", lambda items: {"Q312": {"apple.com"}} if "Q312" in items else {})
    got = il.companies_by_name({"AAPL": "Apple Inc."}, website_for=lambda t: "https://www.apple.com")
    assert {t: row["item"] for t, row in got.items()} == found


@pytest.mark.parametrize("symbol, name, expected", [
    ("ET", "Energy Transfer LP Common Units", "keep_equity"),
    ("PAA", "Plains All American Pipeline, L.P. - Common Units representing Limited Partner Interests", "keep_equity"),
    ("IEP", "Icahn Enterprises L.P. - Depositary Units representing Limited Partner Interests", "keep_equity"),
    ("AB", "AllianceBernstein Holding L.P.  Units", "keep_equity"),
    ("ESBA", "Empire State Realty OP, L.P. Series ES Operating Partnership Units Representing Limited Partnership Interests",
     "keep_equity"),
    ("BSRT", "BSR Real Estate Investment Trust Units", "keep_equity"),
    ("PFBC", "Preferred Bank - Common Stock", "keep_equity"),
    ("PFD", "Flaherty & Crumrine Preferred and Income Fund Incorporated", "keep_equity"),
    ("TBCVU", "Thunder Bridge Capital Partners V, Ltd. - Units", "unit"),
    ("DYORU", "Insight Digital Partners II - Units", "unit"),
    ("DUKU", "Duke Energy Corporation Corporate Units", "unit"),
    ("CHSCO", "CHS Inc - Class B Cumulative Redeemable Preferred Stock", "preferred"),
    ("AIRTP", "Air T, Inc. - Trust Preferred Securities", "preferred"),
    ("XX", "Example Partners L.P. 8.00% Series A Preferred Units", "preferred"),
    ("KTN", "Structured Products Corp 8.205% CorTS 8.205% Corporate Backed Trust Securities (CorTS)", "note"),
])
def test_us_classifier_keeps_ordinary_units_and_drops_the_rest(symbol, name, expected):
    assert ii.classify_us_instrument(symbol, name, is_etf=False, is_test=False) == expected


def test_nasdaq_parsers_filter_and_normalize(us_env):
    listed = {r["code"]: r for r in ii.parse_nasdaq_listed(NASDAQ_LISTED_SAMPLE)}
    assert set(listed) == {"AAPL", "GOOGL", "AACG", "UNIT", "QQQ"}
    assert listed["AAPL"]["name"] == "Apple Inc."
    assert listed["GOOGL"]["name"] == "Alphabet Inc. - Class A Common Stock"
    assert listed["AAPL"]["isin"] is None
    assert listed["AAPL"]["isin_alt"] is None
    assert listed["AAPL"]["series"] is None
    assert listed["QQQ"]["kind"] == "ETF"
    assert listed["AACG"]["kind"] == "EQUITY"
    assert listed["UNIT"]["kind"] == "EQUITY"

    other = {r["code"]: r for r in ii.parse_nasdaq_other(NASDAQ_OTHER_SAMPLE)}
    assert set(other) == {"BRK-B", "URI", "SPY", "ITUB"}
    assert other["BRK-B"]["symbol"] == "BRK-B"
    assert other["BRK-B"]["name"] == "Berkshire Hathaway Inc. New"
    assert other["BRK-B"]["isin"] is None
    assert other["SPY"]["kind"] == "ETF"
    assert other["URI"]["kind"] == "EQUITY"
    assert other["ITUB"]["kind"] == "EQUITY"

    by_src = {item.source: item for item in ii.US_LISTS}
    assert by_src["nasdaq_listed"].min_rows == 3000
    assert by_src["nasdaq_other"].min_rows == 4000


def test_us_run_ingest_instruments_uses_us_lists(us_env, monkeypatch):
    monkeypatch.setattr(
        ii,
        "US_LISTS",
        (
            ii.InstrumentList("nasdaq_listed", "u1", ii.parse_nasdaq_listed, 1, {}),
            ii.InstrumentList("nasdaq_other", "u2", ii.parse_nasdaq_other, 1, {}),
        ),
    )
    monkeypatch.setattr(
        ii,
        "fetch_text",
        lambda url, headers: NASDAQ_LISTED_SAMPLE if url == "u1" else NASDAQ_OTHER_SAMPLE,
    )
    df = ii.run_ingest_instruments("r1")
    assert set(df["source"]) == {"nasdaq_listed", "nasdaq_other"}
    assert "BRK-B" in set(df["symbol"])
    assert df["isin"].isna().all()


# ---------------------------------------------------------------------------
# Logos
# ---------------------------------------------------------------------------

def _us_binding(cik, item, logo=None, page=None):
    row = {"kind": "cik", "key": cik, "item": f"http://www.wikidata.org/entity/{item}"}
    if logo:
        row["logo"] = f"http://commons.wikimedia.org/wiki/Special:FilePath/{logo}"
    if page:
        row["page"] = f"https://en.wikipedia.org/wiki/{page}"
    return {name: {"value": value} for name, value in row.items()}


def test_us_logos_by_cik_prefers_non_white_and_shares_across_classes(us_env, monkeypatch):
    commons = "https://thumb.wikimedia.org/wikipedia/commons/thumb/a/ab/%s/250px-%s.png"
    queries = []
    bindings = [
        _us_binding("0000320193", "Q312", logo="Apple%20logo%20white.svg"),
        _us_binding("0000320193", "Q312", logo="Apple%20logo%20black.svg"),
        _us_binding("0001652044", "Q20800404", logo="Alphabet%20Inc%20Logo%202015.svg"),
        # Ambiguous CIK on two items -> ignored
        _us_binding("0000999999", "Q1", logo="Wrong1.svg"),
        _us_binding("0000999999", "Q2", logo="Wrong2.svg"),
    ]

    def fake_get_json(url, params):
        if url == il.SPARQL_URL:
            queries.append(params["query"])
            return {"results": {"bindings": bindings}}
        if url == il.COMMONS_API:
            asked = params["titles"].split("|")
            return {
                "query": {
                    "pages": {
                        str(i): {
                            "title": t,
                            "imageinfo": [
                                {"thumburl": commons % (t.removeprefix("File:").replace(" ", "_"),
                                                        t.removeprefix("File:").replace(" ", "_"))}
                            ],
                        }
                        for i, t in enumerate(asked)
                    }
                }
            }
        return {"query": {"pages": {}}}

    monkeypatch.setattr(il, "_get_json", fake_get_json)
    monkeypatch.setattr(il, "yahoo_website", lambda t: None)
    monkeypatch.setattr(il, "website_icon", lambda u: None)

    stocks = {
        "AAPL": {"cik": "320193", "name": "Apple Inc.", "symbol": "AAPL", "isin": None},
        "GOOG": {"cik": "0001652044", "name": "Alphabet Inc. (Class C)", "symbol": "GOOG", "isin": None},
        "GOOGL": {"cik": "0001652044", "name": "Alphabet Inc. (Class A)", "symbol": "GOOGL", "isin": None},
        "DUP": {"cik": "0000999999", "name": "Dup Corp", "symbol": "DUP", "isin": None},
    }
    rows = il.find_logos(stocks)
    assert "P5531" in queries[0]
    assert "0000320193" in queries[0]
    assert "Apple_logo_black.svg" in rows["AAPL"]["logo_url"]
    assert rows["AAPL"]["logo_source"] == "wikidata"
    assert rows["GOOG"]["logo_url"] == rows["GOOGL"]["logo_url"]
    assert "Alphabet_Inc_Logo_2015.svg" in rows["GOOG"]["logo_url"]
    assert rows["DUP"]["logo_url"] is None


def test_us_logos_falls_back_to_us_company_name_and_skips_indian_fund_houses(us_env, monkeypatch):
    def fake_get_json(url, params):
        if url == il.SPARQL_URL:
            return {"results": {"bindings": []}}
        if url == il.WIKIPEDIA_API:
            asked = params["titles"].split("|")
            pages = {}
            for i, t in enumerate(asked):
                if t == "ExxonMobil":
                    pages[str(i)] = {
                        "title": "ExxonMobil",
                        "pageprops": {"wikibase_item": "Q156238"},
                        "pageimage": "ExxonMobil_Logo.svg",
                        "thumbnail": {"source": "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ExxonMobil_Logo.svg/250px-ExxonMobil_Logo.svg.png"},
                    }
                else:
                    pages[str(i)] = {"title": t, "missing": ""}
            return {"query": {"pages": pages}}
        if url == il.WIKIDATA_API:
            return {
                "entities": {
                    "Q156238": {"claims": {"P856": [{"mainsnak": {"datavalue": {"value": "https://corporate.exxonmobil.com/"}}}]}}
                }
            }
        return {"query": {"pages": {}}}

    monkeypatch.setattr(il, "_get_json", fake_get_json)
    monkeypatch.setattr(il, "yahoo_website", lambda t: "https://corporate.exxonmobil.com" if t == "XOM" else None)
    monkeypatch.setattr(il, "fund_house_site", lambda name: pytest.fail("must not use Indian fund house list for US"))
    monkeypatch.setattr(il, "website_icon", lambda u: None)

    rows = il.find_logos({
        "XOM": {"cik": "0002081353", "name": "ExxonMobil", "symbol": "XOM", "isin": None},
        "SBI": {"cik": None, "name": "SBI ETF", "symbol": "SBI", "isin": None},
    })
    assert rows["XOM"]["logo_source"] == "wikipedia"
    assert rows["SBI"]["logo_url"] is None


def test_us_run_ingest_logos_reads_ciks_from_universe(us_env, load_settings, monkeypatch):
    # load_settings gives a fresh empty CONFIG_STORE_PATH; re-apply US settings.
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    monkeypatch.setattr(settings, "MARKET", "US")
    monkeypatch.setattr(settings, "MARKET_PROFILE", US)
    monkeypatch.setattr(settings, "CURRENCY", "USD")
    monkeypatch.setitem(il.TABLE_PATHS, "bronze_instruments", us_env["bronze_instruments"])
    monkeypatch.setitem(il.TABLE_PATHS, "silver_company_logos", us_env["silver_company_logos"])
    store.ensure_seeded(env={})
    _, tag = store.read_text("universe")
    uni = {
        "schema_version": 1,
        "stocks": [
            {"ticker": "AAPL", "name": "Apple Inc.", "cik": "0000320193"},
            {"ticker": "GOOG", "name": "Alphabet Inc. (Class C)", "cik": "0001652044"},
            {"ticker": "GOOGL", "name": "Alphabet Inc. (Class A)", "cik": "0001652044"},
        ],
        "indices": [{"ticker": "^GSPC", "name": "S&P 500"}],
    }
    store.save_text("universe", json.dumps(uni), if_match=tag, who="test")

    seen_ciks = {}

    def fake_find(identities):
        seen_ciks.update(identities)
        return {
            t: {"logo_url": f"https://upload.wikimedia.org/{t}.png", "logo_source": "wikidata",
                "source_page": "https://www.wikidata.org/wiki/Q1", "item_id": "Q1"}
            for t in identities
        }

    monkeypatch.setattr(il, "find_logos", fake_find)
    df = il.run_ingest_logos("u1")
    assert len(df) == 3
    assert seen_ciks["AAPL"]["cik"] == "0000320193"
    assert seen_ciks["GOOG"]["cik"] == "0001652044"
    assert seen_ciks["GOOGL"]["cik"] == "0001652044"


def test_india_news_unchanged(in_env, monkeypatch):
    newsapi_calls = []
    monkeypatch.setattr(inews, "NEWSAPI_KEY", "test-in-key")
    monkeypatch.setattr(inews, "fetch_rss_news", lambda names: [])
    monkeypatch.setattr(inews, "fetch_google_news", lambda names, **kw: [])
    monkeypatch.setattr(inews, "fetch_yfinance_news", lambda ticker: [])

    def fake_newsapi(ticker, key):
        newsapi_calls.append((ticker, key))
        return [{
            "ticker": ticker,
            "headline": "TCS wins deal",
            "source": "NewsAPI",
            "url": "https://example.com/in1",
            "published_at": "2026-12-29T10:00:00+00:00",
            "published_at_ist": "2026-12-29T15:30:00+05:30",
            "content": "summary",
        }]

    monkeypatch.setattr(inews, "fetch_newsapi", fake_newsapi)
    url = inews.google_news_url("TCS.NS")
    assert "gl=IN" in url and "share+price" in url
    df = inews.run_ingest_news(["TCS.NS"], run_id="in1")
    assert newsapi_calls == [("TCS.NS", "test-in-key")]
    assert "published_at_ist" in df.columns
    assert "published_at_local" not in df.columns


def test_india_instruments_uses_india_lists(in_env, monkeypatch):
    monkeypatch.setattr(ii, "LISTS", (
        ii.InstrumentList("nse_equity", "in-eq", ii.parse_nse_equity, 1, {}),
    ))
    monkeypatch.setattr(
        ii,
        "fetch_text",
        lambda url, headers: (
            "SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER\n"
            "TCS,Tata Consultancy Services Limited,EQ,INE467B01029\n"
        ),
    )
    df = ii.run_ingest_instruments("in1")
    assert set(df["source"]) == {"nse_equity"}
    assert df.iloc[0]["isin"] == "INE467B01029"
