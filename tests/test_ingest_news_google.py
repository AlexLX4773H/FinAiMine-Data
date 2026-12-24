import io
import logging
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import pytest

from etl import ingest_news

GOOGLE_XML = b"""<?xml version="1.0"?><rss><channel>
<item><title>Reliance shares rise - Mint</title><link>https://news.google.com/a1</link>
<pubDate>Mon, 30 Nov 2026 10:00:00 GMT</pubDate><source url="https://www.livemint.com">Mint</source></item>
<item><title>RIL quarterly preview - ET</title><link>https://news.google.com/a2</link>
<pubDate>Tue, 01 Dec 2026 04:30:00 GMT</pubDate><source url="https://economictimes.indiatimes.com">The Economic Times</source></item>
</channel></rss>"""


def test_parse_google_news_rss_sets_ticker_and_times():
    rows = ingest_news.parse_google_news_rss(GOOGLE_XML, "RELIANCE.NS")
    assert [r["ticker"] for r in rows] == ["RELIANCE.NS", "RELIANCE.NS"]
    assert rows[0]["published_at"].startswith("2026-11-30T10:00:00")
    assert rows[0]["published_at_ist"].startswith("2026-11-30T15:30:00")
    assert rows[0]["source"] == "GoogleNews:Mint"
    assert rows[1]["url"] == "https://news.google.com/a2"


def test_parse_google_news_rss_bad_xml_returns_empty():
    assert ingest_news.parse_google_news_rss(b"<rss><channel><item>", "TCS.NS") == []


def test_google_news_url_encodes_symbol():
    url = ingest_news.google_news_url("M&M.NS")
    assert "q=M%26M+share+price+when%3A7d" in url
    assert url.endswith("&hl=en-IN&gl=IN&ceid=IN:en")


def test_fetch_google_news_skips_index_and_survives_errors(monkeypatch):
    calls = []

    def fake_urlopen(req, timeout):
        calls.append(req.full_url)
        raise OSError("network down")

    monkeypatch.setattr(ingest_news, "urlopen", fake_urlopen)
    assert ingest_news.fetch_google_news(["^NSEI", "TCS.NS"], pause_s=0) == []
    assert len(calls) == 1 and "TCS" in calls[0]


def test_newsapi_network_error_never_logs_the_key(monkeypatch, caplog):
    import requests

    caplog.set_level(logging.WARNING)

    def boom(*args, **kwargs):
        raise requests.ConnectionError(
            "Max retries exceeded with url: /v2/everything?q=TCS+stock&apiKey=secret-news-123")

    monkeypatch.setattr("requests.get", boom)
    assert ingest_news.fetch_newsapi("TCS.NS", "secret-news-123") == []
    assert "ConnectionError" in caplog.text
    assert "secret-news-123" not in caplog.text


def test_run_ingest_news_keeps_each_article_source(monkeypatch):
    import pandas as pd

    captured = []
    et_row = {"ticker": "MARKET", "headline": "Markets close higher", "source": "EconomicTimes",
              "url": "https://economictimes.indiatimes.com/a", "published_at": "2026-12-01T10:00:00+00:00",
              "published_at_ist": "2026-12-01T15:30:00+05:30", "content": "c"}
    monkeypatch.setattr(ingest_news, "fetch_rss_news", lambda names: [et_row])
    monkeypatch.setattr(ingest_news, "fetch_google_news",
                        lambda names, **kw: ingest_news.parse_google_news_rss(GOOGLE_XML, "RELIANCE.NS"))
    monkeypatch.setattr(ingest_news, "fetch_yfinance_news", lambda ticker: [])
    monkeypatch.setattr(ingest_news, "NEWSAPI_KEY", "")
    monkeypatch.setattr(ingest_news, "upsert_delta_table", lambda df, path, key_cols: captured.append(df.copy()))
    ingest_news.run_ingest_news(tickers=["RELIANCE.NS"], run_id="r1")
    sources = sorted(pd.concat(captured)["source"])
    assert sources == ["EconomicTimes", "GoogleNews:Mint", "GoogleNews:The Economic Times"]


class _Reply(io.BytesIO):
    """A 200 answer (urlopen's result is used as a context manager)."""


@pytest.fixture
def google(monkeypatch):
    """Google News where `google.blocks` holds, per request, None (answers) or the headers of an HTTP 429."""
    state = SimpleNamespace(blocks=[], calls=[], slept=[])

    def fake_urlopen(req, timeout):
        state.calls.append(parse_qs(urlsplit(req.full_url).query)["q"][0].split()[0])
        headers = state.blocks.pop(0) if state.blocks else None
        if headers is not None:
            raise HTTPError(req.full_url, 429, "Too Many Requests", headers, None)
        return _Reply(GOOGLE_XML)

    monkeypatch.setattr(ingest_news, "urlopen", fake_urlopen)
    monkeypatch.setattr(ingest_news.time, "sleep", state.slept.append)
    monkeypatch.setattr(ingest_news.random, "shuffle", lambda names: None)
    return state


def test_fetch_google_news_waits_out_a_rate_limit_and_skips_nobody(google, caplog):
    google.blocks = [None, {}, {}, None, {}, None]
    rows = ingest_news.fetch_google_news(["TCS.NS", "INFY.NS", "ITC.NS"], pause_s=0)
    assert google.calls == ["TCS", "INFY", "INFY", "INFY", "ITC", "ITC"]
    assert {r["ticker"] for r in rows} == {"TCS.NS", "INFY.NS", "ITC.NS"} and len(rows) == 6
    assert google.slept == [45, 90, 45]  # doubles while blocked, starts over after an answer
    assert "skipping" not in caplog.text


def test_fetch_google_news_waits_as_long_as_google_asks(google):
    google.blocks = [{"Retry-After": "7"}, {"Retry-After": "0"}]
    assert len(ingest_news.fetch_google_news(["TCS.NS"], pause_s=0)) == 2
    assert google.slept == [7, 5]  # never a retry without a pause


def test_fetch_google_news_gives_up_after_the_longest_total_wait(google, caplog):
    google.blocks = [None] + [{}] * 50
    rows = ingest_news.fetch_google_news(["TCS.NS", "INFY.NS", "ITC.NS"], pause_s=0, max_wait_s=300)
    assert {r["ticker"] for r in rows} == {"TCS.NS"}  # what was fetched is kept
    assert google.slept == [45, 90]
    assert "skipping 2 tickers this run: INFY.NS, ITC.NS" in caplog.text


def test_fetch_google_news_shuffles_a_copy_of_the_tickers(google, monkeypatch):
    monkeypatch.setattr(ingest_news.random, "shuffle", lambda names: names.reverse())
    tickers = ["TCS.NS", "INFY.NS"]
    ingest_news.fetch_google_news(tickers, pause_s=0)
    assert google.calls == ["INFY", "TCS"] and tickers == ["TCS.NS", "INFY.NS"]


def test_an_article_fetched_for_two_tickers_is_kept_for_both(monkeypatch, tmp_path):
    """Google News returns the same story for TCS and INFY: each ticker's sentiment needs its row."""
    from config import spark_config
    from config.spark_config import read_delta_table

    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")  # tmp_path isn't visible to a Spark cluster

    def article(ticker):
        return {"ticker": ticker, "headline": "TCS and Infosys win deals", "source": "GoogleNews:Mint",
                "url": "https://news.google.com/shared", "published_at": "2026-12-01T10:00:00+00:00",
                "published_at_ist": "2026-12-01T15:30:00+05:30", "content": "c"}

    monkeypatch.setitem(ingest_news.TABLE_PATHS, "bronze_news", str(tmp_path / "news"))
    monkeypatch.setattr(ingest_news, "fetch_rss_news", lambda names: [])
    monkeypatch.setattr(ingest_news, "fetch_google_news", lambda names, **kw: [article("TCS.NS"), article("INFY.NS")])
    monkeypatch.setattr(ingest_news, "fetch_yfinance_news", lambda ticker: [])
    monkeypatch.setattr(ingest_news, "NEWSAPI_KEY", "")
    for run in ("r1", "r2"):  # the second run MERGEs into the table the first one created
        ingest_news.run_ingest_news(tickers=["TCS.NS", "INFY.NS"], run_id=run)
    stored = read_delta_table(str(tmp_path / "news"))
    assert sorted(stored["ticker"]) == ["INFY.NS", "TCS.NS"]
