import logging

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
                        lambda names: ingest_news.parse_google_news_rss(GOOGLE_XML, "RELIANCE.NS"))
    monkeypatch.setattr(ingest_news, "fetch_yfinance_news", lambda ticker: [])
    monkeypatch.setattr(ingest_news, "GOOGLE_NEWS_RSS_ENABLED", True)
    monkeypatch.setattr(ingest_news, "NEWSAPI_KEY", "")
    monkeypatch.setattr(ingest_news, "upsert_delta_table", lambda df, path, key_cols: captured.append(df.copy()))
    ingest_news.run_ingest_news(tickers=["RELIANCE.NS"], run_id="r1")
    sources = sorted(pd.concat(captured)["source"])
    assert sources == ["EconomicTimes", "GoogleNews:Mint", "GoogleNews:The Economic Times"]


def test_fetch_google_news_stops_after_rate_limit(monkeypatch, caplog):
    from urllib.error import HTTPError

    calls = []

    def fake_urlopen(req, timeout):
        calls.append(req.full_url)
        raise HTTPError(req.full_url, 429, "Too Many Requests", {}, None)

    caplog.set_level(logging.WARNING)
    monkeypatch.setattr(ingest_news, "urlopen", fake_urlopen)
    assert ingest_news.fetch_google_news(["TCS.NS", "INFY.NS", "ITC.NS"], pause_s=0) == []
    assert len(calls) == 1
    assert "skipping the remaining 2 tickers" in caplog.text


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
    monkeypatch.setattr(ingest_news, "fetch_google_news", lambda names: [article("TCS.NS"), article("INFY.NS")])
    monkeypatch.setattr(ingest_news, "fetch_yfinance_news", lambda ticker: [])
    monkeypatch.setattr(ingest_news, "GOOGLE_NEWS_RSS_ENABLED", True)
    monkeypatch.setattr(ingest_news, "NEWSAPI_KEY", "")
    for run in ("r1", "r2"):  # the second run MERGEs into the table the first one created
        ingest_news.run_ingest_news(tickers=["TCS.NS", "INFY.NS"], run_id=run)
    stored = read_delta_table(str(tmp_path / "news"))
    assert sorted(stored["ticker"]) == ["INFY.NS", "TCS.NS"]
