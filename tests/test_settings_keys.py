from pathlib import Path

from config import store

ROOT = Path(__file__).resolve().parents[1]


def test_alpha_vantage_key_removed(load_settings):
    s = load_settings({})
    assert not hasattr(s, "ALPHA_VANTAGE_KEY")
    assert "ALPHA_VANTAGE" not in (ROOT / ".env.example").read_text(encoding="utf-8")


def test_google_news_enabled_by_default(load_settings):
    load_settings({})
    assert store.load("ingestion").sources.news.google_news_rss is True


def test_google_news_off_in_env_is_taken_when_the_store_is_seeded(load_settings):
    load_settings({"GOOGLE_NEWS_RSS_ENABLED": "false"})
    assert store.load("ingestion").sources.news.google_news_rss is False


def test_api_keys_default_to_empty_until_provided(load_settings):
    s = load_settings({})
    assert (s.NEWSAPI_KEY, s.FMP_KEY, s.SEC_CONTACT_EMAIL) == ("", "", "")
    s = load_settings({"NEWSAPI_KEY": "k1", "FMP_KEY": "k2", "SEC_CONTACT_EMAIL": "someone@example.com"})
    assert (s.NEWSAPI_KEY, s.FMP_KEY, s.SEC_CONTACT_EMAIL) == ("k1", "k2", "someone@example.com")
