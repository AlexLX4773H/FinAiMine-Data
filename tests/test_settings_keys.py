from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_alpha_vantage_key_removed(load_settings):
    s = load_settings({})
    assert not hasattr(s, "ALPHA_VANTAGE_KEY")
    assert "ALPHA_VANTAGE" not in (ROOT / ".env.example").read_text(encoding="utf-8")


def test_google_news_enabled_by_default(load_settings):
    assert load_settings({}).GOOGLE_NEWS_RSS_ENABLED is True


def test_google_news_can_be_turned_off(load_settings):
    assert load_settings({"GOOGLE_NEWS_RSS_ENABLED": "false"}).GOOGLE_NEWS_RSS_ENABLED is False


def test_api_keys_default_to_empty_until_provided(load_settings):
    s = load_settings({})
    assert (s.NEWSAPI_KEY, s.FMP_KEY) == ("", "")
    s = load_settings({"NEWSAPI_KEY": "k1", "FMP_KEY": "k2"})
    assert (s.NEWSAPI_KEY, s.FMP_KEY) == ("k1", "k2")
