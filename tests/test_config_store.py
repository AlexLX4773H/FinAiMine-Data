"""The config store (NEW_PLAN_06 Task 1): checked JSON files, atomic saves, ETags, history and seeding."""

import json
import logging
import re
from datetime import date

import pytest

from config import store


@pytest.fixture
def cfg(load_settings, tmp_path):
    load_settings({"CONFIG_STORE_PATH": str(tmp_path / "cfg")})
    return tmp_path / "cfg"


def _universe(stocks='', indices='', funds=''):
    return ('{"schema_version": 1, "stocks": [%s], "indices": [%s], "mutual_funds": [%s]}'
            % (stocks, indices, funds))


def test_store_path_defaults_to_config_store_in_the_repo(load_settings):
    s = load_settings({"CONFIG_STORE_PATH": None})
    assert s.CONFIG_STORE_PATH == s.BASE_DIR / "config_store"


def test_defaults_are_valid_and_seeded(cfg):
    assert set(store.ensure_seeded(env={})) == {"universe", "ingestion", "scoring"}
    u = store.load("universe")
    assert "RELIANCE.NS" in store.tracked_tickers(u) and "^NSEI" in store.tracked_tickers(u)
    assert len(u.mutual_funds) == 8
    assert store.ensure_seeded(env={}) == []          # never overwrites


def test_defaults_keep_todays_lists(cfg):
    store.ensure_seeded(env={})
    u = store.load("universe")
    assert len(u.stocks) == 62 and [i.ticker for i in u.indices] == ["^NSEI", "^NSEBANK", "^BSESN"]
    by_ticker = {s.ticker: s for s in u.stocks}
    for ticker in ("AUBANK.NS", "CANBK.NS", "IDFCFIRSTB.NS", "PNB.NS", "UNIONBANK.NS", "YESBANK.NS"):
        assert ticker in by_ticker and by_ticker[ticker].enabled and by_ticker[ticker].name
    assert store.tracked_schemes(u) == ["120716", "119551", "102885", "122639", "118989", "125497", "120503",
                                        "107578"]
    assert store.load("ingestion").backfill_years == 10


def test_seed_takes_tracked_values_from_env_once(cfg):
    store.ensure_seeded(env={"TRACKED_TICKERS": "tcs.ns, ^NSEI", "TRACKED_MF_SCHEMES": "120716"})
    u = store.load("universe")
    assert [s.ticker for s in u.stocks] == ["TCS.NS"]
    assert [i.ticker for i in u.indices] == ["^NSEI"]
    assert [m.scheme_code for m in u.mutual_funds] == ["120716"]


def test_seed_takes_the_google_news_switch_from_env(cfg):
    store.ensure_seeded(env={"GOOGLE_NEWS_RSS_ENABLED": "false"})
    assert store.load("ingestion").sources.news.google_news_rss is False


def test_env_values_are_ignored_after_seeding_with_a_warning(cfg, monkeypatch, caplog):
    store.ensure_seeded(env={})
    monkeypatch.setenv("TRACKED_TICKERS", "TCS.NS")
    with caplog.at_level(logging.WARNING, logger="config.store"):
        u = store.load("universe")
    assert len(u.stocks) == 62
    assert "TRACKED_TICKERS is set but ignored: this now comes from" in caplog.text


def test_ignored_env_warning_is_logged_once_per_process(cfg, monkeypatch, caplog):
    store.ensure_seeded(env={})
    monkeypatch.setenv("TRACKED_TICKERS", "TCS.NS")
    with caplog.at_level(logging.WARNING, logger="config.store"):
        store.load("universe")
        store.load("universe")
    assert caplog.text.count("TRACKED_TICKERS is set but ignored") == 1


def test_no_ignored_warning_right_after_seeding_took_the_value(cfg, monkeypatch, caplog):
    monkeypatch.setenv("GOOGLE_NEWS_RSS_ENABLED", "false")
    with caplog.at_level(logging.INFO, logger="config.store"):
        assert store.load("ingestion").sources.news.google_news_rss is False
    assert "Seeded ingestion.json" in caplog.text and "is set but ignored" not in caplog.text


def test_unknown_key_is_refused(cfg):
    store.ensure_seeded(env={})
    with pytest.raises(store.ConfigError) as err:
        store.validate_text("ingestion", '{"schema_version": 1, "backfil_years": 10}')
    assert any("backfil_years" in e["loc"] for e in err.value.errors)


@pytest.mark.parametrize("bad", ['"ticker": "TCS NS"', '"ticker": "^NSEI"'])  # a space; an index among stocks
def test_bad_stock_ticker_is_refused(cfg, bad):
    with pytest.raises(store.ConfigError) as err:
        store.validate_text("universe", _universe(stocks='{%s, "enabled": true}' % bad))
    assert err.value.errors[0]["loc"] == "stocks.0.ticker"


def test_stock_ticker_is_trimmed_and_upper_cased(cfg):
    u = store.validate_text("universe", _universe(stocks='{"ticker": " tcs.ns ", "enabled": true}'))
    assert u.stocks[0].ticker == "TCS.NS"


def test_duplicate_ticker_is_refused(cfg):
    with pytest.raises(store.ConfigError, match="TCS.NS"):
        store.validate_text("universe", _universe(stocks='{"ticker": "TCS.NS"}, {"ticker": "tcs.ns"}'))


def test_bad_scheme_code_is_refused(cfg):
    with pytest.raises(store.ConfigError):
        store.validate_text("universe", _universe(funds='{"scheme_code": "12AB"}'))


def test_scoring_needs_a_positive_weight(cfg):
    with pytest.raises(store.ConfigError):
        store.validate_text("scoring", '{"schema_version": 1, "active_profile": "a",'
                                       ' "profiles": {"a": {"weights": {"momentum": 0, "rsi": 0}}}}')


def test_scoring_active_profile_must_exist(cfg):
    with pytest.raises(store.ConfigError, match="active_profile"):
        store.validate_text("scoring", '{"schema_version": 1, "active_profile": "missing",'
                                       ' "profiles": {"a": {"weights": {"momentum": 1}}}}')


def test_newer_schema_version_is_refused(cfg):
    with pytest.raises(store.ConfigError, match="made by a newer FinAiMine"):
        store.validate_text("ingestion", '{"schema_version": 2}')


def test_file_over_512_kb_is_refused(cfg):
    big = _universe(stocks=", ".join('{"ticker": "T%d.NS", "name": "%s"}' % (i, "x" * 80) for i in range(5000)))
    assert len(big.encode()) > store.MAX_BYTES
    with pytest.raises(store.ConfigError, match="512 KB"):
        store.validate_text("universe", big)


def test_broken_json_names_line_and_column(cfg):
    with pytest.raises(store.ConfigError) as err:
        store.validate_text("scoring", '{\n  "schema_version": 1,\n  "profiles": {\n}')
    assert "line" in str(err.value) and "column" in str(err.value)


def test_load_of_a_broken_file_names_the_file(cfg):
    store.ensure_seeded(env={})
    (cfg / "ingestion.json").write_text('{"schema_version": 1,', encoding="utf-8")
    with pytest.raises(store.ConfigError, match=r"ingestion\.json line 1 column"):
        store.load("ingestion")


def test_load_seeds_a_missing_file(cfg):
    assert store.load("ingestion").backfill_years == 10
    assert (cfg / "ingestion.json").is_file()


def test_unknown_config_name_is_refused(cfg):
    with pytest.raises(ValueError):
        store.read_text("../secrets")


def test_stale_save_writes_nothing(cfg):
    store.ensure_seeded(env={})
    text, tag = store.read_text("ingestion")
    store.save_text("ingestion", text.replace('"backfill_years": 10', '"backfill_years": 15'), if_match=tag, who="ana")
    with pytest.raises(store.StaleError):
        store.save_text("ingestion", text, if_match=tag, who="ben")
    assert store.load("ingestion").backfill_years == 15


def test_invalid_save_writes_nothing(cfg):
    store.ensure_seeded(env={})
    text, tag = store.read_text("ingestion")
    with pytest.raises(store.ConfigError):
        store.save_text("ingestion", text.replace('"backfill_years": 10', '"backfill_years": 99'), if_match=tag,
                        who="ana")
    assert store.read_text("ingestion") == (text, tag)
    assert store.list_history("ingestion") == []


def test_etag_is_the_sha256_of_the_bytes(cfg):
    store.ensure_seeded(env={})
    text, tag = store.read_text("scoring")
    assert tag == store.etag_of((cfg / "scoring.json").read_bytes())
    assert re.fullmatch(r"[0-9a-f]{64}", tag)


def test_history_keeps_the_20_newest(cfg):
    store.ensure_seeded(env={})
    for days in range(1, 23):                      # 22 saves; overlap_days allows 0–30
        text, tag = store.read_text("ingestion")
        new = re.sub(r'"overlap_days": \d+', f'"overlap_days": {days}', text)
        store.save_text("ingestion", new, if_match=tag, who="ana")
    history = store.list_history("ingestion")
    assert len(history) == 20
    assert history[0].who == "ana"
    stamps = [e.version.split(".")[1] for e in history]        # microsecond stamps
    assert stamps == sorted(stamps, reverse=True)               # newest first


def test_history_holds_the_replaced_version_and_restores_it(cfg):
    store.ensure_seeded(env={})
    before, tag = store.read_text("ingestion")
    store.save_text("ingestion", before.replace('"backfill_years": 10', '"backfill_years": 15'), if_match=tag,
                    who="ana")
    [entry] = store.list_history("ingestion")
    assert store.read_history("ingestion", entry.version) == before
    store.restore("ingestion", entry.version, who="ben")
    assert store.load("ingestion").backfill_years == 10
    assert store.list_history("ingestion")[0].who == "restore-ben"


@pytest.mark.parametrize("version", ["../ingestion.json", "ingestion.json", "scoring.20261209T103000000000Z.ana.json",
                                     "ingestion.20261209T103000000000Z.ana.json/../../x"])
def test_read_history_refuses_anything_but_a_known_version(cfg, version):
    store.ensure_seeded(env={})
    with pytest.raises(ValueError):
        store.read_history("ingestion", version)


def test_save_leaves_no_temp_files(cfg):
    store.ensure_seeded(env={})
    text, tag = store.read_text("scoring")
    store.save_text("scoring", text, if_match=tag, who="ana")
    assert not list(cfg.glob("*.tmp*"))


def test_state_round_trip(cfg):
    st = store.load_state("prices")
    assert st.keys == {} and st.last_success is None
    st.keys["TCS.NS"] = store.KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))
    store.save_state("prices", st)
    assert store.load_state("prices").keys["TCS.NS"].last_date == date(2026, 12, 8)
    saved = json.loads((cfg / "state" / "prices.json").read_text(encoding="utf-8"))
    assert saved["keys"]["TCS.NS"] == {"covered_from": "2021-12-09", "last_date": "2026-12-08"}


def test_unknown_state_source_is_refused(cfg):
    with pytest.raises(ValueError):
        store.load_state("passwords")
