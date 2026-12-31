"""Tests for SEC EDGAR client and US financial results ingestion."""

import copy
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from config import settings, store
from config.markets import US
from config.spark_config import read_delta_table, upsert_delta_table
from etl import ingest_sec_filings as sec_ingest
from etl import nse_filings_store
from etl.ingest_sec_filings import parse_results, run_ingest_sec_filings
from etl.nse_filings_store import RESULTS_KEYS, make_filing_id, results_frame
from etl.sec_client import (
    SecCircuitOpen,
    SecClient,
    SecDisallowedUrl,
    SecInvalidResponse,
    SecNotFound,
    SecTransientError,
    validate_sec_url,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "sec"


def _load_fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _temp_paths(tmp_path: Path) -> dict[str, str]:
    return {
        "bronze_shareholding": str(tmp_path / "wh/us_bronze/shareholding"),
        "silver_shareholding": str(tmp_path / "wh/us_silver/shareholding"),
        "bronze_financial_results": str(tmp_path / "wh/us_bronze/financial_results"),
        "silver_financial_results": str(tmp_path / "wh/us_silver/financial_results"),
        "bronze_company_profile": str(tmp_path / "wh/us_bronze/company_profile"),
        "silver_company_profile": str(tmp_path / "wh/us_silver/company_profile"),
    }


def _use_us_market(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stocks: list[dict[str, Any]]) -> dict[str, str]:
    monkeypatch.setattr(settings, "MARKET", "US")
    monkeypatch.setattr(settings, "MARKET_PROFILE", US)
    monkeypatch.setattr(settings, "CURRENCY", "USD")
    monkeypatch.setattr(settings, "SEC_CONTACT_EMAIL", "someone@example.com")
    paths = _temp_paths(tmp_path)
    monkeypatch.setattr(settings, "TABLE_PATHS", paths)
    store.ensure_seeded(market=US)
    text, tag = store.read_text("universe", market=US)
    data = json.loads(text)
    data["stocks"] = stocks
    data["indices"] = [{"ticker": "^GSPC", "enabled": True, "name": "S&P 500"}]
    store.save_text("universe", json.dumps(data, indent=2), if_match=tag, who="test", market=US)
    return paths


class _FakeResp:
    def __init__(self, status_code: int, payload: Any = None, *, content: bytes | None = None,
                 headers: dict[str, str] | None = None) -> None:
        self.status_code = status_code
        if content is not None:
            self.content = content
        elif payload is None:
            self.content = b""
        else:
            self.content = json.dumps(payload).encode("utf-8")
        self.headers = headers or {}


class _FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _RoutingSession:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def get(self, url: str, headers=None, timeout=None, allow_redirects=True):
        call = {
            "url": url,
            "headers": dict(headers or {}),
            "timeout": timeout,
            "allow_redirects": allow_redirects,
        }
        self.calls.append(call)
        return self._handler(call)

    def close(self) -> None:
        self.closed = True


def _make_client(handler, *, email: str = "someone@example.com", max_retries: int = 2,
                 clock: _FakeClock | None = None) -> tuple[SecClient, _RoutingSession, _FakeClock]:
    clk = clock or _FakeClock()
    sess = _RoutingSession(handler)
    client = SecClient(
        contact_email=email,
        session=sess,
        max_retries=max_retries,
        sleep=clk.sleep,
        monotonic=clk.monotonic,
    )
    return client, sess, clk


def _row(df: pd.DataFrame, *, ticker: str, period_end: str, period_type: str) -> pd.Series:
    matches = df[
        (df["ticker"] == ticker)
        & (df["period_end"] == period_end)
        & (df["period_type"] == period_type)
    ]
    assert len(matches) == 1, f"Expected 1 row for {(ticker, period_end, period_type)}, got {len(matches)}"
    return matches.iloc[0]


# --------------------------------------------------------------------------- parse_results expected values

def test_parse_results_aapl_expected_values():
    df = parse_results(_load_fixture("AAPL-facts.json"), "AAPL")

    # Nine months to 2026-06-27 is NOT stored as a row.
    assert not ((df["period_end"] == "2026-06-27") & (df["period_start"] == "2025-09-28")).any()

    fy = _row(df, ticker="AAPL", period_end="2026-09-26", period_type="year")
    assert fy["revenue"] == 478834000000
    assert fy["total_income"] == 478834000000
    assert fy["profit"] == 132175000000
    assert fy["owners_profit"] == 132175000000
    assert fy["published_at"] == "2026-11-03"
    assert fy["revision"] == "10-K"
    assert fy["source"] == "SEC"
    assert bool(fy["consolidated"]) is True
    assert fy["source_url"] == "https://www.sec.gov/Archives/edgar/data/320193/000032019326000026/"

    q4 = _row(df, ticker="AAPL", period_end="2026-09-26", period_type="quarter")
    assert q4["period_start"] == "2026-06-28"
    assert q4["revenue"] == 114477000000
    assert q4["total_income"] == 114477000000
    assert q4["profit"] == 30711000000
    assert q4["owners_profit"] == 30711000000
    assert q4["published_at"] == "2026-11-03"
    assert q4["revision"] == "derived"
    assert q4["source"] == "SEC"

    q3_25 = _row(df, ticker="AAPL", period_end="2025-06-28", period_type="quarter")
    assert q3_25["revenue"] == 94036000000
    assert q3_25["profit"] == 23434000000
    assert q3_25["published_at"] == "2025-08-01"
    assert q3_25["revision"] == "10-Q"


def test_parse_results_googl_derived_q4():
    facts = _load_fixture("GOOGL-facts.json")
    for ticker in ("GOOGL", "GOOG"):
        df = parse_results(facts, ticker)
        q4 = _row(df, ticker=ticker, period_end="2025-12-31", period_type="quarter")
        assert q4["revenue"] == 113829000000
        assert q4["profit"] == 34455000000
        assert q4["published_at"] == "2026-02-05"
        assert q4["revision"] == "derived"


def test_parse_results_jpm_ignores_proxy_and_subtracts_like_for_like():
    df = parse_results(_load_fixture("JPM-facts.json"), "JPM")

    fy = _row(df, ticker="JPM", period_end="2025-12-31", period_type="year")
    assert fy["revenue"] == 182447000000
    assert fy["profit"] == 57048000000  # DEF 14A rounded 57000000000 must be ignored
    assert fy["published_at"] == "2026-02-13"
    # The folder is JPMorgan's; the accession number starts with its filing agent's number.
    assert fy["source_url"] == "https://www.sec.gov/Archives/edgar/data/19617/000162828026008131/"

    q4 = _row(df, ticker="JPM", period_end="2025-12-31", period_type="quarter")
    assert q4["revenue"] == 45798000000
    assert q4["profit"] == 13025000000
    assert q4["published_at"] == "2026-02-13"
    assert q4["revision"] == "derived"


def test_parse_results_wmt_prefers_revenues_tag():
    df = parse_results(_load_fixture("WMT-facts.json"), "WMT")
    q = _row(df, ticker="WMT", period_end="2026-10-31", period_type="quarter")
    assert q["revenue"] == 188835000000
    assert q["profit"] == 4945000000
    assert q["published_at"] == "2026-11-30"


def test_parse_results_derived_q4_absent_when_year_or_nine_months_missing():
    # Only year present -> no derived Q4.
    facts_year_only = {
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            {
                                "start": "2025-01-01", "end": "2025-12-31", "val": 1000,
                                "form": "10-K", "filed": "2026-02-01", "accn": "0000000001-26-000001",
                            }
                        ]
                    }
                }
            }
        }
    }
    df_y = parse_results(facts_year_only, "TST")
    assert list(df_y["period_type"]) == ["year"]

    # Only nine months present -> neither 9M nor derived Q4 stored.
    facts_nm_only = {
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            {
                                "start": "2025-01-01", "end": "2025-09-30", "val": 700,
                                "form": "10-Q", "filed": "2025-11-01", "accn": "0000000001-25-000003",
                            }
                        ]
                    }
                }
            }
        }
    }
    df_nm = parse_results(facts_nm_only, "TST")
    assert df_nm.empty


def test_parse_results_missing_revenue_is_null_and_zero_profit_stays_zero():
    facts = {
        "facts": {
            "us-gaap": {
                "SomeUnrelatedTag": {
                    "units": {
                        "USD": [
                            {
                                "start": "2025-01-01", "end": "2025-03-31", "val": 999,
                                "form": "10-Q", "filed": "2025-05-01", "accn": "0000000001-25-000001",
                            }
                        ]
                    }
                },
                "NetIncomeLoss": {
                    "units": {
                        "USD": [
                            {
                                "start": "2025-01-01", "end": "2025-03-31", "val": 0,
                                "form": "10-Q", "filed": "2025-05-01", "accn": "0000000001-25-000001",
                            }
                        ]
                    }
                },
            }
        }
    }
    df = parse_results(facts, "ZERO")
    row = _row(df, ticker="ZERO", period_end="2025-03-31", period_type="quarter")
    assert pd.isna(row["revenue"])
    assert pd.isna(row["total_income"])
    assert row["profit"] == 0.0
    assert row["owners_profit"] == 0.0
    assert row["coverage"] == "partial"


def test_parse_results_restatement_replaces_row_and_keeps_first_published_date():
    facts_v1 = {
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            {
                                "start": "2025-01-01", "end": "2025-12-31", "val": 1000,
                                "form": "10-K", "filed": "2026-02-01", "accn": "0000000001-26-000001",
                            }
                        ]
                    }
                }
            }
        }
    }
    facts_v2 = copy.deepcopy(facts_v1)
    facts_v2["facts"]["us-gaap"]["Revenues"]["units"]["USD"].extend([
        {
            "start": "2025-01-01", "end": "2025-12-31", "val": 1050,
            "form": "10-K/A", "filed": "2026-03-15", "accn": "0000000001-26-000009",
        },
        {
            "start": "2025-01-01", "end": "2025-12-31", "val": 9999,
            "form": "DEF 14A", "filed": "2026-04-20", "accn": "0000000001-26-000020",
        },
        {
            "start": "2025-01-01", "end": "2025-12-31", "val": 8888,
            "form": "8-K", "filed": "2026-05-01", "accn": "0000000001-26-000030",
        },
    ])
    df1 = parse_results(facts_v1, "RST")
    df2 = parse_results(facts_v2, "RST")
    assert df1.iloc[0]["filing_id"] == df2.iloc[0]["filing_id"]
    assert df2.iloc[0]["revenue"] == 1050
    assert df2.iloc[0]["published_at"] == "2026-02-01"
    assert df2.iloc[0]["revision"] == "10-K/A"


def _usd_facts(entries: list[tuple], tag: str = "Revenues") -> dict[str, Any]:
    return {"cik": 1, "facts": {"us-gaap": {tag: {"units": {"USD": [
        {"start": start, "end": end, "val": val, "form": form, "filed": filed, "accn": f"0000000001-{filed[2:4]}-{n:06d}"}
        for n, (start, end, val, form, filed) in enumerate(entries, start=1)
    ]}}}}}


def test_derived_q4_uses_figures_as_first_reported():
    first = [
        ("2025-01-01", "2025-09-30", 700, "10-Q", "2025-11-01"),
        ("2025-01-01", "2025-12-31", 1000, "10-K", "2026-02-01"),
    ]
    nine_months_restated = ("2025-01-01", "2025-09-30", 400, "10-Q", "2026-11-01")
    year_restated = ("2025-01-01", "2025-12-31", 600, "10-K", "2027-02-01")
    # Restating only one of the two must not mix old and new figures.
    for extra in ([], [nine_months_restated], [year_restated], [nine_months_restated, year_restated]):
        q4 = _row(parse_results(_usd_facts(first + extra), "RST"), ticker="RST", period_end="2025-12-31",
                  period_type="quarter")
        assert q4["revenue"] == 300, extra
        assert q4["published_at"] == "2026-02-01"

    # Nine months known only from a later filing can't be matched to the year as first reported.
    df = parse_results(_usd_facts([first[1], nine_months_restated]), "RST")
    assert list(df["period_type"]) == ["year"]


def test_two_start_dates_for_one_period_give_one_row():
    # Berkshire's 10-Q for September 2013 has a start date two days early; the 10-K has the right one.
    df = parse_results(_usd_facts([
        ("2013-06-29", "2013-09-30", 46541, "10-Q", "2013-11-01"),
        ("2013-07-01", "2013-09-30", 46541, "10-K", "2014-03-03"),
    ]), "BRK-B")
    q = _row(df, ticker="BRK-B", period_end="2013-09-30", period_type="quarter")
    assert q["period_start"] == "2013-07-01"
    assert q["published_at"] == "2013-11-01"


def test_main_lets_a_pipeline_continue_when_the_sec_refuses(monkeypatch, caplog):
    def refuse(**_kwargs):
        raise SecCircuitOpen("SEC returned HTTP 403; stopping SEC requests for this run")

    monkeypatch.setattr(sec_ingest, "run_ingest_sec_filings", refuse)
    sec_ingest.main([])
    assert "HTTP 403" in caplog.text


def test_parse_results_accepts_transition_forms():
    facts = {
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            {
                                "start": "2025-01-01", "end": "2025-12-31", "val": 500,
                                "form": "10-KT", "filed": "2026-02-10", "accn": "0000000001-26-000002",
                            },
                            {
                                "start": "2026-01-01", "end": "2026-03-31", "val": 120,
                                "form": "10-QT/A", "filed": "2026-05-10", "accn": "0000000001-26-000005",
                            },
                        ]
                    }
                }
            }
        }
    }
    df = parse_results(facts, "TRN")
    assert _row(df, ticker="TRN", period_end="2025-12-31", period_type="year")["revision"] == "10-KT"
    assert _row(df, ticker="TRN", period_end="2026-03-31", period_type="quarter")["revision"] == "10-QT/A"


# --------------------------------------------------------------------------- SecClient security & pacing

def test_sec_client_user_agent_hosts_and_no_redirects(caplog):
    email = "someone@example.com"
    client, sess, _ = _make_client(lambda _: _FakeResp(200, {"ok": True}), email=email)

    with caplog.at_level(logging.DEBUG):
        assert client.get_json("https://data.sec.gov/submissions/CIK0000320193.json") == {"ok": True}
        assert client.get_json("https://www.sec.gov/files/company_tickers.json") == {"ok": True}

    assert len(sess.calls) == 2
    for call in sess.calls:
        assert call["headers"]["User-Agent"] == f"FinAiMine {email}"
        assert call["allow_redirects"] is False
        assert call["timeout"] is not None and call["timeout"] > 0

    for bad_url in (
        "http://data.sec.gov/submissions/CIK0000320193.json",
        "https://evil.example/data.json",
        "https://data.sec.gov.evil.example/data.json",
        "https://user:pass@data.sec.gov/submissions/CIK0000320193.json",
    ):
        with pytest.raises(SecDisallowedUrl):
            validate_sec_url(bad_url)
        with pytest.raises(SecDisallowedUrl):
            client.get_json(bad_url)
    assert len(sess.calls) == 2  # disallowed URLs never reach session.get

    # Redirects are never followed.
    r_client, r_sess, _ = _make_client(
        lambda _: _FakeResp(302, headers={"Location": "https://other.example/leak"}),
        email=email,
    )
    with pytest.raises(SecDisallowedUrl) as exc_info:
        r_client.get_json("https://www.sec.gov/files/company_tickers.json")
    assert len(r_sess.calls) == 1
    assert r_sess.calls[0]["allow_redirects"] is False
    assert email not in str(exc_info.value)
    assert email not in caplog.text


def test_sec_client_user_agent_without_email():
    client, sess, _ = _make_client(lambda _: _FakeResp(200, {"ok": True}), email="")
    client.get_json("https://data.sec.gov/submissions/CIK0000320193.json")
    assert sess.calls[0]["headers"]["User-Agent"] == "FinAiMine"


def test_sec_client_rate_limit_at_most_five_per_second():
    clock = _FakeClock(start=10.0)
    client, _, _ = _make_client(lambda _: _FakeResp(200, {"ok": True}), clock=clock)
    for _ in range(6):
        client.get_json("https://data.sec.gov/submissions/CIK0000320193.json")
    elapsed = clock.now - 10.0
    assert elapsed >= 1.0 - 1e-9  # 5 intervals of >= 0.2s for 6 requests
    assert len(clock.sleeps) == 5


def test_sec_client_retries_5xx_only_and_never_403_or_429(caplog):
    email = "someone@example.com"

    # 503 then 200 -> retried and succeeds.
    seq = iter([_FakeResp(503), _FakeResp(200, {"ok": True})])
    c5, s5, _ = _make_client(lambda _: next(seq), email=email, max_retries=2)
    assert c5.get_json("https://data.sec.gov/a.json") == {"ok": True}
    assert len(s5.calls) == 2

    # Timeout/connection error -> NOT retried.
    def raise_timeout(_):
        raise TimeoutError(f"boom {email}")

    ct, st, _ = _make_client(raise_timeout, email=email, max_retries=2)
    with pytest.raises(SecTransientError) as exc_t:
        ct.get_json("https://data.sec.gov/a.json")
    assert len(st.calls) == 1
    assert email not in str(exc_t.value)

    # 403 and 429 -> NOT retried, circuit opens immediately.
    for status in (403, 429):
        with caplog.at_level(logging.DEBUG):
            cb, sb, _ = _make_client(lambda _, s=status: _FakeResp(s), email=email, max_retries=2)
            with pytest.raises(SecCircuitOpen) as exc_c:
                cb.get_json("https://data.sec.gov/a.json")
            assert len(sb.calls) == 1
            assert email not in str(exc_c.value)
            with pytest.raises(SecCircuitOpen):
                cb.get_json("https://data.sec.gov/b.json")
            assert len(sb.calls) == 1
            assert email not in caplog.text


# --------------------------------------------------------------------------- run_ingest_sec_filings

def test_run_ingest_raises_when_market_is_not_us(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "MARKET", "IN")
    paths = _temp_paths(tmp_path)
    called = False

    def handler(_):
        nonlocal called
        called = True
        return _FakeResp(200, {})

    client, _, _ = _make_client(handler)
    with pytest.raises(ValueError, match="MARKET=US"):
        run_ingest_sec_filings(tickers=["AAPL"], client=client, table_paths=paths)
    assert called is False
    assert not Path(paths["bronze_financial_results"]).exists()


def test_run_ingest_disabled_in_config_does_nothing(monkeypatch, tmp_path):
    paths = _use_us_market(monkeypatch, tmp_path, [{"ticker": "AAPL", "enabled": True, "cik": "0000320193"}])
    text, tag = store.read_text("ingestion", market=US)
    cfg = json.loads(text)
    cfg["sources"]["sec_filings"]["enabled"] = False
    store.save_text("ingestion", json.dumps(cfg, indent=2), if_match=tag, who="test", market=US)

    client, sess, _ = _make_client(lambda _: _FakeResp(200, {}))
    df = run_ingest_sec_filings(client=client, table_paths=paths)
    assert df.empty
    assert sess.calls == []


def test_share_classes_use_one_download_and_skip_when_unchanged(monkeypatch, tmp_path):
    paths = _use_us_market(
        monkeypatch,
        tmp_path,
        [
            {"ticker": "GOOG", "enabled": True, "cik": "0001652044"},
            {"ticker": "GOOGL", "enabled": True, "cik": "0001652044"},
        ],
    )
    subs = _load_fixture("GOOGL-subs.json")
    facts = _load_fixture("GOOGL-facts.json")
    # Put the newest accession (0001652044-26-000084) in the facts fixture so run 2 can skip.
    subs_skip = copy.deepcopy(subs)
    subs_skip["filings"]["recent"]["accessionNumber"] = ["0001652044-26-000018"]
    subs_skip["filings"]["recent"]["filingDate"] = ["2026-02-05"]
    subs_skip["filings"]["recent"]["reportDate"] = ["2025-12-31"]
    subs_skip["filings"]["recent"]["form"] = ["10-K"]

    def handler(call):
        if "/submissions/" in call["url"]:
            return _FakeResp(200, subs_skip)
        if "/companyfacts/" in call["url"]:
            return _FakeResp(200, facts)
        return _FakeResp(404)

    client, sess, _ = _make_client(handler)
    run_ingest_sec_filings(client=client, table_paths=paths)

    sub_calls = [c for c in sess.calls if "/submissions/" in c["url"]]
    fact_calls = [c for c in sess.calls if "/companyfacts/" in c["url"]]
    assert len(sub_calls) == 1
    assert len(fact_calls) == 1

    silver = read_delta_table(paths["silver_financial_results"])
    for ticker in ("GOOG", "GOOGL"):
        q4 = _row(silver, ticker=ticker, period_end="2025-12-31", period_type="quarter")
        assert q4["revenue"] == 113829000000
        assert q4["profit"] == 34455000000
        assert q4["published_at"] == "2026-02-05"

    # Second run: submissions is read once, large companyfacts download is skipped.
    sess.calls.clear()
    run_ingest_sec_filings(client=client, table_paths=paths)
    assert len([c for c in sess.calls if "/submissions/" in c["url"]]) == 1
    assert len([c for c in sess.calls if "/companyfacts/" in c["url"]]) == 0


def test_missing_newest_filing_recorded_and_retried_after_7_days(monkeypatch, tmp_path):
    paths = _use_us_market(
        monkeypatch,
        tmp_path,
        [{"ticker": "XOM", "enabled": True, "cik": "0000034088"}],
    )
    subs = _load_fixture("XOM-subs.json")
    subs["tickers"] = ["XOM"]  # keep ticker listed so we exercise missing-in-facts path
    facts = _load_fixture("XOM-facts.json")

    def handler(call):
        if "/submissions/" in call["url"]:
            return _FakeResp(200, subs)
        if "/companyfacts/" in call["url"]:
            return _FakeResp(200, facts)
        return _FakeResp(404)

    t0 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    client, sess, _ = _make_client(handler)
    run_ingest_sec_filings(client=client, table_paths=paths, now=t0)

    bronze = read_delta_table(paths["bronze_financial_results"])
    silver = read_delta_table(paths["silver_financial_results"])
    missing = bronze[bronze["coverage"] == "missing"]
    assert len(missing) == 1
    assert "000003408826000093" in missing.iloc[0]["source_url"]
    assert (silver["coverage"] == "missing").sum() == 0

    # Day 3: still within 7 days -> skips companyfacts download.
    sess.calls.clear()
    run_ingest_sec_filings(client=client, table_paths=paths, now=t0 + timedelta(days=3))
    assert len([c for c in sess.calls if "/submissions/" in c["url"]]) == 1
    assert len([c for c in sess.calls if "/companyfacts/" in c["url"]]) == 0

    # Day 8: past 7 days -> retries companyfacts download.
    sess.calls.clear()
    run_ingest_sec_filings(client=client, table_paths=paths, now=t0 + timedelta(days=8))
    assert len([c for c in sess.calls if "/submissions/" in c["url"]]) == 1
    assert len([c for c in sess.calls if "/companyfacts/" in c["url"]]) == 1


def test_moved_cik_warns_and_keeps_stored_rows(monkeypatch, tmp_path, caplog):
    paths = _use_us_market(
        monkeypatch,
        tmp_path,
        [{"ticker": "XOM", "enabled": True, "cik": "0000034088"}],
    )
    existing = results_frame([{
        "ticker": "XOM",
        "filing_id": make_filing_id("SEC", "XOM", "2026-03-31", "quarter", None, None),
        "published_at": "2026-05-04",
        "revision": "10-Q",
        "source": "SEC",
        "source_url": "https://www.sec.gov/Archives/edgar/data/34088/000003408826000067/",
        "_run_id": "old",
        "_ingested_at": "2026-05-05T00:00:00+00:00",
        "period_start": "2026-01-01",
        "period_end": "2026-03-31",
        "period_type": "quarter",
        "consolidated": True,
        "revenue": 85138000000.0,
        "other_income": None,
        "total_income": 85138000000.0,
        "profit": 4183000000.0,
        "owners_profit": 4183000000.0,
        "basic_eps": None,
        "equity": None,
        "owners_equity": None,
        "paid_up_capital": None,
        "face_value": None,
        "current_borrowings": None,
        "noncurrent_borrowings": None,
        "total_debt": None,
        "coverage": "complete",
    }])
    upsert_delta_table(existing, paths["bronze_financial_results"], RESULTS_KEYS)
    upsert_delta_table(existing, paths["silver_financial_results"], RESULTS_KEYS)

    subs_empty_tickers = _load_fixture("XOM-subs.json")  # real file has tickers: []
    assert subs_empty_tickers["tickers"] == []

    def handler(call):
        if "/submissions/" in call["url"]:
            return _FakeResp(200, subs_empty_tickers)
        pytest.fail(f"Should not fetch {call['url']} when ticker is absent from submissions")

    client, _, _ = _make_client(handler)
    with caplog.at_level(logging.WARNING):
        run_ingest_sec_filings(client=client, table_paths=paths)

    assert "XOM" in caplog.text
    assert "0000034088" in caplog.text
    silver = read_delta_table(paths["silver_financial_results"])
    assert len(silver) == 1
    assert silver.iloc[0]["revenue"] == 85138000000.0


def test_missing_cik_without_email_logs_single_line_and_with_email_looks_up_once(monkeypatch, tmp_path, caplog):
    paths = _use_us_market(
        monkeypatch,
        tmp_path,
        [
            {"ticker": "AAPL", "enabled": True},
            {"ticker": "WMT", "enabled": True},
        ],
    )
    universe_before, _ = store.read_text("universe", market=US)

    # Without email: single log line naming SEC_CONTACT_EMAIL, zero HTTP requests.
    monkeypatch.setattr(settings, "SEC_CONTACT_EMAIL", "")
    client_no_email, sess_no_email, _ = _make_client(lambda _: _FakeResp(200, {}), email="")
    with caplog.at_level(logging.WARNING):
        run_ingest_sec_filings(client=client_no_email, table_paths=paths)
    email_lines = [r.getMessage() for r in caplog.records if "SEC_CONTACT_EMAIL" in r.getMessage()]
    assert len(email_lines) == 1
    assert "AAPL" in email_lines[0] and "WMT" in email_lines[0]
    assert sess_no_email.calls == []

    # With email: company_tickers.json fetched once, never written back to config store.
    monkeypatch.setattr(settings, "SEC_CONTACT_EMAIL", "someone@example.com")
    aapl_subs = _load_fixture("AAPL-subs.json")
    aapl_facts = _load_fixture("AAPL-facts.json")
    wmt_subs = _load_fixture("WMT-subs.json")
    wmt_facts = _load_fixture("WMT-facts.json")
    tickers_json = {
        "0": {"cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc."},
        "1": {"cik_str": 104169, "ticker": "WMT", "title": "Walmart Inc."},
    }

    def handler(call):
        url = call["url"]
        if url == sec_ingest.COMPANY_TICKERS_URL:
            return _FakeResp(200, tickers_json)
        if "CIK0000320193" in url:
            return _FakeResp(200, aapl_subs if "/submissions/" in url else aapl_facts)
        if "CIK0000104169" in url:
            return _FakeResp(200, wmt_subs if "/submissions/" in url else wmt_facts)
        return _FakeResp(404)

    client, sess, _ = _make_client(handler, email="someone@example.com")
    run_ingest_sec_filings(client=client, table_paths=paths)
    assert len([c for c in sess.calls if c["url"] == sec_ingest.COMPANY_TICKERS_URL]) == 1

    silver = read_delta_table(paths["silver_financial_results"])
    assert "AAPL" in set(silver["ticker"])
    assert "WMT" in set(silver["ticker"])

    universe_after, _ = store.read_text("universe", market=US)
    assert universe_after == universe_before


def test_one_broken_company_does_not_stop_others(monkeypatch, tmp_path):
    paths = _use_us_market(
        monkeypatch,
        tmp_path,
        [
            {"ticker": "AAPL", "enabled": True, "cik": "0000320193"},
            {"ticker": "WMT", "enabled": True, "cik": "0000104169"},
        ],
    )
    wmt_subs = _load_fixture("WMT-subs.json")
    wmt_facts = _load_fixture("WMT-facts.json")

    def handler(call):
        if "CIK0000320193" in call["url"]:
            return _FakeResp(404)
        if "CIK0000104169" in call["url"]:
            return _FakeResp(200, wmt_subs if "/submissions/" in call["url"] else wmt_facts)
        return _FakeResp(404)

    client, _, _ = _make_client(handler)
    run_ingest_sec_filings(client=client, table_paths=paths)
    silver = read_delta_table(paths["silver_financial_results"])
    assert set(silver["ticker"]) == {"WMT"}


def test_429_stops_run_flushes_parsed_rows_and_records_failure(monkeypatch, tmp_path, caplog):
    email = "someone@example.com"
    paths = _use_us_market(
        monkeypatch,
        tmp_path,
        [
            {"ticker": "AAPL", "enabled": True, "cik": "0000320193"},
            {"ticker": "JPM", "enabled": True, "cik": "0000019617"},
            {"ticker": "WMT", "enabled": True, "cik": "0000104169"},
        ],
    )
    aapl_subs = _load_fixture("AAPL-subs.json")
    aapl_facts = _load_fixture("AAPL-facts.json")

    def handler(call):
        if "CIK0000320193" in call["url"]:
            return _FakeResp(200, aapl_subs if "/submissions/" in call["url"] else aapl_facts)
        if "CIK0000019617" in call["url"]:
            return _FakeResp(429)
        pytest.fail("Should stop SEC requests immediately after 429")

    client, sess, _ = _make_client(handler, email=email)
    with caplog.at_level(logging.DEBUG):
        with pytest.raises(SecCircuitOpen):
            run_ingest_sec_filings(client=client, table_paths=paths)

    assert len([c for c in sess.calls if "CIK0000019617" in c["url"]]) == 1
    assert len([c for c in sess.calls if "CIK0000104169" in c["url"]]) == 0

    # Rows parsed before 429 are still written!
    silver = read_delta_table(paths["silver_financial_results"])
    assert "AAPL" in set(silver["ticker"])

    state = store.load_state("sec_filings", market=US)
    assert state.last_attempt is not None
    assert state.last_attempt.status == "failed"
    assert email not in (state.last_attempt.error or "")
    assert email not in caplog.text


def test_403_keeps_stored_rows_and_stops_requests(monkeypatch, tmp_path):
    paths = _use_us_market(
        monkeypatch,
        tmp_path,
        [
            {"ticker": "AAPL", "enabled": True, "cik": "0000320193"},
            {"ticker": "WMT", "enabled": True, "cik": "0000104169"},
        ],
    )
    existing = parse_results(_load_fixture("WMT-facts.json"), "WMT")
    upsert_delta_table(existing, paths["bronze_financial_results"], RESULTS_KEYS)
    upsert_delta_table(existing, paths["silver_financial_results"], RESULTS_KEYS)

    def handler(call):
        if "CIK0000320193" in call["url"]:
            return _FakeResp(403)
        pytest.fail("Should stop SEC requests immediately after 403")

    client, sess, _ = _make_client(handler)
    with pytest.raises(SecCircuitOpen):
        run_ingest_sec_filings(client=client, table_paths=paths)
    assert len(sess.calls) == 1

    silver = read_delta_table(paths["silver_financial_results"])
    assert set(silver["ticker"]) == {"WMT"}
    assert store.load_state("sec_filings", market=US).last_attempt.status == "failed"


# --------------------------------------------------------------------------- found by the independent review

def _apple_run(monkeypatch, tmp_path, *, answers=None, extra=()):
    """AAPL's fixtures behind a fake SEC. ``answers`` replaces an answer by a part of its address."""
    stocks = [{"ticker": "AAPL", "enabled": True, "cik": "0000320193"}, *extra]
    paths = _use_us_market(monkeypatch, tmp_path, stocks)
    known = {
        "submissions/CIK0000320193": _load_fixture("AAPL-subs.json"),
        "companyfacts/CIK0000320193": _load_fixture("AAPL-facts.json"),
        **(answers or {}),
    }

    def handler(call):
        return next((_FakeResp(200, body) for part, body in known.items() if part in call["url"]), _FakeResp(404))

    client, sess, _ = _make_client(handler)
    return paths, client, sess


def test_derived_q4_does_not_mix_revenue_tags_filed_in_different_years():
    facts = _usd_facts([
        ("2024-01-01", "2024-09-30", 253, "10-Q", "2024-10-30"),
        ("2024-01-01", "2024-12-31", 350, "10-K", "2025-02-05"),
    ], tag="RevenueFromContractWithCustomerExcludingAssessedTax")
    later = _usd_facts([
        ("2024-01-01", "2024-09-30", 200, "10-Q", "2025-10-30"),
        ("2024-01-01", "2024-12-31", 350, "10-K", "2026-02-05"),
    ])
    facts["facts"]["us-gaap"].update(later["facts"]["us-gaap"])
    q4 = _row(parse_results(facts, "TAG"), ticker="TAG", period_end="2024-12-31", period_type="quarter")
    assert q4["revenue"] == 97
    assert q4["published_at"] == "2025-02-05"
    assert "000000000125000002" in q4["source_url"]  # the filing the figures come from, not the restatement


def test_derived_q4_across_tags_needs_the_same_amount_for_the_year():
    contract = "RevenueFromContractWithCustomerExcludingAssessedTax"
    year = _usd_facts([("2021-01-01", "2021-12-31", 257, "10-K", "2022-02-02")])

    def q4(year_in_other_tag, nine_filed="2021-10-27"):
        other = _usd_facts([
            ("2021-01-01", "2021-09-30", 182, "10-Q", nine_filed),
            ("2021-01-01", "2021-12-31", year_in_other_tag, "10-K", "2023-02-03"),
        ], tag=contract)
        facts = copy.deepcopy(year)
        facts["facts"]["us-gaap"].update(other["facts"]["us-gaap"])
        df = parse_results(facts, "TAG")
        return df[(df["period_type"] == "quarter") & (df["period_end"] == "2021-12-31")]

    same = q4(257).iloc[0]
    assert (same["revenue"], same["published_at"]) == (75, "2022-02-02")
    assert q4(240).empty  # another measure
    assert q4(257, nine_filed="2022-10-26").empty  # not known when the year was filed


def test_interrupted_silver_write_is_repaired_without_a_download(monkeypatch, tmp_path):
    paths, client, sess = _apple_run(monkeypatch, tmp_path)
    write = nse_filings_store.upsert_delta_table

    def fail_on_silver(df, path, keys, **kwargs):
        if path == paths["silver_financial_results"]:
            raise OSError("disk full")
        return write(df, path, keys, **kwargs)

    monkeypatch.setattr(nse_filings_store, "upsert_delta_table", fail_on_silver)
    with pytest.raises(OSError):
        run_ingest_sec_filings(client=client, table_paths=paths)
    monkeypatch.setattr(nse_filings_store, "upsert_delta_table", write)
    bronze = read_delta_table(paths["bronze_financial_results"])
    valid = bronze[bronze["coverage"] != "missing"]
    assert len(valid) and read_delta_table(paths["silver_financial_results"]).empty

    # The newest filing counts as known, so nothing asks for it again.
    monkeypatch.setattr(sec_ingest, "_newest_filing", lambda subs: {
        "form": "10-Q", "accn": valid.iloc[-1]["source_url"].rstrip("/").rsplit("/", 1)[-1],
        "filing_date": "2026-01-01", "report_date": "2026-01-01"})
    sess.calls.clear()
    run_ingest_sec_filings(client=client, table_paths=paths)
    assert not [c for c in sess.calls if "/companyfacts/" in c["url"]]
    assert len(read_delta_table(paths["silver_financial_results"])) == len(valid)


@pytest.mark.parametrize("bad", [
    {"cik": 320193, "facts": ["bad"]},
    {"cik": 320193, "facts": {"us-gaap": {"Revenues": {"units": ["bad"]}}}},
    {"cik": 104169, "facts": {}},  # another company
])
def test_an_unusable_answer_does_not_stop_the_next_company(monkeypatch, tmp_path, bad):
    paths, client, _ = _apple_run(
        monkeypatch, tmp_path,
        answers={"companyfacts/CIK0000320193": bad, "submissions/CIK0000104169": _load_fixture("WMT-subs.json"),
                 "companyfacts/CIK0000104169": _load_fixture("WMT-facts.json")},
        extra=[{"ticker": "WMT", "enabled": True, "cik": "0000104169"}],
    )
    run_ingest_sec_filings(client=client, table_paths=paths)
    silver = read_delta_table(paths["silver_financial_results"])
    assert set(silver["ticker"]) == {"WMT"}


def test_a_new_sec_number_keeps_the_first_publication_date(monkeypatch, tmp_path):
    paths, client, _ = _apple_run(monkeypatch, tmp_path)
    run_ingest_sec_filings(client=client, table_paths=paths)
    first = read_delta_table(paths["silver_financial_results"])
    facts = _load_fixture("AAPL-facts.json")
    for tag in facts["facts"]["us-gaap"].values():
        for entry in tag["units"].get("USD", []):
            entry["filed"], entry["accn"] = "2030-01-01", "0000000009-30-000001"
    _, client2, _ = _apple_run(monkeypatch, tmp_path, answers={"companyfacts/CIK0000320193": facts})
    monkeypatch.setattr(sec_ingest, "_stored_accns_by_ticker", lambda df: {})
    run_ingest_sec_filings(client=client2, table_paths=paths, now=datetime(2030, 2, 1, tzinfo=timezone.utc))
    second = read_delta_table(paths["silver_financial_results"])
    days = second.set_index("filing_id")["published_at"]
    for row in first.itertuples():
        assert days[row.filing_id] == row.published_at


# --------------------------------------------------------------------------- which figure is the revenue, which the profit

def _facts(**tags: list[tuple[str, str, float] | tuple[str, str, float, str, str]]) -> dict[str, Any]:
    """Company facts from (start, end, value[, form, filed]); a year is filed in a 10-K, the rest in a 10-Q."""
    out: dict[str, Any] = {}
    for tag, figures in tags.items():
        entries = []
        for start, end, value, *filing in figures:
            is_year = (datetime.fromisoformat(end) - datetime.fromisoformat(start)).days > 300
            form, filed = filing or ("10-K" if is_year else "10-Q", f"{int(end[:4]) + 1}-02-15" if is_year else end)
            entries.append({"start": start, "end": end, "val": value, "form": form, "filed": filed, "accn": f"0000000001-{filed[2:4]}-{filed[5:7]}{filed[8:]}00"})
        out[tag] = {"units": {"USD": entries}}
    return {"cik": 1, "facts": {"us-gaap": out}}


def _year(q1: float, q2: float, q3: float, year: float, y: int = 2025) -> list[tuple[str, str, float]]:
    """The figures a company files in a year: three quarters, nine months, the year."""
    return [(f"{y}-01-01", f"{y}-03-31", q1), (f"{y}-04-01", f"{y}-06-30", q2), (f"{y}-07-01", f"{y}-09-30", q3),
            (f"{y}-01-01", f"{y}-09-30", q1 + q2 + q3), (f"{y}-01-01", f"{y}-12-31", year)]


SALES, TOTAL, RENT = "RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "OperatingLeaseLeaseIncome"
YEAR = [("2025-01-01", "2025-12-31")]


def _figures(facts: dict[str, Any], ticker: str = "T") -> dict[tuple[str, str], tuple[Any, Any]]:
    df = parse_results(facts, ticker)
    clean = lambda v: None if pd.isna(v) else v
    return {(r.period_type, r.period_end): (clean(r.revenue), clean(r.profit)) for r in df.itertuples()}


def _revenue(facts: dict[str, Any], ticker: str = "T") -> tuple[Any, Any]:
    """The year's and the fourth quarter's revenue."""
    f = _figures(facts, ticker)
    return f["year", "2025-12-31"][0], f.get(("quarter", "2025-12-31"), (None, None))[0]


def test_a_total_that_only_the_yearly_report_has_is_not_the_revenue():
    # General Mills: a joint venture's revenue in a note of the 10-K.
    assert _revenue(_facts(Revenues=[(*YEAR[0], 20.0)], **{SALES: _year(40, 50, 60, 200)})) == (200, 50)


def test_a_stray_total_is_found_before_the_first_quarterly_reports_of_a_new_company():
    # BlackRock's new number: yearly figures for 2025, quarterly reports only from 2027 on.
    figures = _figures(_facts(Revenues=[(*YEAR[0], 110.0)], **{SALES: [(*YEAR[0], 180.0), *_year(50, 50, 50, 210, 2027)]}))
    assert figures["year", "2025-12-31"][0] == 180


def test_a_total_below_the_sales_stays_when_the_quarterly_reports_have_it_too():
    # EQT: losses on hedges.
    assert _revenue(_facts(Revenues=_year(10, 20, 30, 100), **{SALES: _year(40, 50, 60, 200)})) == (100, 40)


def test_a_quarter_filed_under_the_dates_of_the_year_does_not_replace_the_year():
    # Comfort Systems, 10-Q of April 2026.
    facts = _facts(Revenues=[*_year(18, 22, 25, 91), (*YEAR[0], 18.0, "10-Q", "2026-04-23")])
    assert _revenue(facts) == (91, 26)


def test_a_banks_revenue_is_net_interest_plus_other_income():
    facts = _facts(InterestIncomeExpenseNet=_year(10, 10, 10, 41), NoninterestIncome=_year(4, 4, 4, 17), **{SALES: _year(2, 2, 2, 8)})
    assert _revenue(facts) == (58, 16)
    assert _figures(facts)["quarter", "2025-06-30"][0] == 14
    assert _revenue({**facts, "facts": {"us-gaap": {**facts["facts"]["us-gaap"], **_facts(Revenues=_year(20, 20, 20, 80))["facts"]["us-gaap"]}}}) == (80, 20)
    assert _figures(_facts(InterestIncomeExpenseNet=_year(10, 10, 10, 41), NetIncomeLoss=_year(1, 1, 1, 4)))["year", "2025-12-31"] == (None, 4)


def test_synchronys_interest_income_is_not_shown_as_revenue():
    facts = _facts(InterestIncomeExpenseNet=_year(10, 10, 10, 41), NoninterestIncome=_year(4, 4, 4, 17), NetIncomeLoss=_year(1, 1, 1, 4))
    assert _revenue(facts, "SYF") == (None, None)


def test_a_utilitys_revenue_tag_is_known():
    assert _revenue(_facts(RegulatedAndUnregulatedOperatingRevenue=_year(10, 10, 10, 41))) == (41, 11)


def test_rents_are_the_revenue_only_where_they_are_above_the_sales():
    # Camden files its fees as sales. A company that also lets some space does not live from rents.
    assert _revenue(_facts(**{RENT: _year(100, 100, 100, 410), SALES: _year(1, 1, 1, 5)})) == (410, 110)
    assert _revenue(_facts(**{RENT: _year(1, 1, 1, 5), SALES: _year(100, 100, 100, 410)})) == (410, 110)
    assert _figures(_facts(**{RENT: _year(1, 1, 1, 5), "NetIncomeLoss": _year(1, 1, 1, 4)}))["year", "2025-12-31"] == (None, 4)


@pytest.mark.parametrize("ticker,expected", [("HAS", 41), ("RSG", 41), ("ARES", 41), ("T", 55)])
def test_companies_whose_total_is_not_their_reported_revenue(ticker, expected):
    assert _revenue(_facts(Revenues=_year(13, 13, 13, 55), **{SALES: _year(10, 10, 10, 41)}), ticker)[0] == expected


def test_a_fourth_quarter_needs_the_tag_that_has_the_years_revenue():
    # Alliant Energy: the utility tag is the whole revenue in the 10-Qs and a small part of it in the 10-K.
    facts = _facts(RegulatedAndUnregulatedOperatingRevenue=_year(10, 10, 10, 1), Revenues=[(*YEAR[0], 41.0)], **{SALES: _year(10, 10, 10, 41)})
    assert _revenue(facts) == (41, 11)


def test_revenue_of_a_fourth_quarter_whose_profit_the_company_gives_itself():
    facts = _facts(Revenues=_year(10, 10, 10, 41), NetIncomeLoss=[*_year(1, 1, 1, 5), ("2025-10-01", "2025-12-31", 2.0, "10-K", "2026-02-15")])
    assert _figures(facts)["quarter", "2025-12-31"] == (11, 2)
    df = parse_results(facts, "T")
    assert not df["filing_id"].duplicated().any()
    assert _row(df, ticker="T", period_end="2025-12-31", period_type="quarter")["revision"] == "derived"


@pytest.mark.parametrize("tags,profit", [
    ({"NetIncomeLoss": 10, "ProfitLoss": 12, "NetIncomeLossAvailableToCommonStockholdersBasic": 9}, 10),
    ({"ProfitLoss": 12, "NetIncomeLossAttributableToNoncontrollingInterest": 2, "NetIncomeLossAvailableToCommonStockholdersBasic": 9}, 10),
    ({"ProfitLoss": 12, "NetIncomeLossAttributableToNoncontrollingInterest": 0}, 12),
    ({"ProfitLoss": 12, "NetIncomeLossAvailableToCommonStockholdersBasic": 9}, 12),
    ({"NetIncomeLossAvailableToCommonStockholdersBasic": 9}, 9),
])
def test_the_profit_is_the_owners_share_under_whatever_name(tags, profit):
    assert _figures(_facts(**{tag: [(*YEAR[0], float(value))] for tag, value in tags.items()}))["year", "2025-12-31"] == (None, profit)


MINORITY, REDEEMABLE = "NetIncomeLossAttributableToNoncontrollingInterest", "NetIncomeLossAttributableToRedeemableNoncontrollingInterest"
COMMON = "NetIncomeLossAvailableToCommonStockholdersBasic"
Q4 = ("2025-10-01", "2025-12-31")


def test_hasbros_total_counts_where_it_gives_no_sales():
    facts = _facts(Revenues=[*_year(13, 13, 13, 55), *_year(8, 9, 10, 40, 2024)], **{SALES: _year(10, 10, 10, 41)})
    figures = _figures(facts, "HAS")
    assert (figures["year", "2024-12-31"][0], figures["quarter", "2024-12-31"][0], figures["year", "2025-12-31"][0]) == (40, 13, 41)


@pytest.mark.parametrize("tags,profit", [
    # Estee Lauder: the general tag repeats one part, the redeemable part comes on top.
    ({"ProfitLoss": 409, MINORITY: 0, REDEEMABLE: 19, COMMON: 390}, 390),
    # Ares: only a small part of the minorities' share has a tag.
    ({"ProfitLoss": 886, REDEEMABLE: 0.2, COMMON: 474}, 474),
    # Freeport: the share has the wrong sign.
    ({"ProfitLoss": 5365, MINORITY: -1059, COMMON: 4306}, 4306),
    # Mastercard: a negligible share, on no line of the income statement.
    ({"ProfitLoss": 14968, MINORITY: 21}, 14968),
])
def test_the_minorities_share_has_to_explain_the_common_profit(tags, profit):
    assert _figures(_facts(**{tag: [(*YEAR[0], float(value))] for tag, value in tags.items()}))["year", "2025-12-31"][1] == profit


def test_a_fourth_quarter_of_another_profit_does_not_replace_the_owners():
    # Southwest: the common profit of the year under the dates of the fourth quarter. Duke: a direct figure with minorities.
    for tag, wrong in ((COMMON, 97.0), ("ProfitLoss", 9.0)):
        facts = _facts(NetIncomeLoss=_year(30, 30, 30, 97), **{tag: [(*Q4, wrong, "10-K", "2026-02-15")]})
        assert _figures(facts)["quarter", "2025-12-31"][1] == 7


def test_the_years_figure_under_the_dates_of_a_quarter_is_ignored():
    # Oracle's fourth quarters; Henry Schein's third, which earlier reports have right.
    facts = _facts(Revenues=[*_year(10, 11, 12, 45), (*Q4, 45.0, "10-K", "2026-02-15"), ("2025-07-01", "2025-09-30", 45.0, "10-K", "2026-02-15")])
    figures = _figures(facts)
    assert (figures["quarter", "2025-09-30"][0], figures["quarter", "2025-12-31"][0]) == (12, 12)


def test_a_fourth_quarter_above_the_other_three_together_is_left_out_without_a_year():
    # L3Harris files its yearly revenue under the dates of the fourth quarter only.
    facts = _facts(Revenues=[*_year(10, 11, 12, 0)[:4], (*Q4, 45.0, "10-K", "2026-02-15")], NetIncomeLoss=_year(1, 1, 1, 4))
    assert _figures(facts)["quarter", "2025-12-31"] == (None, 1)


def test_quarters_use_the_revenue_of_their_year():
    # NetApp: two quarters also have a smaller total. The year's revenue is the sales.
    facts = _facts(Revenues=[("2025-01-01", "2025-03-31", 8.0), ("2025-04-01", "2025-06-30", 9.0), (*YEAR[0], 36.0)], **{SALES: _year(10, 10, 10, 41)})
    figures = _figures(facts)
    assert [figures["quarter", end][0] for end in ("2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31")] == [10, 10, 10, 11]


def test_after_a_restatement_the_fourth_quarter_is_of_the_same_business_as_the_others():
    # IBM 2021 without Kyndryl: the year was restated first, the quarters a year later.
    facts = _facts(Revenues=[*_year(18, 19, 17, 57), ("2025-01-01", "2025-03-31", 13.0, "10-Q", "2026-04-20"), ("2025-04-01", "2025-06-30", 14.0, "10-Q", "2026-07-20"),
                             ("2025-07-01", "2025-09-30", 13.0, "10-Q", "2026-10-20"), ("2025-01-01", "2025-09-30", 40.0, "10-Q", "2026-10-20")])
    assert _figures(facts)["quarter", "2025-12-31"][0] == 17


def test_twelve_months_in_a_quarterly_report_are_not_a_year():
    # Amazon gives the last twelve months in every 10-Q.
    facts = _facts(NetIncomeLoss=[("2024-10-01", "2025-09-30", 40.0, "10-Q", "2025-10-30"), *_year(9, 9, 9, 38)])
    assert [end for kind, end in _figures(facts) if kind == "year"] == ["2025-12-31"]


def test_a_fourth_quarter_keeps_the_day_it_was_first_public():
    # Hasbro 2020: the 10-K had the quarter under its total; the sales came as a comparison two years later.
    facts = _facts(Revenues=[*_year(13, 13, 13, 55), (*Q4, 16.0, "10-K", "2026-02-15")], NetIncomeLoss=_year(1, 1, 1, 5),
                   **{SALES: [*_year(10, 10, 10, 41)[:4], (*YEAR[0], 41.0, "10-K", "2028-02-20")]})
    row = _row(parse_results(facts, "HAS"), ticker="HAS", period_end="2025-12-31", period_type="quarter")
    assert (row["revenue"], row["profit"], row["published_at"]) == (11, 2, "2026-02-15")


def test_two_start_dates_for_a_year_and_a_fourth_quarter_given_by_the_company():
    late = [("2025-01-02", "2025-09-30", 80.0), ("2025-01-02", "2025-12-31", 110.0)]
    facts = _facts(Revenues=[("2025-01-01", "2025-09-30", 80.0), (*YEAR[0], 100.0), *late], NetIncomeLoss=[(*Q4, 8.0, "10-K", "2026-02-03")])
    df = parse_results(facts, "T")
    assert not df["filing_id"].duplicated().any()
    assert _row(df, ticker="T", period_end="2025-12-31", period_type="quarter")["profit"] == 8


def _dated(figures: list[tuple[str, str, float]], filed: str, accn: str, form: str = "10-K") -> list[dict[str, Any]]:
    """Figures of one filing, as entries of a tag."""
    return [{"start": s, "end": e, "val": v, "form": form, "filed": filed, "accn": accn} for s, e, v in figures]


def _with_entries(facts: dict[str, Any], tag: str, entries: list[dict[str, Any]]) -> dict[str, Any]:
    facts["facts"]["us-gaap"].setdefault(tag, {"units": {"USD": []}})["units"]["USD"].extend(entries)
    return facts


@pytest.mark.parametrize("tag,field", [("Revenues", 0), ("NetIncomeLoss", 1)])
@pytest.mark.parametrize("own,fourth", [
    ([14.0], 14),  # Dell, fiscal 2021: without VMware
    ([], 14),  # STERIS, fiscal 2023: the report gives the year and three quarters
])
def test_a_report_with_the_whole_year_decides_the_fourth_quarter(tag, field, own, fourth):
    year = _year(18, 19, 18, 100)
    restated = [(*year[0][:2], 11.0), (*year[1][:2], 12.0), (*year[2][:2], 13.0), (*YEAR[0], 50.0), *((*Q4, v) for v in own)]
    facts = _with_entries(_facts(**{tag: year}), tag, _dated(restated, "2027-02-15", "0000000001-27-000001"))
    assert _figures(facts)["quarter", "2025-12-31"][field] == fourth


def test_quarters_that_do_not_add_up_with_their_report_do_not_count():
    # Xcel, 2021: the yearly report has the quarters without a charge.
    others = [("2025-01-01", "2025-03-31", 11.0), ("2025-04-01", "2025-06-30", 12.0), ("2025-07-01", "2025-09-30", 13.0), (*Q4, 13.0), (*YEAR[0], 100.0)]
    facts = _with_entries(_facts(NetIncomeLoss=_year(18, 19, 18, 100)), "NetIncomeLoss", _dated(others, "2027-02-15", "0000000001-27-000001"))
    assert _figures(facts)["quarter", "2025-12-31"][1] == 45


def test_a_fourth_quarter_of_the_common_profit_is_not_the_owners():
    # Prologis: the preferred dividends are less than the rounding allowed for the year.
    facts = _facts(NetIncomeLoss=_year(1000, 1000, 1000, 4000), **{COMMON: [*_year(999, 999, 999, 3996), (*Q4, 999.0, "10-K", "2026-02-15")]})
    assert _figures(facts)["quarter", "2025-12-31"][1] == 1000


def test_the_same_minorities_share_in_the_nine_months_and_the_year():
    # Truist and Caterpillar: nothing for the minorities in the fourth quarter.
    facts = _facts(ProfitLoss=_year(100, 100, 100, 400), **{MINORITY: _year(10, 10, 10, 30), COMMON: _year(85, 85, 85, 350)})
    figures = _figures(facts)
    assert (figures["year", "2025-12-31"][1], figures["quarter", "2025-12-31"][1]) == (370, 100)


def test_the_quarters_use_the_profit_of_their_year():
    # A company that gives its common profit as net income in some quarters only.
    facts = _facts(NetIncomeLoss=[("2025-01-01", "2025-03-31", 80.0)], ProfitLoss=_year(100, 100, 100, 400),
                   **{MINORITY: _year(5, 5, 5, 20), COMMON: _year(80, 80, 80, 320)})
    figures = _figures(facts)
    assert [figures["quarter", end][1] for end in ("2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31")] == [95, 95, 95, 95]


@pytest.mark.parametrize("tags,profit", [
    # PNC, 2020: the common profit is without the business it sold.
    ({"ProfitLoss": 3655, MINORITY: 7, COMMON: -808}, 3648),
    # CME: no minorities, and a common profit above the whole one.
    ({"ProfitLoss": 1154, COMMON: 1168}, 1154),
    # Boston Scientific: the minorities have a small loss.
    ({"ProfitLoss": 1592, MINORITY: -1, COMMON: 1565}, 1593),
])
def test_the_owners_profit_beside_another_common_profit(tags, profit):
    assert _figures(_facts(**{tag: [(*YEAR[0], float(value))] for tag, value in tags.items()}))["year", "2025-12-31"][1] == profit


@pytest.mark.parametrize("repeated,fourth", [(True, 6), (False, 10)])
def test_revised_nine_months_count_once_a_later_report_repeats_the_year(repeated, fourth):
    # Duke, 2019. Before that report it is not known whether the year will be revised too (it usually is).
    year = _year(10, 10, 10, 40)
    facts = _facts(NetIncomeLoss=year)
    revised = [*((*q[:2], q[2] + d) for q, d in zip(year, (0, 1, 3))), (*year[3][:2], 34.0)]
    _with_entries(facts, "NetIncomeLoss", _dated(revised, "2026-11-05", "0000000001-26-000900", "10-Q"))
    if repeated:
        _with_entries(facts, "NetIncomeLoss", _dated([(*YEAR[0], 40.0)], "2027-02-15", "0000000001-27-000001"))
    assert _figures(facts)["quarter", "2025-12-31"][1] == fourth


@pytest.mark.parametrize("given,fourth", [([], 10), ([(*Q4, 16.0, "10-K", "2027-02-15")], 16)])
def test_when_year_and_nine_months_were_revised_a_given_fourth_quarter_tells(given, fourth):
    # Aflac, 2022: the common profit has the new fourth quarter. AIG, 2022: they were revised for different reasons.
    facts = _facts(NetIncomeLoss=_year(10, 10, 10, 40), **{COMMON: given})
    _with_entries(facts, "NetIncomeLoss", _dated([("2025-01-01", "2025-09-30", 34.0)], "2026-11-05", "0000000001-26-000900", "10-Q"))
    _with_entries(facts, "NetIncomeLoss", _dated([(*YEAR[0], 50.0)], "2027-02-15", "0000000001-27-000001"))
    assert _figures(facts)["quarter", "2025-12-31"][1] == fourth


def test_a_given_fourth_quarter_wins_over_a_sum_of_rounded_ones():
    # Crown Castle, 2019: 860 less 652 is 208, less the rounded quarters 209.
    million = 1_000_000
    profits = [(s, e, v * million) for s, e, v in _year(193, 216, 242, 860)]
    report = _dated([*(p for n, p in enumerate(profits) if n != 3)], "2026-02-15", "0000000001-26-000001")
    facts = _with_entries(_facts(NetIncomeLoss=[(*Q4, 208.0 * million, "10-K", "2026-02-15")]), "ProfitLoss", report)
    _with_entries(facts, "ProfitLoss", _dated([profits[3]], "2025-11-01", "0000000001-25-000900", "10-Q"))
    facts["facts"]["us-gaap"]["NetIncomeLoss"]["units"]["USD"][0]["accn"] = "0000000001-26-000001"
    assert _figures(facts)["quarter", "2025-12-31"][1] == 208 * million


@pytest.mark.parametrize("tags,profit", [
    # IFF: net income shows that even a small share was taken off.
    ({"ProfitLoss": -1017, MINORITY: 1}, -1018),
    # American Electric Power: the whole profit under the name of net income.
    ({"ProfitLoss": 520.8, MINORITY: -3.7, COMMON: 524.5}, 524.5),
])
def test_net_income_of_a_quarter_confirms_a_reading_but_is_not_one(tags, profit):
    first = ("2025-01-01", "2025-03-31")
    facts = _facts(NetIncomeLoss=[(*first, -1018.0 if profit < 0 else 520.8)])
    for tag, value in tags.items():
        _with_entries(facts, tag, _dated([(*first, float(value)), (*YEAR[0], 4.0 * value)], "2026-02-15", "0000000001-26-000001"))
    assert _figures(facts)["quarter", "2025-03-31"][1] == pytest.approx(profit)


def test_a_quarter_can_have_sixteen_weeks_but_not_four_months():
    # PepsiCo's last quarter is what is left after 36 weeks. Kroger gives its first one itself. FedEx changed its fiscal year.
    pepsi = _facts(Revenues=[("2024-12-29", "2025-09-06", 60.0), ("2024-12-29", "2025-12-27", 90.0)])
    assert _figures(pepsi)["quarter", "2025-12-27"][0] == 30
    assert _figures(_facts(Revenues=[("2025-02-02", "2025-05-24", 45.0)]))["quarter", "2025-05-24"][0] == 45
    assert _figures(_facts(Revenues=[("2025-06-01", "2025-09-30", 30.0)])) == {}
    # TKO's merger was on September 12: its last quarter still starts in October.
    tko = parse_results(_facts(Revenues=_year(10, 10, 10, 40), NetIncomeLoss=[("2025-09-12", "2025-12-31", 8.0, "10-K", "2026-02-15")]), "T")
    assert _row(tko, ticker="T", period_end="2025-12-31", period_type="quarter")["period_start"] == "2025-10-01"


@pytest.mark.parametrize("later,fourth", [(30.0, 10), (28.0, None)])
def test_later_nine_months_need_the_quarters_to_confirm_them(later, fourth):
    # SharkNinja, 2025: its nine months came a year later, as a comparison.
    facts = _facts(NetIncomeLoss=[*_year(10, 10, 10, 40)[:3], *_year(10, 10, 10, 40)[4:]])
    _with_entries(facts, "NetIncomeLoss", _dated([("2025-01-01", "2025-09-30", later)], "2026-11-04", "0000000001-26-000900", "10-Q"))
    assert _figures(facts).get(("quarter", "2025-12-31"), (None, None))[1] == fourth
    if fourth:
        row = _row(parse_results(facts, "T"), ticker="T", period_end="2025-12-31", period_type="quarter")
        assert row["published_at"] == "2026-11-04"


def test_a_figure_keeps_its_first_day_under_another_name():
    # Alliant Energy, 2024.
    facts = _facts(Revenues=[(s, e, v, "10-K", "2027-02-15") for s, e, v in _year(10, 10, 10, 41)], **{SALES: _year(10, 10, 10, 41)})
    first = _row(parse_results(_facts(**{SALES: _year(10, 10, 10, 41)}), "T"), ticker="T", period_end="2025-06-30", period_type="quarter")
    row = _row(parse_results(facts, "T"), ticker="T", period_end="2025-06-30", period_type="quarter")
    assert row["published_at"] == first["published_at"] < "2027"


@pytest.mark.parametrize("bad", [("0001-01-01", "0001-12-31", 5.0), ("2025-01-01", "2025-03-31", 10**400), ("2025-01-01", "2025-03-31", 1e300)])
def test_impossible_dates_and_amounts_are_ignored(bad):
    assert _revenue(_facts(Revenues=[bad, *_year(10, 10, 10, 41)])) == (41, 11)


def test_figures_without_a_filing_number_are_not_joined():
    entries = lambda value, filed: _dated([("2025-01-01", "2025-03-31", value)], filed, "", "10-Q")
    facts = _facts(NetIncomeLoss=_year(1, 1, 1, 4))
    _with_entries(_with_entries(facts, "InterestIncomeExpenseNet", entries(11.0, "2025-05-01")), "NoninterestIncome", entries(-11.0, "2026-05-01"))
    assert _figures(facts)["quarter", "2025-03-31"] == (None, 1)


# --------------------------------------------------------------------------- companies that moved to a new SEC number

def _moved_company(monkeypatch, tmp_path, *, cik: str, answers: dict[str, Any], ticker: str = "XOM"):
    paths = _use_us_market(monkeypatch, tmp_path, [{"ticker": ticker, "enabled": True, "cik": cik}])

    def handler(call):
        answer = next(a for part, a in answers.items() if part in call["url"])
        return _FakeResp(answer) if isinstance(answer, int) else _FakeResp(200, answer)

    client, session, _ = _make_client(handler, max_retries=0)
    run_ingest_sec_filings(client=client, table_paths=paths)
    silver = read_delta_table(paths["silver_financial_results"])
    if silver.empty:
        return {}, session.calls
    return silver[silver["period_type"] == "year"].set_index("period_end")["revenue"].to_dict(), session.calls


def _subs(cik: int, tickers: list[str]) -> dict[str, Any]:
    return {"cik": cik, "tickers": tickers, "filings": {"recent": {
        "form": ["10-K"], "accessionNumber": ["0000000001-26-021500"], "filingDate": ["2026-02-15"], "reportDate": ["2025-12-31"]}}}


def test_older_reports_come_from_the_former_number(monkeypatch, tmp_path):
    got, calls = _moved_company(monkeypatch, tmp_path, cik="0002115436", answers={
        "submissions/CIK0002115436": _subs(2115436, ["XOM"]),
        "companyfacts/CIK0002115436": {**_facts(Revenues=[(*YEAR[0], 40.0)]), "cik": 2115436},
        "companyfacts/CIK0000034088": {**_facts(Revenues=[("2024-01-01", "2024-12-31", 30.0), (*YEAR[0], 39.0)]), "cik": 34088},
    })
    assert got == {"2024-12-31": 30, "2025-12-31": 40}
    assert len(calls) == 3


@pytest.mark.parametrize("bad", [
    500, 404, {"cik": 34088, "facts": {}}, {"cik": 34088, "facts": {"us-gaap": {"Revenues": {"units": "?"}}}}, {**_facts(Revenues=[(*YEAR[0], 1.0)]), "cik": 1},
])
def test_failed_older_reports_are_asked_for_again_the_next_day(monkeypatch, tmp_path, bad):
    new = {"submissions/CIK0002115436": _subs(2115436, ["XOM"]),
           "companyfacts/CIK0002115436": {**_facts(Revenues=[(*YEAR[0], 40.0)]), "cik": 2115436}}
    assert _moved_company(monkeypatch, tmp_path, cik="0002115436", answers={**new, "companyfacts/CIK0000034088": bad})[0] == {}
    old = {**_facts(Revenues=[("2024-01-01", "2024-12-31", 30.0)]), "cik": 34088}
    got, _ = _moved_company(monkeypatch, tmp_path, cik="0002115436", answers={**new, "companyfacts/CIK0000034088": old})
    assert got == {"2024-12-31": 30, "2025-12-31": 40}


def test_a_number_without_any_ticker_still_gives_its_own_reports(monkeypatch, tmp_path, caplog):
    # Sysco, December 2026: the shares moved to a new holding company whose number isn't known yet.
    with caplog.at_level(logging.WARNING):
        got, _ = _moved_company(monkeypatch, tmp_path, ticker="SYY", cik="0000096021", answers={
            "submissions/": _subs(96021, []), "companyfacts/": {**_facts(Revenues=[(*YEAR[0], 40.0)]), "cik": 96021},
        })
    assert got == {"2025-12-31": 40}
    assert "may be under a new number" in caplog.text
