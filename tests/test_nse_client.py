"""Unit tests for etl.nse_client (no network)."""

import json

import pytest

from etl.nse_client import (
    NseCircuitOpen,
    NseClient,
    NseDisallowedUrl,
    NseMissingDocument,
    NseTransientError,
    validate_nse_url,
)


class _FakeResp:
    def __init__(self, status_code=200, content=b"", headers=None):
        self.status_code = status_code
        self.content = content
        self.headers = headers or {}


class _FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, headers=None, timeout=None, allow_redirects=False):
        self.calls.append((url, headers, timeout, allow_redirects))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def close(self):
        pass


def test_validate_nse_url_blocks_bad_schemes_hosts_and_quote_equity():
    assert validate_nse_url("https://www.nseindia.com/api/corporate-share-holdings-master?symbol=TCS")
    assert validate_nse_url("https://www.nseindia.in/api/NextApi/apiClient/GetQuoteApi?symbol=TCS")
    assert validate_nse_url("https://nsearchives.nseindia.com/corporate/xbrl/foo.xml")

    with pytest.raises(NseMissingDocument):
        validate_nse_url("-")
    with pytest.raises(NseDisallowedUrl):
        validate_nse_url("http://www.nseindia.com/foo")
    with pytest.raises(NseDisallowedUrl):
        validate_nse_url("https://evil.example.com/foo.xml")
    with pytest.raises(NseDisallowedUrl):
        validate_nse_url("https://www.nseindia.com/api/quote-equity?symbol=TCS")
    with pytest.raises(NseDisallowedUrl):
        validate_nse_url("https://user:pass@www.nseindia.com/foo")


def test_client_caches_301_origin_redirect_and_encodes_ampersand():
    session = _FakeSession([
        _FakeResp(301, headers={"Location": "https://www.nseindia.in/get-quotes/equity?symbol=TCS"}),
        _FakeResp(200, b"<html>ok</html>"),
        _FakeResp(200, json.dumps([{"date": "30-Sep-2026"}]).encode()),
    ])
    sleeps = []
    client = NseClient(session=session, min_interval_s=0.4, sleep=sleeps.append, monotonic=lambda: 10.0)
    data = client.fetch_shareholding_master("M&M")
    assert data == [{"date": "30-Sep-2026"}]
    assert "symbol=M%26M" in session.calls[2][0]
    assert session.calls[2][0].startswith("https://www.nseindia.in/")
    assert all(call[3] is False for call in session.calls)
    assert len(sleeps) == 2


def test_client_rejects_redirect_to_disallowed_host():
    session = _FakeSession([
        _FakeResp(200, b"warm"),
        _FakeResp(302, headers={"Location": "https://evil.example.com/x.xml"}),
    ])
    client = NseClient(session=session, min_interval_s=0.0, sleep=lambda _: None)
    client.warm_up()
    with pytest.raises(NseDisallowedUrl):
        client.fetch_xml("https://nsearchives.nseindia.com/corporate/xbrl/a.xml")


def test_client_raises_missing_on_404_and_circuit_opens_after_5_failures():
    session = _FakeSession([_FakeResp(200, b"warm"), _FakeResp(404, b"not found")])
    client = NseClient(session=session, min_interval_s=0.0, sleep=lambda _: None, max_retries=0)
    client.warm_up()
    with pytest.raises(NseMissingDocument):
        client.fetch_xml("https://nsearchives.nseindia.com/corporate/xbrl/missing.xml")

    bad_session = _FakeSession([_FakeResp(200, b"warm")] + [_FakeResp(503)] * 5)
    c2 = NseClient(
        session=bad_session,
        min_interval_s=0.0,
        sleep=lambda _: None,
        max_retries=0,
        max_consecutive_failures=5,
    )
    c2.warm_up()
    for _ in range(4):
        with pytest.raises(NseTransientError):
            c2.fetch_xml("https://nsearchives.nseindia.com/corporate/xbrl/a.xml")
    with pytest.raises(NseCircuitOpen):
        c2.fetch_xml("https://nsearchives.nseindia.com/corporate/xbrl/a.xml")


def test_client_respects_request_cap():
    session = _FakeSession([_FakeResp(200, b"ok")])
    client = NseClient(session=session, min_interval_s=0.0, sleep=lambda _: None, max_requests=1)
    client.warm_up()
    with pytest.raises(NseCircuitOpen):
        client.fetch_xml("https://nsearchives.nseindia.com/corporate/xbrl/a.xml")


def test_client_reconnects_when_nse_drops_a_long_connection():
    dropped = _FakeSession([_FakeResp(200, b"warm"), ConnectionError("HTTP/2 stream reset")])
    fresh = _FakeSession([_FakeResp(200, b"warm"), _FakeResp(200, b"<xml/>")])
    client = NseClient(session=dropped, session_factory=lambda: fresh, min_interval_s=0.0, sleep=lambda _: None)
    client.warm_up()
    assert client.fetch_xml("https://nsearchives.nseindia.com/corporate/xbrl/a.xml") == b"<xml/>"
    assert len(fresh.calls) == 2
