import logging

from etl import ingest_fundamentals


class Resp:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


def test_fmp_rejected_key_falls_back_and_warns_once(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    monkeypatch.setattr("requests.get", lambda *a, **k: Resp(403))
    monkeypatch.setattr(ingest_fundamentals, "_fmp_warned", False)
    assert ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "secret-key-123") == []
    assert ingest_fundamentals.fetch_fmp_fundamentals("INFY.NS", "secret-key-123") == []
    warnings = [r for r in caplog.records if "FMP returned HTTP 403" in r.getMessage()]
    assert len(warnings) == 1
    assert "secret-key-123" not in caplog.text


def test_fmp_error_body_with_http_200_is_a_rejection(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    body = {"Error Message": "Invalid API KEY. Feel free to create a Free API Key."}
    monkeypatch.setattr("requests.get", lambda *a, **k: Resp(200, body))
    monkeypatch.setattr(ingest_fundamentals, "_fmp_warned", False)
    assert ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "secret-key-123") == []
    assert ingest_fundamentals.fetch_fmp_fundamentals("INFY.NS", "secret-key-123") == []
    warnings = [r for r in caplog.records if "FMP rejected the request" in r.getMessage()]
    assert len(warnings) == 1
    assert "secret-key-123" not in caplog.text


def test_fmp_uses_stable_endpoint_with_key_as_param(monkeypatch):
    calls = []

    def fake_get(url, params=None, timeout=None):
        calls.append((url, params, timeout))
        return Resp(200, [{"date": "2026-03-31", "revenue": 1.0, "netIncome": 2.0, "eps": 3.0}])

    monkeypatch.setattr("requests.get", fake_get)
    rows = ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "k")
    assert calls == [("https://financialmodelingprep.com/stable/income-statement",
                      {"symbol": "TCS.NS", "limit": 4, "apikey": "k"}, 10)]
    assert (rows[0]["period"], rows[0]["revenue"], rows[0]["net_income"], rows[0]["eps"]) == ("2026-03-31", 1.0, 2.0, 3.0)


def test_fmp_network_error_never_logs_the_key(monkeypatch, caplog):
    import requests

    caplog.set_level(logging.WARNING)

    def boom(*args, **kwargs):
        raise requests.ConnectionError(
            "HTTPSConnectionPool: Max retries exceeded with url: /stable/income-statement?symbol=TCS.NS&apikey=secret-key-123")

    monkeypatch.setattr("requests.get", boom)
    monkeypatch.setattr(ingest_fundamentals, "_fmp_warned", False)
    assert ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "secret-key-123") == []
    assert "ConnectionError" in caplog.text
    assert "secret-key-123" not in caplog.text
