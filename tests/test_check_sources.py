import requests

from scripts import check_sources


def test_main_exit_code_depends_on_required_only(monkeypatch):
    def ok():
        return "fine"

    def boom():
        raise RuntimeError("down")

    checks = [("yfinance", True, ok), ("Moneycontrol RSS", False, boom)]
    monkeypatch.setattr(check_sources, "CHECKS", checks)
    assert check_sources.main() == 0
    checks.append(("mftool", True, boom))
    assert check_sources.main() == 1


def test_skip_is_reported():
    def skip():
        raise check_sources.SkipCheck("NEWSAPI_KEY not set")

    res = check_sources.run_checks([("NewsAPI", False, skip)])
    assert (res[0].status, res[0].detail) == ("SKIP", "NEWSAPI_KEY not set")


def test_key_values_never_printed(monkeypatch, capsys):
    monkeypatch.setattr(check_sources, "NEWSAPI_KEY", "sekret-123")
    monkeypatch.setattr("requests.get", lambda *a, **k: type("R", (), {"status_code": 200})())
    newsapi = next(c for c in check_sources.CHECKS if c[0] == "NewsAPI")
    monkeypatch.setattr(check_sources, "CHECKS", [newsapi])
    check_sources.main()
    assert "sekret-123" not in capsys.readouterr().out


def test_failure_detail_never_prints_the_key(monkeypatch, capsys):
    monkeypatch.setattr(check_sources, "FMP_KEY", "fmp-secret-9")

    def boom(*args, **kwargs):
        raise requests.ConnectionError("Max retries exceeded with url: /stable/income-statement?symbol=RELIANCE.NS&apikey=fmp-secret-9")

    monkeypatch.setattr("requests.get", boom)
    fmp = next(c for c in check_sources.CHECKS if c[0] == "FMP")
    monkeypatch.setattr(check_sources, "CHECKS", [fmp])
    check_sources.main()
    out = capsys.readouterr().out
    assert "FAIL" in out and "fmp-secret-9" not in out


def test_unset_keys_are_skipped(monkeypatch):
    monkeypatch.setattr(check_sources, "NEWSAPI_KEY", "")
    monkeypatch.setattr(check_sources, "FMP_KEY", "")
    keyed = [c for c in check_sources.CHECKS if c[0] in ("NewsAPI", "FMP")]
    assert [r.status for r in check_sources.run_checks(keyed)] == ["SKIP", "SKIP"]
