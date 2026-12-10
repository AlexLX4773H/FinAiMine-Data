"""Login with ?next=: return to an allowlisted platform UI address (NEW_PLAN_08)."""

import dataclasses
import html
import re

import pytest
from fastapi.testclient import TestClient

from jobrunner.config import load_settings
from jobrunner.main import create_app, csp_header
from jobrunner.returnto import parse_origins, safe_return_url

TEST_PASSWORD = "test-password-123"  # as in conftest
ORIGIN = "http://casaos.local:5173"
O = (ORIGIN,)
BAD_ENTRY_MSG = "JOBRUNNER_RETURN_ORIGINS: '{}' isn't an origin like http://casaos.local:5173"
CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')


def _form_login(client, next_url=None, password=TEST_PASSWORD):
    """Load /login (with next if given), then post the form as a browser would."""
    page = client.get("/login", params={"next": next_url} if next_url else None)
    data = {"username": "admin", "password": password, "csrf_token": CSRF_RE.search(page.text).group(1)}
    hidden = re.search(r'name="next" value="([^"]*)"', page.text)
    if hidden:
        data["next"] = html.unescape(hidden.group(1))
    return page, client.post("/login", data=data, follow_redirects=False)


def test_parse_origins_normalises():
    assert parse_origins(" HTTP://CasaOS.local:5173/ ,https://ui.example:443") == (
        "http://casaos.local:5173", "https://ui.example")


def test_parse_origins_empty_is_empty():
    assert parse_origins("") == ()
    assert parse_origins("  , ") == ()


def test_parse_origins_rejects_path():
    with pytest.raises(ValueError) as exc:
        parse_origins("http://a:1/app")
    assert str(exc.value) == BAD_ENTRY_MSG.format("http://a:1/app")


@pytest.mark.parametrize("entry", ["ftp://a", "casaos.local:5173", "http://u@a:1", "http://a:1?x=1", "http://a:1#f",
                                   "http://", "http://a:bad"])
def test_parse_origins_rejects_other_malformed_entries(entry):
    with pytest.raises(ValueError, match="isn't an origin"):
        parse_origins(entry)


@pytest.mark.parametrize("entry", ["http://*", "http://*.x", "http://a b", "http://x;y", "http://a\nb", "http://a\tb",
                                   "http://x;script-src *", "http://a'b", "http://a<b>"])
def test_parse_origins_rejects_malformed_hosts(entry):
    with pytest.raises(ValueError) as exc:
        parse_origins(entry)
    assert str(exc.value) == BAD_ENTRY_MSG.format(entry)


@pytest.mark.parametrize("entry", ["http://[v1.example]:5173", "http://evil[::1]:5173", "http://[::1]x:5173"])
def test_parse_origins_rejects_odd_bracketed_hosts(entry):
    with pytest.raises(ValueError) as exc:
        parse_origins(entry)
    assert str(exc.value) == BAD_ENTRY_MSG.format(entry)


def test_parse_origins_accepts_ipv6_and_ip_hosts():
    assert parse_origins("http://[::1]:5173, http://192.168.1.5:5173") == ("http://[::1]:5173", "http://192.168.1.5:5173")


def test_load_settings_parses_and_rejects_return_origins():
    env = {"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 40}
    assert load_settings(env).return_origins == ()
    assert load_settings({**env, "JOBRUNNER_RETURN_ORIGINS": "HTTP://A:1/"}).return_origins == ("http://a:1",)
    with pytest.raises(ValueError, match="JOBRUNNER_RETURN_ORIGINS: 'nope'"):
        load_settings({**env, "JOBRUNNER_RETURN_ORIGINS": "nope"})


def test_allows_listed_origin_with_path_and_query():
    url = "http://casaos.local:5173/stocks/RELIANCE?x=1"
    assert safe_return_url(url, O) == url


def test_allows_default_port_and_case_difference():
    assert safe_return_url("HTTPS://UI.example:443/a", ("https://ui.example",)) == "HTTPS://UI.example:443/a"
    assert safe_return_url("http://ui.example/a", ("http://ui.example",)) == "http://ui.example/a"


@pytest.mark.parametrize("url", [
    "http://casaos.local:5173.evil.example/",
    "http://casaos.local:5173@evil.example/",
    "http://evil.example/",
    "https://casaos.local:5173/",
    "//casaos.local:5173/",
    "/stocks",
    "javascript:alert(1)",
    "http://casaos.local:5173\\@evil.example",
    "http://casaos.local:5173/a\\b",
    "http://casaos.local:5173/a\nb",
    "http://casaos.local:5173/a\tb",
    "http://user:pw@casaos.local:5173/",
    "http://casaos.local:5173/" + "a" * 2030,
    "",
    None,
])
def test_rejects_lookalikes(url):
    assert safe_return_url(url, O) is None


@pytest.mark.parametrize("url", ["http://casaos.local/", "http://casaos.local:5174/", "http://casaos.local:80/"])
def test_rejects_port_mismatch_on_right_scheme_and_host(url):
    assert safe_return_url(url, O) is None


def test_accepts_url_of_exactly_2048_characters():
    url = "http://casaos.local:5173/" + "a" * (2048 - len("http://casaos.local:5173/"))
    assert len(url) == 2048 and safe_return_url(url, O) == url
    assert safe_return_url(url + "a", O) is None


def test_rejects_text_before_a_bracketed_host():
    assert safe_return_url("http://evil[::1]:5173/", ("http://[::1]:5173",)) is None
    assert safe_return_url("http://[::1]:5173/x", ("http://[::1]:5173",)) == "http://[::1]:5173/x"


def test_none_when_no_origins_configured():
    assert safe_return_url("http://casaos.local:5173/stocks", ()) is None


def test_login_with_next_redirects_there(client):
    target = "http://casaos.local:5173/stocks"
    page, response = _form_login(client, target)
    assert f'name="next" value="{target}"' in page.text
    assert response.status_code == 303
    assert response.headers["location"] == target


def test_next_is_html_escaped_in_the_hidden_field(client):
    target = 'http://casaos.local:5173/a"><b>?q=<x>'
    page = client.get("/login", params={"next": target})
    assert 'name="next" value="http://casaos.local:5173/a&#34;&gt;&lt;b&gt;?q=&lt;x&gt;"' in page.text
    assert '"><b>' not in page.text


def test_login_with_bad_next_goes_home(client):
    page, response = _form_login(client, "http://evil.example/")
    assert 'name="next"' not in page.text
    assert response.status_code == 303
    assert response.headers["location"] == "/"


def test_posted_bad_next_is_rechecked_and_goes_home(client):
    page = client.get("/login")
    response = client.post("/login", data={"username": "admin", "password": TEST_PASSWORD, "next": "http://evil.example/",
                                           "csrf_token": CSRF_RE.search(page.text).group(1)}, follow_redirects=False)
    assert response.status_code == 303
    assert response.headers["location"] == "/"


def test_failed_login_keeps_next(client):
    target = "http://casaos.local:5173/stocks"
    _, response = _form_login(client, target, password="wrong-password-1")
    assert response.status_code == 401
    assert f'name="next" value="{target}"' in response.text


def test_rate_limited_login_keeps_next(client):
    target = "http://casaos.local:5173/stocks"
    for _ in range(50):
        _, response = _form_login(client, target, password="wrong-password-1")
        if response.status_code == 429:
            break
    assert response.status_code == 429
    assert f'name="next" value="{target}"' in response.text


def test_logged_in_get_login_follows_next(logged_in):
    target = "http://casaos.local:5173/stocks"
    response = logged_in.get("/login", params={"next": target}, follow_redirects=False)
    assert response.status_code == 303 and response.headers["location"] == target
    response = logged_in.get("/login", params={"next": "http://evil.example/"}, follow_redirects=False)
    assert response.status_code == 303 and response.headers["location"] == "/"


def test_csp_form_action_lists_return_origins_only(client):
    csp = client.get("/login").headers["Content-Security-Policy"]
    assert f"form-action 'self' {ORIGIN}" in csp
    assert csp.count(ORIGIN) == 1


def test_csp_header_adds_origins_to_form_action_only():
    plain = csp_header("http://j:8888")
    widened = csp_header("http://j:8888", ("http://a:1", "https://b"))
    assert "form-action 'self';" in plain
    assert widened == plain.replace("form-action 'self';", "form-action 'self' http://a:1 https://b;")


@pytest.fixture
def empty_client(settings, fake_queue, fake_scheduler, db, fake_sql):
    """An app with JOBRUNNER_RETURN_ORIGINS empty: the setting every existing deployment starts with."""
    unset = dataclasses.replace(settings, return_origins=())
    return TestClient(create_app(unset, queue=fake_queue, scheduler=fake_scheduler, db=db, sql_engine=fake_sql,
                                 start_background=False))


def test_empty_setting_ignores_next_everywhere(empty_client):
    target = "http://casaos.local:5173/x"
    page = empty_client.get("/login", params={"next": target})
    assert 'name="next"' not in page.text
    csp = page.headers["Content-Security-Policy"]
    assert "form-action 'self';" in csp and "casaos" not in csp
    response = empty_client.post("/login", data={"username": "admin", "password": TEST_PASSWORD, "next": target,
                                                 "csrf_token": CSRF_RE.search(page.text).group(1)},
                                 follow_redirects=False)
    assert response.status_code == 303 and response.headers["location"] == "/"
    response = empty_client.get("/login", params={"next": target}, follow_redirects=False)
    assert response.status_code == 303 and response.headers["location"] == "/"
