"""JupyterLab trusts the job app's login: the verdicts, the cache, get_user and the /login redirect."""

import base64
import json
from io import BytesIO
from urllib.parse import urlencode

import pytest
from itsdangerous import TimestampSigner
from jupyter_server.auth import AllowAllAuthorizer, User
from jupyter_server.base.handlers import JupyterHandler
from jupyter_server.services.api.handlers import IdentityHandler
from tornado import web
from tornado.httpclient import AsyncHTTPClient, HTTPResponse
from tornado.httpserver import HTTPServer
from tornado.simple_httpclient import HTTPTimeoutError
from tornado.testing import bind_unused_port

from workspace import jupyter_auth
from workspace.jupyter_auth import (
    CACHE_S, AppLoginIdentityProvider, AppLoginRedirectHandler, WhoamiCache, verdict,
)

LOGIN_URL = "http://192.168.1.50:8090/login"
FORBIDDEN_URL = "http://192.168.1.50:8090/notebooks?jupyter=forbidden"


@pytest.fixture
def anyio_backend():
    return "asyncio"


def test_verdicts():
    assert verdict(200, {"user": "bob", "role": "contributor"}) == ("allow", "bob")
    assert verdict(200, {"user": "admin", "role": "admin"}) == ("allow", "admin")
    assert verdict(200, {"user": "w", "role": "writer"}) == ("forbid", None)
    assert verdict(200, {"user": "v", "role": "viewer"}) == ("forbid", None)
    assert verdict(401, {}) == ("login", None)
    assert verdict(500, {}) == ("login", None)


@pytest.mark.parametrize("status, payload", [
    (200, {"user": "v", "role": "viewer"}),
    (200, {"user": "r", "role": "reader"}),
    (200, {}),
    (200, {"user": "bob"}),
    (200, {"role": "admin"}),
    (200, {"user": "bob", "role": "superuser"}),
    (200, {"user": "bob", "role": "Admin"}),
    (200, {"user": "bob", "role": ["admin"]}),
    (200, {"user": 7, "role": "admin"}),
    (200, {"user": None, "role": "admin"}),
    (200, {"user": "", "role": "admin"}),
    (200, ["bob", "admin"]),
    (302, {"user": "bob", "role": "admin"}),
    (401, {"user": "bob", "role": "admin"}),
])
def test_odd_answers_never_let_anyone_in(status, payload):
    assert verdict(status, payload)[0] != "allow"


def test_a_blank_user_means_login():
    assert verdict(200, {"user": "   ", "role": "admin"}) == ("login", None)


def test_cache_expires_and_never_keeps_the_raw_cookie():
    cache = WhoamiCache(); cache.put("raw-cookie", ("allow", "bob"), now=0.0)
    assert cache.get("raw-cookie", now=29.0) == ("allow", "bob")
    assert cache.get("raw-cookie", now=31.0) is None
    assert "raw-cookie" not in repr(cache.__dict__)


def test_cache_drops_expired_answers_and_stays_bounded():
    cache = WhoamiCache(max_entries=3)
    cache.put("a", ("allow", "a"), now=0.0)
    cache.put("b", ("login", None), now=CACHE_S + 1)  # "a" has expired: dropped on this put
    assert len(cache) == 1
    for name in "cdef":
        cache.put(name, ("forbid", None), now=CACHE_S + 2)
    assert len(cache) == 3  # the oldest go first
    assert cache.get("b", now=CACHE_S + 2) is None and cache.get("f", now=CACHE_S + 2) == ("forbid", None)


# ---------------------------------------------------------------- get_user, with a fake HTTP client


class FakeHandler:
    """What get_user reads from a Jupyter handler: the request's cookies."""

    def __init__(self, cookies):
        self.cookies = cookies

    def get_cookie(self, name, default=None):
        return self.cookies.get(name, default)


class FakeClient:
    """Stands in for AsyncHTTPClient(): records each request and answers from a script."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.requests = []

    def __call__(self):
        return self

    async def fetch(self, request, raise_error=True):
        self.requests.append(request)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        code, body = answer
        return HTTPResponse(request, code, buffer=BytesIO(body))


def whoami(user, role):
    return 200, json.dumps({"user": user, "role": role}).encode()


@pytest.fixture
def provider():
    return AppLoginIdentityProvider(app_url="http://jobs.test:8090/", login_url=LOGIN_URL, forbidden_url=FORBIDDEN_URL)


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(jupyter_auth, "monotonic", lambda: now[0])
    return now


def use(monkeypatch, client):
    monkeypatch.setattr(jupyter_auth, "AsyncHTTPClient", client)
    return client


@pytest.mark.anyio
async def test_a_contributor_is_let_in_and_only_the_session_cookie_is_sent(monkeypatch, provider, clock):
    client = use(monkeypatch, FakeClient(whoami("bob", "contributor")))
    user = await provider.get_user(FakeHandler({"finaimine_session": "abc.def", "_xsrf": "2|x", "other": "1"}))
    assert isinstance(user, User) and user.username == "bob"
    (request,) = client.requests
    assert request.url == "http://jobs.test:8090/api/whoami"
    assert dict(request.headers) == {"Cookie": "finaimine_session=abc.def"}
    assert (request.connect_timeout, request.request_timeout, request.follow_redirects) == (3, 3, False)


@pytest.mark.anyio
@pytest.mark.parametrize("answer", [
    whoami("w", "writer"),
    whoami("r", "reader"),
    whoami("v", "viewer"),
    (401, b'{"detail": "login required"}'),
    (500, b"oops"),
    (302, b""),
    (200, b"not json"),
    (200, b'["bob", "admin"]'),
    HTTPTimeoutError("Timeout"),
    ConnectionRefusedError(),
])
async def test_anyone_else_gets_no_user(monkeypatch, provider, clock, answer):
    use(monkeypatch, FakeClient(answer))
    assert await provider.get_user(FakeHandler({"finaimine_session": "abc.def"})) is None


@pytest.mark.anyio
@pytest.mark.parametrize("cookies", [
    {},
    {"finaimine_session": ""},
    {"finaimine_session": "a b"},
    {"finaimine_session": "abc\r\nX-Evil: 1"},
    {"finaimine_session": "x" * 4097},
])
async def test_no_or_malformed_cookie_never_asks_the_app(monkeypatch, provider, clock, cookies):
    client = use(monkeypatch, FakeClient())
    assert await provider.get_user(FakeHandler(cookies)) is None
    assert client.requests == []


@pytest.mark.anyio
async def test_answers_are_cached_for_30_seconds(monkeypatch, provider, clock):
    client = use(monkeypatch, FakeClient(whoami("bob", "admin"), whoami("bob", "writer")))
    assert (await provider.get_user(FakeHandler({"finaimine_session": "abc.def"}))).username == "bob"
    clock[0] += CACHE_S - 1
    assert (await provider.get_user(FakeHandler({"finaimine_session": "abc.def"}))).username == "bob"
    assert len(client.requests) == 1
    clock[0] += 2
    assert await provider.get_user(FakeHandler({"finaimine_session": "abc.def"})) is None  # asked again: a writer
    assert len(client.requests) == 2


@pytest.mark.anyio
async def test_two_cookies_never_share_an_answer(monkeypatch, provider, clock):
    client = use(monkeypatch, FakeClient(whoami("bob", "admin"), whoami("w", "writer")))
    a, b = FakeHandler({"finaimine_session": "cookie.a"}), FakeHandler({"finaimine_session": "cookie.b"})
    assert (await provider.get_user(a)).username == "bob"
    assert await provider.get_user(b) is None
    clock[0] += CACHE_S - 1
    # Fresh requests (new handlers), both answered from the cache: each cookie keeps its own answer.
    a, b = FakeHandler({"finaimine_session": "cookie.a"}), FakeHandler({"finaimine_session": "cookie.b"})
    assert await provider.get_user(b) is None
    assert (await provider.get_user(a)).username == "bob"
    assert [r.headers["Cookie"] for r in client.requests] == ["finaimine_session=cookie.a",
                                                              "finaimine_session=cookie.b"]


@pytest.mark.anyio
async def test_a_failed_request_is_not_cached(monkeypatch, provider, clock):
    client = use(monkeypatch, FakeClient(HTTPTimeoutError("Timeout"), whoami("bob", "admin")))
    assert await provider.get_user(FakeHandler({"finaimine_session": "abc.def"})) is None
    assert (await provider.get_user(FakeHandler({"finaimine_session": "abc.def"}))).username == "bob"
    assert len(client.requests) == 2


def test_a_real_session_cookie_has_the_accepted_shape():
    # Starlette's SessionMiddleware: base64 JSON, signed by itsdangerous (see tests/jobrunner/test_web.py).
    data = base64.b64encode(json.dumps({"user": "bob", "epoch": 1, "iat": 2, "csrf": "c" * 43}).encode())
    cookie = TimestampSigner("s" * 40).sign(data).decode()
    assert jupyter_auth.looks_like_a_session(cookie)


# ---------------------------------------------------------------- in a real Jupyter (tornado) app


class LabPage(JupyterHandler):
    """A JupyterLab page, guarded the way Jupyter guards its pages."""

    @web.authenticated
    def get(self):
        self.write("lab")


class FakeWhoami(web.RequestHandler):
    """The job app's /api/whoami: the cookie names the role; records what JupyterLab sent."""

    seen = []

    def get(self):
        FakeWhoami.seen.append(self.request.headers.get("Cookie"))
        role = self.get_cookie("finaimine_session", "")
        if role not in ("admin", "contributor", "writer", "reader_plus", "reader", "viewer"):
            self.set_status(401)
            self.finish({"detail": "login required"})
            return
        self.finish({"user": role + "1", "role": role})


@pytest.fixture
async def jupyter():
    """A tornado app wired as Jupyter wires it, plus the fake job app, on one local port.
    Returns get(path, session=None, method="GET") -> the response (redirects not followed)."""
    sock, port = bind_unused_port()
    provider = AppLoginIdentityProvider(app_url=f"http://127.0.0.1:{port}", login_url=LOGIN_URL,
                                        forbidden_url=FORBIDDEN_URL, token="")
    handlers = provider.get_handlers() + [(r"/lab", LabPage), (r"/api/me", IdentityHandler),
                                          (r"/api/whoami", FakeWhoami)]
    app = web.Application(handlers, identity_provider=provider, login_url="/login", base_url="/",
                          authorizer=AllowAllAuthorizer(identity_provider=provider), allow_remote_access=True,
                          allow_unauthenticated_access=False, xsrf_cookies=True, cookie_secret="x" * 32)
    server = HTTPServer(app)
    server.add_sockets([sock])
    FakeWhoami.seen = []

    async def get(path, session=None, method="GET"):
        headers = {"Cookie": f"_xsrf=2|a|b|c; finaimine_session={session}"} if session else {}
        return await AsyncHTTPClient().fetch(f"http://127.0.0.1:{port}{path}", method=method, headers=headers,
                                             follow_redirects=False, raise_error=False)

    yield get
    server.stop()
    await server.close_all_connections()


def test_login_handler_is_the_redirect():
    provider = AppLoginIdentityProvider()
    assert provider.login_handler_class is AppLoginRedirectHandler
    assert ("/login", AppLoginRedirectHandler) in provider.get_handlers()


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["GET", "HEAD"])
@pytest.mark.parametrize("session, target", [
    (None, LOGIN_URL),
    ("nobody", LOGIN_URL),
    ("viewer", FORBIDDEN_URL),
    ("reader", FORBIDDEN_URL),
    ("reader_plus", FORBIDDEN_URL),
    ("writer", FORBIDDEN_URL),
    ("contributor", "/"),
    ("admin", "/"),
])
async def test_login_page_sends_the_browser_on(jupyter, session, target, method):
    r = await jupyter("/login?next=%2Flab", session, method)
    assert r.code == 302 and r.headers["Location"] == target


@pytest.mark.anyio
@pytest.mark.parametrize("next_url", ["http://evil.example/x", "//evil.example/x", "/%2F%2Fevil.example"])
@pytest.mark.parametrize("session, target", [(None, LOGIN_URL), ("writer", FORBIDDEN_URL), ("admin", "/")])
async def test_login_page_never_follows_next(jupyter, next_url, session, target):
    r = await jupyter("/login?" + urlencode({"next": next_url}), session)
    assert r.code == 302 and r.headers["Location"] == target


@pytest.mark.anyio
async def test_one_login_request_asks_the_app_once_when_it_is_down(monkeypatch, jupyter):
    client = use(monkeypatch, FakeClient(HTTPTimeoutError("Timeout"), HTTPTimeoutError("Timeout")))
    r = await jupyter("/login?next=%2Flab", "contributor")
    assert r.code == 302 and r.headers["Location"] == LOGIN_URL
    assert len(client.requests) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("session", [None, "nobody", "viewer", "reader", "writer"])
async def test_pages_redirect_and_the_api_refuses_unless_let_in(jupyter, session):
    r = await jupyter("/lab", session)
    assert r.code == 302 and r.headers["Location"] == "/login?next=%2Flab"
    r = await jupyter("/api/me", session)
    assert r.code == 403


@pytest.mark.anyio
@pytest.mark.parametrize("session", ["contributor", "admin"])
async def test_contributor_and_admin_get_in(jupyter, session):
    r = await jupyter("/lab", session)
    assert r.code == 200 and r.body == b"lab"
    r = await jupyter("/api/me", session)
    assert r.code == 200 and json.loads(r.body)["identity"]["username"] == session + "1"
    assert set(FakeWhoami.seen) == {f"finaimine_session={session}"}  # never Jupyter's own _xsrf cookie
