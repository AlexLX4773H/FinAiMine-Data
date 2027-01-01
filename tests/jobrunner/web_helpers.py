"""Logging in and listing routes, shared by the web tests."""

import re

from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

TEST_PASSWORD = "test-password-123"
CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')


def login_client(app, username="admin", password=TEST_PASSWORD) -> TestClient:
    c = TestClient(app)
    page = c.get("/login")
    token = CSRF_RE.search(page.text).group(1)
    r = c.post("/login", data={"username": username, "password": password, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 303
    return c


def login_ui_client(app, username: str, password: str) -> TestClient:
    c = TestClient(app)
    page = c.get("/ui/login")
    token = CSRF_RE.search(page.text).group(1)
    r = c.post("/ui/login", data={"username": username, "password": password, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 303
    return c


def api_routes(routes):
    """Yield every APIRoute, recursing into FastAPI's lazy _IncludedRouter wrappers."""
    for route in routes:
        inner = getattr(route, "original_router", None)
        if inner is not None:
            yield from api_routes(inner.routes)
        elif isinstance(route, APIRoute):
            yield route
