"""The config and run-state API (NEW_PLAN_06 D9), used with an API token or the session cookie."""

import json
from datetime import date

import pytest

from config import store
from config.store import KeyRange, SourceState
from jobrunner import tokens

TEST_TOKEN_NAME = "finaimine-ai"
RANGE = KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))


@pytest.fixture
def admin_token(db):
    """admin_token(role): a new API token with that role, as the admin would make it on the Users page."""
    return lambda role: tokens.create(db, TEST_TOKEN_NAME, role)


def _bearer(raw):
    return {"Authorization": f"Bearer {raw}"}


def test_bearer_reads_config_and_gets_an_etag(client, admin_token):
    r = client.get("/api/config/universe", headers={"Authorization": f"Bearer {admin_token('reader')}"})
    assert r.status_code == 200 and r.headers["ETag"].startswith('"') and "stocks" in r.json()


def test_put_needs_if_match_and_refuses_stale(client, admin_token):
    auth = {"Authorization": f"Bearer {admin_token('contributor')}"}
    doc = client.get("/api/config/ingestion", headers=auth)
    body = {**doc.json(), "backfill_years": 15}
    assert client.put("/api/config/ingestion", json=body, headers=auth).status_code == 428
    ok = client.put("/api/config/ingestion", json=body, headers={**auth, "If-Match": doc.headers["ETag"]})
    assert ok.status_code == 200
    stale = client.put("/api/config/ingestion", json=body, headers={**auth, "If-Match": doc.headers["ETag"]})
    assert stale.status_code == 412


def test_reader_token_cannot_write(client, admin_token):
    auth = {"Authorization": f"Bearer {admin_token('reader')}", "If-Match": '"x"'}
    assert client.put("/api/config/ingestion", json={}, headers=auth).status_code == 403


def test_bearer_is_ignored_outside_the_api(client, admin_token):
    r = client.get("/", headers={"Authorization": f"Bearer {admin_token('contributor')}"},  # the Jobs page
                   follow_redirects=False)
    assert r.status_code in (302, 303, 401)


def test_revoked_token_is_refused_at_once(client, admin_token, db):
    raw = admin_token("reader")
    tokens.revoke(db, TEST_TOKEN_NAME)
    r = client.get("/api/config", headers={"Authorization": f"Bearer {raw}"})
    assert r.status_code == 401 and r.headers["WWW-Authenticate"] == "Bearer"
    assert r.json() == {"detail": "invalid token"}


def test_saving_returns_the_new_etag_and_keeps_the_file_readable(client, admin_token):
    auth = _bearer(admin_token("contributor"))
    doc = client.get("/api/config/ingestion", headers=auth)
    r = client.put("/api/config/ingestion", content=json.dumps({**doc.json(), "backfill_years": 15}),
                   headers={**auth, "If-Match": doc.headers["ETag"], "Content-Type": "application/json"})
    text, tag = store.read_text("ingestion")
    assert r.json() == {"etag": tag} and r.headers["ETag"] == f'"{tag}"'
    assert '\n  "backfill_years": 15,' in text
    assert store.list_history("ingestion")[0].who == "token-finaimine-ai"


def test_invalid_put_lists_the_problems(client, admin_token):
    auth = _bearer(admin_token("contributor"))
    doc = client.get("/api/config/ingestion", headers=auth)
    r = client.put("/api/config/ingestion", json={**doc.json(), "backfill_years": 99},
                   headers={**auth, "If-Match": doc.headers["ETag"]})
    assert r.status_code == 422 and [e["loc"] for e in r.json()["errors"]] == ["backfill_years"]


def test_put_that_is_not_json_gives_422(client, admin_token):
    auth = _bearer(admin_token("contributor"))
    r = client.put("/api/config/ingestion", content="{not json",
                   headers={**auth, "If-Match": '"x"', "Content-Type": "application/json"})
    assert r.status_code == 422 and r.json()["errors"][0]["loc"] == "line 1 column 2"


def test_oversized_put_gives_413(client, admin_token):
    auth = _bearer(admin_token("contributor"))
    big = json.dumps({"schema_version": 1, "padding": "x" * (512 * 1024)})
    r = client.put("/api/config/ingestion", content=big,
                   headers={**auth, "If-Match": '"x"', "Content-Type": "application/json"})
    assert r.status_code == 413


def test_config_list_history_and_restore(client, admin_token):
    auth = _bearer(admin_token("contributor"))
    listing = client.get("/api/config", headers=auth).json()
    assert [f["name"] for f in listing] == list(store.CONFIG_NAMES)
    assert all(f["valid"] and len(f["etag"]) == 64 and f["updated_at"] for f in listing)
    doc = client.get("/api/config/ingestion", headers=auth)
    client.put("/api/config/ingestion", json={**doc.json(), "backfill_years": 15},
               headers={**auth, "If-Match": doc.headers["ETag"]})
    history = client.get("/api/config/ingestion/history", headers=auth).json()
    assert history[0]["who"] == "token-finaimine-ai" and set(history[0]) == {"version", "saved_at", "who"}
    r = client.post(f"/api/config/ingestion/restore/{history[0]['version']}", headers=auth)
    assert r.status_code == 200 and "etag" in r.json()
    assert store.load("ingestion").backfill_years == 10
    assert client.post("/api/config/ingestion/restore/..%2Fx.json", headers=auth).status_code == 404


def test_a_broken_file_gives_422_with_its_etag(client, admin_token):
    (store.root() / "universe.json").write_text('{"schema_version": 1,', encoding="utf-8")
    r = client.get("/api/config/universe", headers=_bearer(admin_token("reader")))
    body = r.json()
    assert r.status_code == 422 and len(body["etag"]) == 64 and body["errors"][0]["loc"].startswith("line 1")


def test_unknown_names_are_404(client, admin_token):
    auth = _bearer(admin_token("reader"))
    assert client.get("/api/config/secrets", headers=auth).status_code == 404
    assert client.get("/api/config/secrets/history", headers=auth).status_code == 404
    assert client.get("/api/state/nope", headers=auth).status_code == 404


def test_state_lists_every_source(client, admin_token):
    store.save_state("prices", SourceState(source="prices", keys={"TCS.NS": RANGE}))
    auth = _bearer(admin_token("reader"))
    everything = client.get("/api/state", headers=auth).json()
    assert set(everything) == set(store.state_sources())
    assert set(everything["prices"]) >= {"last_success", "last_attempt"}
    one = client.get("/api/state/prices", headers=auth).json()
    assert one["keys"]["TCS.NS"] == {"covered_from": "2021-12-09", "last_date": "2026-12-08"}


def test_writer_token_queues_a_reset(client, admin_token, fake_queue):
    r = client.post("/api/state/prices/reset", json={"keys": ["TCS.NS", "INFY.NS"]},
                    headers=_bearer(admin_token("writer")))
    assert r.status_code == 202 and r.json() == {"run_id": "run000000001"}
    assert fake_queue.enqueued == [("reset_state", {"source": "prices", "keys": "TCS.NS,INFY.NS"}, "manual")]
    assert fake_queue.started_by == ["token-finaimine-ai"]


@pytest.mark.parametrize("body", [{"keys": []}, {"keys": "TCS.NS"}, {}, {"keys": ["A B"]}])
def test_reset_needs_a_list_of_valid_keys(client, admin_token, fake_queue, body):
    r = client.post("/api/state/prices/reset", json=body, headers=_bearer(admin_token("writer")))
    assert r.status_code == 422 and fake_queue.enqueued == []


def test_reset_of_a_source_without_dates_is_404(client, admin_token, fake_queue):
    r = client.post("/api/state/news/reset", json={"keys": ["TCS.NS"]}, headers=_bearer(admin_token("writer")))
    assert r.status_code == 404 and fake_queue.enqueued == []


def test_cookie_put_needs_the_csrf_header(client_as):
    c = client_as("contributor")
    doc = c.get("/api/config/ingestion")
    body = {**doc.json(), "backfill_years": 6}
    assert c.put("/api/config/ingestion", json=body, headers={"If-Match": doc.headers["ETag"]}).status_code == 403
    ok = c.put("/api/config/ingestion", json=body, headers={"If-Match": doc.headers["ETag"], "X-CSRF-Token": c.csrf})
    assert ok.status_code == 200
    assert store.list_history("ingestion")[0].who == "contributor1"


def test_no_login_gets_401_json(client):
    r = client.get("/api/config")
    assert r.status_code == 401 and r.json()["detail"] == "login required"
