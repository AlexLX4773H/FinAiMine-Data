"""The admin's Users page and everyone's Account page."""

import re
from dataclasses import replace

from fastapi.testclient import TestClient

from jobrunner.main import create_app
from jobrunner.users import Users

ENV_ADMIN_MSG = "The admin is set in deploy/casaos/.env."
MISMATCH_MSG = "The passwords don't match."
GOOD = "a-good-password-1"


def post(c, url, **data):
    return c.post(url, data=data, headers={"X-CSRF-Token": c.csrf}, follow_redirects=False)


def add_user(admin, username, role="writer", password=GOOD):
    return post(admin, "/users", username=username, role=role, password=password, confirm=password)


def test_admin_adds_a_user_who_can_log_in(client_as, client, login):
    admin = client_as("admin")
    r = add_user(admin, "Newbie", "writer")
    assert r.status_code == 303 and r.headers["location"] == "/users"
    page = admin.get("/users").text
    assert "newbie" in page and "Writer" in page
    assert login(client, password=GOOD, username="newbie").status_code == 303
    assert client.get("/", follow_redirects=False).status_code == 200


def test_add_user_errors(client_as):
    admin = client_as("admin")
    r = post(admin, "/users", username="sam", role="reader", password=GOOD, confirm="something-else-1")
    assert r.status_code == 400 and MISMATCH_MSG in r.text
    assert 'value="sam"' in r.text  # the form keeps what was typed
    r = add_user(admin, "admin")
    assert r.status_code == 400 and "That username is taken." in r.text
    r = add_user(admin, "sam", "admin")
    assert r.status_code == 400 and "Pick Viewer, Reader, Reader+, Writer or Contributor." in r.text
    r = add_user(admin, "sam", "reader", "short")
    assert r.status_code == 400 and "Passwords are 12 to 256 characters." in r.text
    r = add_user(admin, "x!", "reader")
    assert r.status_code == 400 and "Usernames are 3–32 characters: a–z, 0–9, dot, underscore, hyphen." in r.text
    assert add_user(admin, "sam").status_code == 303
    assert "That username is taken." in add_user(admin, "SAM").text


def test_users_page_defaults_new_users_to_viewer_and_tokens_to_reader(client_as):
    admin = client_as("admin")
    page = admin.get("/users").text
    add_form = page.split('action="/users"', 1)[1].split("</form>", 1)[0]
    assert '<option value="viewer" selected>Viewer</option>' in add_form
    assert '<option value="reader_plus">Reader+</option>' in add_form
    assert "Viewer uses the dashboard only" in page
    token_form = page.split('action="/users/tokens"', 1)[1].split("</form>", 1)[0]
    assert 'value="viewer"' not in token_form
    assert 'value="reader_plus"' not in token_form
    assert '<option value="reader" selected>Reader</option>' in token_form
    r = add_user(admin, "guest", "viewer")
    assert r.status_code == 303 and r.headers["location"] == "/users"
    assert "guest" in admin.get("/users").text and "Viewer" in admin.get("/users").text


def test_role_change_applies_on_next_click(client_as, fake_queue):
    admin, writer = client_as("admin"), client_as("writer")
    run = lambda: writer.post("/jobs/qa_checks/run", headers={"X-CSRF-Token": writer.csrf}, follow_redirects=False)
    assert run().status_code == 303
    r = post(admin, "/users/writer1/role", role="reader")
    assert r.status_code == 303 and r.headers["location"] == "/users"
    assert run().status_code == 403
    assert len(fake_queue.enqueued) == 1
    r = post(admin, "/users/writer1/role", role="admin")
    assert r.status_code == 400 and "Pick Viewer, Reader, Reader+, Writer or Contributor." in r.text


def test_reset_disable_delete_log_the_user_out(client_as, client, login):
    admin, writer = client_as("admin"), client_as("writer")
    assert writer.get("/", follow_redirects=False).status_code == 200
    assert post(admin, "/users/writer1/password", password=GOOD, confirm="different-pass-1").status_code == 400
    assert writer.get("/", follow_redirects=False).status_code == 200  # a failed reset changes nothing
    assert post(admin, "/users/writer1/password", password=GOOD, confirm=GOOD).status_code == 303
    assert writer.get("/", follow_redirects=False).status_code == 303
    assert login(client, password=GOOD, username="writer1").status_code == 303

    assert post(admin, "/users/writer1/disable", disabled="1").status_code == 303
    assert client.get("/", follow_redirects=False).status_code == 303
    assert "Disabled" in admin.get("/users").text
    assert login(client, password=GOOD, username="writer1").status_code == 401
    assert post(admin, "/users/writer1/disable", disabled="0").status_code == 303
    assert login(client, password=GOOD, username="writer1").status_code == 303
    assert client.get("/", follow_redirects=False).status_code == 200

    assert post(admin, "/users/writer1/delete").status_code == 303
    assert client.get("/", follow_redirects=False).status_code == 303
    assert "writer1" not in admin.get("/users").text
    r = post(admin, "/users/writer1/delete")
    assert r.status_code == 400 and "No such user." in r.text


def test_htmx_delete_redirects_and_errors_as_text(client_as):
    admin, _ = client_as("admin"), client_as("writer")
    r = admin.post("/users/writer1/delete", headers={"X-CSRF-Token": admin.csrf, "HX-Request": "true"})
    assert r.status_code == 204 and r.headers["HX-Redirect"] == "/users"
    r = admin.post("/users/writer1/delete", headers={"X-CSRF-Token": admin.csrf, "HX-Request": "true"})
    assert r.status_code == 400 and r.text == "No such user."


def test_demoting_a_contributor_shows_the_jupyter_notice(client_as):
    admin, _ = client_as("admin"), client_as("contributor")
    r = post(admin, "/users/contributor1/role", role="writer")
    assert r.headers["location"] == "/users?jupyter=contributor1"
    text = admin.get(r.headers["location"]).text
    assert "contributor1 may still have JupyterLab open." in text
    assert "docker compose restart finaimine-workspace (CasaOS: stop and start the app)." in text


def test_disabling_or_deleting_a_contributor_shows_the_jupyter_notice(client_as):
    admin, _ = client_as("admin"), client_as("contributor")
    r = post(admin, "/users/contributor1/disable", disabled="1")
    assert r.headers["location"] == "/users?jupyter=contributor1"
    assert post(admin, "/users/contributor1/disable", disabled="0").headers["location"] == "/users"
    assert post(admin, "/users/contributor1/delete").headers["location"] == "/users?jupyter=contributor1"
    r = admin.post("/users/contributor1/delete", headers={"X-CSRF-Token": admin.csrf, "HX-Request": "true"})
    assert r.status_code == 400  # already gone: no notice


def test_htmx_delete_of_a_contributor_redirects_with_the_notice(client_as):
    admin, _ = client_as("admin"), client_as("contributor")
    r = admin.post("/users/contributor1/delete", headers={"X-CSRF-Token": admin.csrf, "HX-Request": "true"})
    assert r.status_code == 204 and r.headers["HX-Redirect"] == "/users?jupyter=contributor1"


def test_reader_to_writer_shows_no_notice(client_as):
    admin, _ = client_as("admin"), client_as("reader")
    r = post(admin, "/users/reader1/role", role="writer")
    assert r.headers["location"] == "/users"
    assert "may still have JupyterLab open." not in admin.get("/users").text
    r = post(admin, "/users/reader1/role", role="contributor")  # promoting someone: nothing to cut off
    assert r.headers["location"] == "/users"


def test_jupyter_name_in_the_url_is_escaped(client_as):
    admin = client_as("admin")
    text = admin.get("/users", params={"jupyter": "<script>alert(1)</script>"}).text
    assert "<script>alert(1)</script>" not in text
    assert "&lt;script&gt;alert(1)&lt;/script&gt; may still have JupyterLab open." in text


def test_env_admin_row_is_read_only(client_as):
    admin = client_as("admin")
    page = admin.get("/users").text
    assert "from .env" in page
    assert "/users/admin/" not in page  # no controls on the admin's row
    for action, data in (("delete", {}), ("role", {"role": "reader"}), ("disable", {"disabled": "1"}),
                         ("password", {"password": GOOD, "confirm": GOOD})):
        r = post(admin, f"/users/admin/{action}", **data)
        assert r.status_code == 400 and ENV_ADMIN_MSG in r.text, action
    r = post(admin, "/users/ADMIN/delete")
    assert r.status_code == 400 and ENV_ADMIN_MSG in r.text


def test_contributor_option_carries_the_warning(client_as):
    page = client_as("admin").get("/users").text
    assert "Contributor — can run any code; give only to people you'd trust as admin" in page.replace("&#39;", "'")


def test_non_admins_cannot_reach_users(client_as, client):
    assert client.get("/users", follow_redirects=False).status_code == 303
    c = client_as("contributor")
    assert c.get("/users").status_code == 403
    assert post(c, "/users", username="sam", role="reader", password=GOOD, confirm=GOOD).status_code == 403
    assert post(c, "/users/contributor1/delete").status_code == 403


def test_change_own_password_keeps_you_logged_in(client_as, client, login):
    w = client_as("writer")
    new = "brand-new-password-1"
    r = post(w, "/account/password", current="wrong-password-1", new=new, confirm=new)
    assert r.status_code == 400 and "Your current password is wrong." in r.text
    r = post(w, "/account/password", current="writer-password-1", new=new, confirm="nope")
    assert r.status_code == 400 and MISMATCH_MSG in r.text
    r = post(w, "/account/password", current="writer-password-1", new="short", confirm="short")
    assert r.status_code == 400 and "Passwords are 12 to 256 characters." in r.text
    assert w.get("/", follow_redirects=False).status_code == 200
    r = post(w, "/account/password", current="writer-password-1", new=new, confirm=new)
    assert r.status_code == 303 and r.headers["location"] == "/account?changed=1"
    assert w.get("/", follow_redirects=False).status_code == 200  # the session was re-issued
    assert "Password changed." in w.get("/account?changed=1").text
    assert "Password changed." not in w.get("/account").text
    assert post(w, "/jobs/qa_checks/run").status_code == 403  # old CSRF token is rejected after rotation
    w.csrf = re.search(r'name="csrf-token" content="([^"]+)"', w.get("/account").text).group(1)
    assert post(w, "/jobs/qa_checks/run").status_code == 303  # refreshed CSRF token works
    assert login(client, password="writer-password-1", username="writer1").status_code == 401
    assert login(client, password=new, username="writer1").status_code == 303


def test_other_sessions_end_when_you_change_your_password(client_as, client, login):
    w = client_as("writer")
    other = client
    assert login(other, password="writer-password-1", username="writer1").status_code == 303
    new = "brand-new-password-1"
    assert post(w, "/account/password", current="writer-password-1", new=new, confirm=new).status_code == 303
    assert other.get("/", follow_redirects=False).status_code == 303


def test_admin_account_page_points_to_env(client_as):
    admin = client_as("admin")
    page = admin.get("/account").text
    assert "Your password is set in deploy/casaos/.env." in page
    assert 'action="/account/password"' not in page
    r = post(admin, "/account/password", current="x", new=GOOD, confirm=GOOD)
    assert r.status_code == 400 and "Your password is set in deploy/casaos/.env." in r.text


def test_account_page_shows_the_form_and_role(client_as, client):
    page = client_as("reader").get("/account").text
    assert 'action="/account/password"' in page and "reader1" in page and "Reader" in page
    assert client.get("/account", follow_redirects=False).status_code == 303


def test_users_link_only_for_admin(client_as):
    link = 'href="/users"'
    pages = {role: client_as(role).get("/").text for role in ("admin", "reader", "writer", "contributor")}
    assert link in pages["admin"]
    assert not any(link in pages[role] for role in ("reader", "writer", "contributor"))
    assert all('href="/account"' in page for page in pages.values())


def test_users_page_marks_its_nav_entry_active(client_as):
    assert 'href="/users" class="nav-link active" aria-current="page"' in client_as("admin").get("/users").text


def shadowed_admin_app(settings, db, fake_queue, fake_scheduler, fake_sql, db_user="bob"):
    """An app whose .env admin is called `db_user`, which already exists as a DB user (a rename in .env)."""
    Users(db, settings).create(db_user, "writer", "bob-password-123")
    env_settings = replace(settings, username=db_user)
    return env_settings, create_app(env_settings, queue=fake_queue, scheduler=fake_scheduler, db=db,
                                    sql_engine=fake_sql, start_background=False)


def login_as_env_admin(app, settings):
    client = TestClient(app)
    token = re.search(r'name="csrf-token" content="([^"]+)"', client.get("/login").text).group(1)
    r = client.post("/login", data={"username": settings.username, "password": settings.password,
                                    "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 303
    client.csrf = re.search(r'name="csrf-token" content="([^"]+)"', client.get("/").text).group(1)
    return client


def test_a_db_user_shadowed_by_the_env_admin_can_be_deleted(settings, db, fake_queue, fake_scheduler, fake_sql):
    env_settings, app = shadowed_admin_app(settings, db, fake_queue, fake_scheduler, fake_sql)
    admin = login_as_env_admin(app, env_settings)
    assert db.get_user("bob") is not None
    assert post(admin, "/users/bob/delete").status_code == 303
    assert db.get_user("bob") is None
    # nothing is left to shadow, so the admin name is read-only again
    r = post(admin, "/users/bob/delete")
    assert r.status_code == 400 and ENV_ADMIN_MSG in r.text


def test_a_shadowed_db_user_can_only_be_deleted_not_changed(settings, db, fake_queue, fake_scheduler, fake_sql):
    env_settings, app = shadowed_admin_app(settings, db, fake_queue, fake_scheduler, fake_sql)
    admin = login_as_env_admin(app, env_settings)
    for action, data in (("role", {"role": "reader"}), ("disable", {"disabled": "1"}),
                         ("password", {"password": GOOD, "confirm": GOOD})):
        r = post(admin, f"/users/bob/{action}", **data)
        assert r.status_code == 400 and ENV_ADMIN_MSG in r.text, action
    assert db.get_user("bob").role == "writer" and not db.get_user("bob").disabled
