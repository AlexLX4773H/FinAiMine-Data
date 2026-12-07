# FinAiMine Users and Roles — Implementation Plan

> 🆕 **NEW PLAN** · Status: **implemented** (2026-12-07) on `feat/users-roles` · Order: 01 → 03 → 04 → **05**
>
> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking. Every task ends with a test run and a commit.

**Goal:** Log in with a username and password from `.env`. The admin creates users as reader, writer or contributor, and each user can do only what their role allows, even if they try to get around it.

**Architecture:**
- **Users:** a new `users` table (SQLite migration 2) and `jobrunner/users.py` (scrypt hashes, sessions, role order). The admin is never stored: they come from `JOBRUNNER_USERNAME` / `JOBRUNNER_PASSWORD`.
- **Role checks:** every route declares its minimum role through one dependency factory, `need(role, csrf=…)`. A route-matrix test pins the mapping.
- **Readers:** the SQL editor is the only place they run anything, so its own Spark session drops the dangerous functions and file reads.
- **Secrets:** only the jobs container holds them. It starts as root so `/proc/1/environ` is unreadable, drops to `app` at once, marks itself non-dumpable, and its child processes get an environment without them.
- **JupyterLab:** trusts the app's login through `GET /api/whoami`.

**Tech Stack:** FastAPI · Starlette `SessionMiddleware` (itsdangerous) · Jinja2 · HTMX 2 · SQLite · stdlib `hashlib.scrypt` · Jupyter Server 2.21 `IdentityProvider` · PySpark 3.5.3 + Delta 3.2.1 · Docker Compose · pytest

**Spec:** the **Design** section below (approved 2026-12-06), plus [`NEW_PLAN_03`](NEW_PLAN_03_JOB_RUNNER_UI.md) (app stack, auth D8, theme) and [`NEW_PLAN_04`](NEW_PLAN_04_WORKSPACE.md) (SQL editor, JupyterLab, notebooks).

## Global Constraints

- No new dependencies. Passwords use stdlib `hashlib.scrypt` (n=16384, r=8, p=1, 16-byte salt), stored as `scrypt$16384$8$1$<salt b64>$<hash b64>`.
- Roles, lowest first: `reader` < `writer` < `contributor` < `admin`. Labels: `Reader`, `Writer`, `Contributor`, `Admin`. The DB stores only the first three. `admin` is the `.env` user.
- Usernames: strip, lowercase, then `^[a-z0-9._-]{3,32}$`. Passwords: 12 to 256 characters, for everyone.
- Sessions:
  - The cookie stays `finaimine_session` (SameSite=Strict).
  - The session payload is `{"user", "epoch", "iat", "csrf"}`.
  - A session ends 7 days after `iat`, even if the cookie keeps getting renewed.
- Fixed copy:
  - "Wrong username or password."
  - "Usernames are 3–32 characters: a–z, 0–9, dot, underscore, hyphen."
  - "Passwords are 12 to 256 characters."
  - "The passwords don't match."
  - "That username is taken."
  - "Pick reader, writer or contributor."
  - "Your current password is wrong."
  - "Password changed."
  - "Your password is set in deploy/casaos/.env."
  - "The admin is set in deploy/casaos/.env."
  - 403: "Your role ({Role}) can't do this. Ask the admin for {Needed} access." (admin-only routes: "Only the admin can do this.")
  - SQL block: "This SQL feature isn't allowed in the SQL editor. Use a notebook."
  - Contributor option: "Contributor — can run any code; give only to people you'd trust as admin"
  - JupyterLab notice: "{name} may still have JupyterLab open. To cut them off now, restart JupyterLab: docker compose restart finaimine-workspace (CasaOS: stop and start the app)."
- Never commit a real password: the templates keep `JOBRUNNER_PASSWORD` empty. Only your git-ignored `deploy/casaos/.env` holds it.
- The web process never imports pyspark (NEW_PLAN_03 rule).
- Tests that need Linux `/proc` skip on Windows. Tests that need a JVM are marked `spark` and run in the image.
- `docker-compose.yml` and `casaos-app.yml` stay in step (`tests/test_deploy_files.py`).

## Review Focus

1. **A password with `#`, `$` or quotes in `.env`** must reach the app unchanged. Templates and README say to wrap it in single quotes. → Task 1 test (`#` kept); Task 11 live check (the password has its full length in the container, admin login works).
2. **A username typed with capitals or spaces at login** (`" Admin "`) must log in. → Task 3 test.
3. **An HTMX poll after the session was revoked** (the admin reset the password while the user's tab polls the status bar) must answer `HX-Redirect: /login`, not a broken partial. → Task 3 test.
4. **An existing v1 database** (runs, schedules, pipelines) must migrate to v2 without losing anything, and old runs show no "by". → Task 2 test.
5. **A stale page**: a writer posting a contributor-only form must get a toast, not a blank swap. → Task 4 test.

## File Structure

| File | Responsibility |
|---|---|
| `jobrunner/users.py` (new) | `ROLES`, labels, `CurrentUser`, password hashing, `Users` (authenticate, sessions, CRUD) |
| `jobrunner/auth.py` | CSRF, login limiter, `make_need()` dependency factory, `RoleRequired` (the old `require_login` / `check_password` go) |
| `jobrunner/hardening.py` (new) | `child_env()` without the login secrets; `make_non_dumpable()` |
| `jobrunner/db.py` | migration 2; `UserRecord` + user methods; `RunRow.started_by`; `QueryRow.username` |
| `jobrunner/config.py` | `Settings.username`, `normalize_username()` |
| `jobrunner/main.py` | login / logout / whoami, 403 handling, render context, role per route |
| `jobrunner/pages/users.py` (new) | `/users*` (admin) and `/account*` (everyone) |
| `jobrunner/pages/*.py` | role per route |
| `jobrunner/sql_engine.py` | guard additions, query owner, scrubbed kernel env |
| `workspace/sql_kernel.py` | `harden_session()`, `check_plan()` |
| `workspace/jupyter_auth.py` (new) | JupyterLab `IdentityProvider` trusting the app's login |
| `docker/entrypoint.sh`, `docker/Dockerfile`, `docker/spark-defaults.conf` (new) | root → `app` drop; Spark kill links off |
| `deploy/casaos/*` | secrets only on finaimine-jobs; `user: "0:0"`; `JOBRUNNER_USERNAME` |

---

## Design

### Why

The owner wants other people in the app. They are **not fully trusted**, so the roles must hold when someone tries to get around them, not only stop mistakes.

### Roles (decided with the owner)

| Role | Can do (each includes the roles above) |
|---|---|
| **Reader** | See every page (jobs, runs + logs, tables, schedules, pipelines, notebook outputs, settings); run read-only SQL; download CSV |
| **Writer** | Run existing jobs, pipelines and notebooks (with parameters); **Run now** on a schedule; stop runs |
| **Contributor** | Create, edit and delete pipelines; create and edit schedules (there is no schedule delete route yet); create notebooks and write code in JupyterLab (notebooks are deleted in JupyterLab) |
| **Admin** (one, from `.env`) | Everything, plus the **Users** page |

Extras the owner approved: every user can change their own password, and runs and SQL queries record who started them.

### Approaches

- **A (chosen): readers and writers are locked down; contributors are trusted with code.** A contributor's code runs as the app's user, so they could get around the roles. The Users page says so next to the role.
- **B (rejected): also isolate contributor code** as a second Linux user, with the user list in its own volume. It's large and risky, and it still can't stop a contributor from damaging the warehouse, because their code has to write to it.
- **JupyterLab cut-off (chosen):** a removed contributor loses JupyterLab from their next connection. Restarting JupyterLab cuts them off at once. There is no automatic kernel kill, which would stop everyone's kernels.

### What exists today (found while designing)

- **Login:** one password and no username (`session["user"] = "admin"`).
- **JupyterLab:** has its own copy of that password.
- **Secrets reach the code the app runs:**
  - Child processes inherit the full environment (`runner.py:308`, `sql_engine.py:172`).
  - `/proc/1/environ` (tini) is owned by `app` and readable. Checked live: it holds the `JOBRUNNER_*` values.
  - Compose's `env_file: .env` gives the secrets to **every** container.
- **SQL guard:** checks only the first keyword and the write words. `TRANSFORM … USING 'sh'`, `java_method` and ``text.`path` `` very likely pass.
- **`.dockerignore`:** had no `**/.env.*`, so a `.env` backup reached the local image. Fixed on this branch before the plan was written.

### Decisions

1. **Admin from `.env`:**
   - `JOBRUNNER_USERNAME` (default `admin`) and `JOBRUNNER_PASSWORD`.
   - The admin is never stored, and can't be edited, disabled or deleted in the UI.
   - A DB user can't take the admin's name. If `.env` later renames the admin to a DB user's name, the `.env` admin wins and that DB user can't log in (warning in the log).
2. **Sessions:**
   - On login, `session.clear()`, then `{"user", "epoch", "iat"}`.
   - **Admin's epoch:** HMAC-SHA256 of the secret key over `username\npassword`, so changing either in `.env` logs the admin out.
   - **DB user's epoch:** a random 63-bit number, replaced on password change or reset and on disable. Deleting the row makes the session fail, and a re-created name gets a new random epoch.
   - Every request resolves the user afresh. A session that doesn't resolve is cleared.
3. **Roles per route:** listed in Task 4's `EXPECTED_ROLES`.
   - `GET /pipelines/{id}` is readable by everyone; below contributor its form is disabled and has no Save.
   - SQL cancel works on your own query only; the admin can cancel any.
4. **Readers' only code path is the SQL editor:**
   - Its own Spark session sets `spark.sql.runSQLOnFiles=false` and drops `reflect`, `java_method`, `try_reflect` and `xpath*` from its function registry. That covers every spelling, `IDENTIFIER('java_'||'method')(…)` included.
   - It refuses an analyzed plan that contains a script transformation.
   - The text guard gives an early, clear message for the same things.
5. **Secrets out of reach:**
   - Compose blanks `JOBRUNNER_*` for every service, and finaimine-jobs sets them back from `.env`. CasaOS lists them only on finaimine-jobs.
   - finaimine-jobs runs as `user: "0:0"`. `entrypoint.sh` re-runs itself at once with `HOME=/home/app USER=app setpriv --reuid=app --regid=app --init-groups`. HOME matters because IPython's startup file that creates `spark` lives in `/home/app/.ipython`.
   - The app calls `prctl(PR_SET_DUMPABLE, 0)` at start.
   - Children get `child_env()`.
   - `spark.ui.killEnabled=false` in the image's `spark-defaults.conf`.
6. **JupyterLab:**
   - An `IdentityProvider` reads the `finaimine_session` cookie, which browsers also send to :8888 because it's the same host.
   - It asks `GET {JOBRUNNER_INTERNAL_URL:-http://finaimine-jobs:8090}/api/whoami` and caches the answer for 30 s per cookie hash.
   - It lets in contributors and the admin. Logged out → the app's login page. Reader or writer → the app's Notebooks page with a notice.
   - Jupyter's own password and token go away.

### Known limits (go in the README)

- A contributor can run any code as the app user, so they could get around the roles. Give that role only to people you'd trust as admin.
- JupyterLab checks the user when a tab connects. A contributor you disable, delete or demote keeps a tab they already have open, and any code it's running, until it reconnects. Restart JupyterLab to cut them off at once.
- The Spark pages (:9080, :9081, :9180, :9040) can be viewed by anyone on your network, read-only from now on.
- The SQL editor blocks every known way to run commands or read files. An unknown Spark trick that runs a command would still run as the app user. A file read alone no longer reveals the admin password or the signing key.
- There's no email reset, no forced password change at first login, and no audit log beyond "started by".

### Follow-ups

- No schedule delete route yet: a schedule can be created and edited, but not deleted in the UI.

### Left to the builder

The exact HTML and CSS of the new pages (match `theme.css`), how the Jupyter redirect is wired (`login_handler_class` or similar), and the regexes.

---

### Task 1: The admin's username setting

**Files:**
- Modify: `jobrunner/config.py`
- Modify: `tests/jobrunner/conftest.py` (`settings` fixture gets `username="admin"`)
- Test: `tests/jobrunner/test_config_db.py`

**Interfaces:**
- Produces: `Settings.username: str = "admin"` (a defaulted field). `normalize_username(name: str) -> str` in `jobrunner/config.py`, raising `ValueError("Usernames are 3–32 characters: a–z, 0–9, dot, underscore, hyphen.")`.

- [ ] **Step 1: Write the failing tests**

```python
BASE = {"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 32}

def test_username_defaults_to_admin():
    assert load_settings(BASE).username == "admin"

def test_username_is_trimmed_and_lowercased():
    assert load_settings({**BASE, "JOBRUNNER_USERNAME": "  Admin.LX "}).username == "admin.lx"

@pytest.mark.parametrize("bad", ["ab", "a" * 33, "has space", "émile", "x/y"])
def test_bad_username_is_refused(bad):
    with pytest.raises(ValueError, match="JOBRUNNER_USERNAME") as err:
        load_settings({**BASE, "JOBRUNNER_USERNAME": bad})
    assert bad not in str(err.value)  # the message names the variable, never the value

def test_password_with_hash_sign_is_kept_whole():
    assert load_settings({**BASE, "JOBRUNNER_PASSWORD": "<the admin password you chose>"}).password == "<the admin password you chose>"
```

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_config_db.py -q`. Expected: the new tests FAIL (`AttributeError: username`).
- [ ] **Step 3: Implement.** Add `normalize_username` and `Settings.username`. In `load_settings`, read `JOBRUNNER_USERNAME` (empty means `admin`). On a bad value, raise `ValueError("JOBRUNNER_USERNAME must be 3–32 characters: a–z, 0–9, dot, underscore, hyphen")`.
- [ ] **Step 4: Run the tests and check they pass.** Run `python -m pytest tests/jobrunner -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(auth): the admin's username comes from JOBRUNNER_USERNAME"`

### Task 2: Users table, password hashing and sessions

**Files:**
- Modify: `jobrunner/db.py` (migration 2, `UserRecord`, user methods)
- Create: `jobrunner/users.py`
- Test: `tests/jobrunner/test_users.py` (new), `tests/jobrunner/test_config_db.py` (migration)

**Interfaces:**
- Consumes: `normalize_username` (Task 1).
- Produces, in `db.py`:
  - `MIGRATIONS[2]`, which creates:
    `users(username TEXT PRIMARY KEY, role TEXT NOT NULL CHECK (role IN ('reader','writer','contributor')), password_hash TEXT NOT NULL, disabled INTEGER NOT NULL DEFAULT 0, session_epoch INTEGER NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, last_login_at TEXT)`.
    It also runs `ALTER TABLE runs ADD COLUMN started_by TEXT` and `ALTER TABLE query_history ADD COLUMN username TEXT`.
  - `@dataclass UserRecord(username, role, password_hash, disabled: bool, session_epoch: int, created_at, updated_at, last_login_at: Optional[str] = None)`.
  - `Db` methods:
    - `insert_user(rec) -> None`: `sqlite3.IntegrityError` on a duplicate.
    - `get_user(username) -> Optional[UserRecord]`
    - `list_users() -> List[UserRecord]`: ordered by username.
    - `update_user(username, **fields) -> None`: only these fields: role, password_hash, disabled, session_epoch, updated_at, last_login_at.
    - `delete_user(username) -> None`
- Produces, in `users.py`:
  - `ROLES = ("reader","writer","contributor","admin")`, `DB_ROLES = ROLES[:3]`, `ROLE_LABELS`, `SESSION_MAX_AGE_S = 7*24*3600`.
  - `@dataclass(frozen=True) CurrentUser(name: str, role: str, from_env: bool)` with `.can(role) -> bool`.
  - `hash_password(pw) -> str`, `verify_password(pw, stored) -> bool`, `check_password_rules(pw) -> None`.
  - `class Users(db: Db, settings: Settings, now: Callable[[], float] = time.time)` with these methods:
    - `authenticate(username, password) -> Optional[CurrentUser]`: sets `last_login_at`.
    - `session_for(user) -> Dict[str, Any]`: `{"user", "epoch", "iat"}`.
    - `resolve(session: MutableMapping) -> Optional[CurrentUser]`: clears the session on failure.
    - `list() -> List[UserRecord]`
    - `create(username, role, password) -> UserRecord`
    - `set_role(username, role) -> None`
    - `set_password(username, password) -> None`: new epoch.
    - `change_own_password(user, current, new) -> None`
    - `set_disabled(username, disabled: bool) -> None`: new epoch when disabling.
    - `delete(username) -> None`

- [ ] **Step 1: Write the failing tests** (`users` fixture: `Users(db, settings)`; `TEST_PASSWORD` from conftest):

```python
def test_hash_round_trip_and_format():
    h = hash_password("correct horse battery")
    assert h.startswith("scrypt$16384$8$1$")
    assert verify_password("correct horse battery", h) and not verify_password("correct horse batterz", h)
    assert hash_password("correct horse battery") != h  # salted

def test_env_admin_logs_in_whatever_the_case(users):
    assert users.authenticate(" Admin ", TEST_PASSWORD) == CurrentUser("admin", "admin", True)

def test_unknown_user_costs_one_hash_check(users, monkeypatch):
    calls = []
    monkeypatch.setattr("jobrunner.users.verify_password", lambda pw, h: calls.append(1) or False)
    assert users.authenticate("nobody", "whatever-password") is None
    assert calls == [1]

def test_db_user_logs_in_and_last_login_is_set(users, db):
    users.create("Alice", "writer", "pw-alice-123456")
    assert users.authenticate("alice", "pw-alice-123456") == CurrentUser("alice", "writer", False)
    assert db.get_user("alice").last_login_at is not None

@pytest.mark.parametrize("name, role, pw, message", [
    ("bob", "admin", "pw-bob-1234567", "Pick reader, writer or contributor."),
    ("admin", "reader", "pw-admin-123456", "That username is taken."),
    ("bo", "reader", "pw-bob-1234567", "Usernames are 3–32 characters"),
    ("bob", "reader", "short", "Passwords are 12 to 256 characters."),
])
def test_create_refuses(users, name, role, pw, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        users.create(name, role, pw)

def test_duplicate_name_is_taken(users):
    users.create("bob", "reader", "pw-bob-1234567")
    with pytest.raises(ValueError, match="That username is taken."):
        users.create("BOB", "writer", "pw-bob-1234567")

def test_disabled_user_cannot_log_in(users): ...        # set_disabled(True) → authenticate is None
def test_password_reset_ends_sessions(users): ...       # s = session_for(u); set_password → resolve(s) is None and s == {}
def test_disable_and_delete_end_sessions(users): ...
def test_recreated_name_does_not_resume_old_session(users):
    users.create("bob", "reader", "pw-bob-1234567")
    s = users.session_for(users.authenticate("bob", "pw-bob-1234567"))
    users.delete("bob"); users.create("bob", "reader", "pw-bob-1234567")
    assert users.resolve(s) is None
def test_role_change_applies_to_live_session(users): ...  # set_role → resolve(s).role == "reader"
def test_admin_session_ends_when_env_password_changes(users, db, settings):
    s = users.session_for(users.authenticate("admin", TEST_PASSWORD))
    assert Users(db, dataclasses.replace(settings, password="another-password-1")).resolve(s) is None
def test_session_expires_after_seven_days(db, settings):
    s = Users(db, settings, now=lambda: 1000.0).session_for(CurrentUser("admin", "admin", True))
    assert Users(db, settings, now=lambda: 1000.0 + SESSION_MAX_AGE_S + 1).resolve(s) is None
def test_db_user_with_the_admins_name_is_shadowed(users, db): ...  # insert UserRecord("admin", …) directly → its password fails
def test_change_own_password(users): ...  # wrong current → "Your current password is wrong."; admin → "Your password is set in deploy/casaos/.env."
```

In `test_config_db.py`:

```python
def test_v1_database_migrates_to_v2_and_keeps_runs(tmp_path):
    # build a v1 file by hand: SCHEMA + MIGRATIONS[1], user_version 1, one run row
    ...
    db = Db(path); db.init()
    assert pragma_user_version(path) == 2
    assert db.get_run("r1").job_id == "qa_checks"
    assert db.list_users() == []
```

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_users.py tests/jobrunner/test_config_db.py -q`. Expected: FAIL (`ModuleNotFoundError: jobrunner.users`).
- [ ] **Step 3: Implement** `db.py` migration 2 and the user methods, then `users.py`. Choices the tests don't fix:
  - New epochs come from `secrets.randbits(63)`.
  - The admin's epoch is `hmac.new(secret_key, f"{username}\n{password}", sha256).hexdigest()`.
  - The session stores epochs as strings.
  - For an unknown user, `authenticate` checks against one fixed dummy hash, made once per process.
  - A DB user whose name equals `settings.username` never authenticates, and a warning is logged once.
- [ ] **Step 4: Run all job-runner tests and check they pass.** Run `python -m pytest tests/jobrunner -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(auth): users table, scrypt passwords and revocable sessions"`

### Task 3: Login with a username; every route through `need()`

This task keeps today's behavior (any logged-in user can do everything). Task 4 assigns the real roles.

**Files:**
- Modify: `jobrunner/auth.py` (add `make_need`, `RoleRequired`; delete `require_login`, `check_password`)
- Modify: `jobrunner/main.py`
- Modify: `jobrunner/pages/__init__.py` (`Web.need`, `Web.users`) and every `jobrunner/pages/*.py` `register()`
- Modify: `jobrunner/templates/login.html`, `base.html`; create `forbidden.html`
- Modify: `tests/jobrunner/conftest.py`
- Test: `tests/jobrunner/test_web.py`

**Interfaces:**
- Consumes: `Users`, `CurrentUser`, `ROLE_LABELS` (Task 2).
- Produces:
  - `make_need(users) -> need`, where `need(role: str, csrf: bool = False) -> List[Depends]`.
    - The dependency resolves the user into `request.state.user`.
    - It raises `LoginRequired` when nobody is logged in, and `RoleRequired(role)` when the role is too low.
    - When `csrf` is set, it runs `require_csrf` after those checks.
    - The dependency function carries `required_role = role`.
  - `app.state.users`.
  - Template context: `user` (`Optional[CurrentUser]`), `logged_in`, `can(role)`, `role_label(role)`.
  - `GET /api/whoami`: public. Returns `200 {"user", "role"}`, or `401 {"detail": "login required"}`.
  - `RoleRequired` handler:
    - `/api/*`: 403 JSON.
    - HTMX: 403 with `HX-Trigger: {"showToast": <message>}`.
    - Anything else: the `forbidden.html` page with the 403 copy.
  - In `conftest.py`:
    - `_login(client, password=TEST_PASSWORD, username="admin")`.
    - An `app` fixture, which `client` uses.
    - A `client_as(role) -> TestClient` fixture. For `admin` it logs in from settings. Otherwise it creates `f"{role}1"` with the password `f"{role}-password-1"` through `app.state.users`, logs in and sets `.csrf`.

- [ ] **Step 1: Write the failing tests** in `test_web.py`:

```python
def test_login_needs_the_username(client):
    page = client.get("/login"); token = _CSRF_RE.search(page.text).group(1)
    r = client.post("/login", data={"password": TEST_PASSWORD, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 401 and "Wrong username or password." in r.text

def test_login_username_ignores_case_and_spaces(client, login):
    assert login(client, username=" Admin ").status_code == 303

def test_wrong_username_gets_the_same_message(client, login):
    assert "Wrong username or password." in login(client, username="nobody").text

def test_login_replaces_the_session(client, login):
    before = _CSRF_RE.search(client.get("/login").text).group(1)
    login(client)
    assert _CSRF_RE.search(client.get("/").text).group(1) != before

def test_old_one_password_cookie_is_logged_out(client, settings):
    data = base64.b64encode(json.dumps({"user": "admin"}).encode())
    client.cookies.set("finaimine_session", TimestampSigner(settings.secret_key).sign(data).decode())
    assert client.get("/", follow_redirects=False).headers["location"] == "/login"

def test_whoami(client, client_as):
    assert client.get("/api/whoami").status_code == 401
    assert client_as("admin").get("/api/whoami").json() == {"user": "admin", "role": "admin"}
    assert client_as("writer").get("/api/whoami").json() == {"user": "writer1", "role": "writer"}

def test_revoked_session_htmx_poll_redirects_to_login(app, client_as):
    c = client_as("writer")
    app.state.users.set_password("writer1", "a-new-password-1")
    r = c.get("/partials/status", headers={"HX-Request": "true"})
    assert (r.status_code, r.headers["HX-Redirect"]) == (204, "/login")

def test_top_bar_shows_user_and_role(logged_in):
    assert "admin · Admin" in logged_in.get("/").text
```

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_web.py -q`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement.**
  - Add the username field to `login.html`.
  - In `login_submit`: run the limiter as today, `users.authenticate`, then `request.session.clear()`, `update(users.session_for(u))`, and redirect to `/`.
  - Replace every `logged_in` / `protected` in `main.py` and the page modules with `need("reader")` / `need("reader", csrf=True)`.
  - `render()` reads `request.state.user`. On `/login`, call `users.resolve(request.session)` so a logged-in user is sent to `/`.
  - Top bar: `{{ user.name }} · {{ role_label(user.role) }}`.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS. Existing tests use `login(client, password=…)`, which keeps working.
- [ ] **Step 5: Commit.** `git commit -m "feat(auth): log in with a username; every route goes through need()"`

### Task 4: Each route's role, and controls hidden by role

**Files:**
- Modify: `jobrunner/main.py`, `jobrunner/pages/{catalog,job_notebooks,notebooks,pipelines,sql}.py` (the `need(...)` role)
- Modify templates: `partials/job_table.html` (Run, ▶, options form, Cancel), `partials/run_header.html` (Cancel), `schedules.html` (create/edit forms → contributor; Run now → writer), `pipelines.html` (New, Edit, Delete → contributor; Run → writer), `pipeline_edit.html` (`<fieldset disabled>`, no Save below contributor), `notebooks.html` (New notebook, New folder → contributor), `partials/notebook_tree.html` (Open, Add to pipeline → contributor; Run → writer), `job_notebook.html` (Copy to workspace → contributor), `notebook_open.html` (Run → writer)
- Test: `tests/jobrunner/test_web_roles.py` (new)

**Interfaces:**
- Consumes: `need`, `required_role` on each route's dependency, and `client_as` (Task 3).
- Produces: `EXPECTED_ROLES` in the test, which is the source of truth for the mapping. Task 5 adds its routes to it.

- [ ] **Step 1: Write the failing tests:**

```python
PUBLIC = {("GET", "/api/health"), ("GET", "/login"), ("POST", "/login"), ("GET", "/api/whoami")}
R, W, C, A = "reader", "writer", "contributor", "admin"
EXPECTED_ROLES = {
    **{("GET", p): R for p in ["/", "/partials/jobs", "/partials/status", "/runs", "/runs/{run_id}",
        "/runs/{run_id}/partials/header", "/runs/{run_id}/stream", "/schedules", "/settings", "/api/status",
        "/tables", "/tables/{name}/preview", "/tables/{name}/schema", "/tables/{name}/history",
        "/tables/{name}/ddl", "/jobs/{job_id}/notebook", "/jobs/{job_id}/notebook.ipynb", "/notebooks",
        "/runs/{run_id}/output", "/pipelines", "/pipelines/{pipeline_id}", "/runs/{run_id}/partials/steps",
        "/sql", "/sql/results/{qid}.csv", "/sql/results/{qid}", "/sql/history", "/partials/sql-status"]},
    **{("POST", p): R for p in ["/logout", "/sql/run", "/sql/cancel/{qid}"]},
    **{("POST", p): W for p in ["/jobs/{job_id}/run", "/runs/{run_id}/cancel", "/notebooks/run",
        "/pipelines/{pipeline_id}/run", "/schedules/{schedule_id}/run-now"]},
    **{("POST", p): C for p in ["/schedules", "/schedules/{schedule_id}", "/pipelines", "/pipelines/{pipeline_id}",
        "/pipelines/{pipeline_id}/delete", "/pipelines/{pipeline_id}/steps", "/notebooks/new",
        "/notebooks/folders", "/jobs/{job_id}/notebook/copy"]},
    ("GET", "/pipelines/new"): C, ("GET", "/notebooks/open"): C,
}

def declared_roles(app):
    out = {}
    for route in app.routes:
        if isinstance(route, APIRoute):
            roles = [getattr(d.dependency, "required_role", None) for d in route.dependencies]
            for method in route.methods:
                out[(method, route.path)] = next((r for r in roles if r), None)
    return out

def test_every_route_declares_the_expected_role(app):
    declared = declared_roles(app)
    assert {k: v for k, v in declared.items() if k not in PUBLIC} == EXPECTED_ROLES
    assert all(declared[k] is None for k in PUBLIC)

def test_reader_cannot_run_a_job(client_as, fake_queue):
    c = client_as("reader")
    r = c.post("/jobs/qa_checks/run", headers={"X-CSRF-Token": c.csrf}, follow_redirects=False)
    assert r.status_code == 403
    assert "Your role (Reader) can't do this. Ask the admin for Writer access." in r.text
    assert fake_queue.enqueued == []

def test_stale_form_post_gets_a_toast(client_as):  # Review Focus 5
    c = client_as("writer")
    r = c.post("/schedules", data={"name": "x"}, headers={"X-CSRF-Token": c.csrf, "HX-Request": "true"})
    assert r.status_code == 403 and "can't do this" in json.loads(r.headers["HX-Trigger"])["showToast"]

def test_writer_runs_and_contributor_edits(client_as, fake_queue, fake_scheduler): ...  # writer run → 303 and enqueued; contributor POST /schedules → upserts
def test_controls_follow_the_role(client_as): ...
    # reader GET / has no 'action="/jobs/qa_checks/run"'; writer's has it.
    # writer GET /pipelines has no "+ New pipeline"; contributor's has it.
    # reader GET /notebooks has no "/notebooks/new" and no "/notebooks/open?path="; contributor's has both.
def test_pipeline_page_is_read_only_below_contributor(client_as, db): ...  # writer GET /pipelines/{id}: "<fieldset disabled" and no ">Save<"
```

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_web_roles.py -q`. Expected: FAIL (every route is still `reader`).
- [ ] **Step 3: Implement:** set each route's role as in `EXPECTED_ROLES`, then wrap each listed control in `{% if can('writer') %}` or `{% if can('contributor') %}`.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS. Earlier web tests that act above reader still pass because `logged_in` is the admin.
- [ ] **Step 5: Commit.** `git commit -m "feat(auth): reader, writer and contributor limits on every route and control"`

### Task 5: Users page and Account page

**Files:**
- Create: `jobrunner/pages/users.py`, `jobrunner/templates/users.html`, `jobrunner/templates/account.html`
- Modify: `jobrunner/main.py` (register; nav entries get a minimum role so **Users** shows only for the admin), `base.html` (Account link, nav filter)
- Modify: `tests/jobrunner/test_web_roles.py` (add to `EXPECTED_ROLES`)
- Test: `tests/jobrunner/test_web_users.py` (new)

**Interfaces:**
- Consumes: `Users` (Task 2), `need` (Task 3).
- Produces these routes. Each POST answers with a 303 to its page, or re-renders the page with a 400 and the error.
  - Admin: `GET /users` · `POST /users` (username, role, password, confirm) · `POST /users/{username}/role` (role) · `POST /users/{username}/password` (password, confirm) · `POST /users/{username}/disable` (`disabled` = `1`/`0`) · `POST /users/{username}/delete`.
  - Reader: `GET /account` · `POST /account/password` (current, new, confirm).
  - When a contributor is demoted, disabled or deleted, the redirect goes to `/users?jupyter=<name>` and the page shows the JupyterLab notice.
  - On `/users/{admin's name}/*`: 400 "The admin is set in deploy/casaos/.env."
  - After a successful own-password change, the session is refreshed with `users.session_for(user)`.

- [ ] **Step 1: Write the failing tests:**

```python
def test_admin_adds_a_user_who_can_log_in(client_as, client, login): ...
def test_add_user_errors(client_as): ...            # mismatch → 400 "The passwords don't match."; "admin" → "That username is taken."
def test_role_change_applies_on_next_click(client_as): ...  # writer can run; admin sets reader; writer's next run → 403
def test_reset_disable_delete_log_the_user_out(client_as): ...
def test_demoting_a_contributor_shows_the_jupyter_notice(client_as):
    admin, _ = client_as("admin"), client_as("contributor")
    r = admin.post("/users/contributor1/role", data={"role": "writer"}, headers={"X-CSRF-Token": admin.csrf})
    assert r.headers["location"] == "/users?jupyter=contributor1"
    assert "contributor1 may still have JupyterLab open." in admin.get(r.headers["location"]).text
def test_reader_to_writer_shows_no_notice(client_as): ...
def test_env_admin_row_is_read_only(client_as): ...  # "from .env" shown; POST /users/admin/delete → 400 "The admin is set in deploy/casaos/.env."
def test_change_own_password_keeps_you_logged_in(client_as, client, login): ...
def test_admin_account_page_points_to_env(client_as): ...  # "Your password is set in deploy/casaos/.env." and no form
def test_users_link_only_for_admin(client_as): ...
```

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_web_users.py tests/jobrunner/test_web_roles.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement** the routes, both pages and the nav filter. The role picker offers reader, writer and contributor, with the contributor option text from Global Constraints.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(auth): Users page for the admin and Account page for everyone"`

### Task 6: Who started each run and query

**Files:**
- Modify: `jobrunner/db.py` (`RunRow.started_by`, `_RUN_FIELDS`, `_run_from`; `QueryRow.username`; `add_query(..., username=None)`)
- Modify: `jobrunner/runner.py` (`enqueue`, `_insert_step`), `jobrunner/scheduler.py` (`run_now`)
- Modify: `jobrunner/sql_engine.py` (`QueryResult.username`, `submit`, `_record`)
- Modify: `jobrunner/main.py`, `jobrunner/pages/{notebooks,pipelines,sql}.py` (pass `request.state.user.name`; SQL cancel own-only)
- Modify: `runs.html`, `partials/run_header.html` ("by {name}"), `partials/sql_history.html` (user)
- Modify: `tests/jobrunner/conftest.py`:
  - `FakeQueue.enqueue(job_id, params, trigger, started_by=None)` still appends the 3-tuple to `enqueued`, and appends `started_by` to a new `self.started_by` list.
  - `FakeScheduler.run_now(schedule_id, started_by=None)`.
  - `FakeSqlEngine.submit(sql, limit, username=None)`.
- Test: `test_runner.py`, `test_pipeline_runner.py`, `test_scheduler.py`, `test_sql_engine.py`, `test_web_roles.py`

**Interfaces:**
- Produces:
  - `RunQueue.enqueue(target, params, trigger, started_by: Optional[str] = None) -> str`. Pipeline step runs copy the parent's `started_by`.
  - `JobScheduler.run_now(schedule_id, started_by: Optional[str] = None) -> str`. Cron runs keep `None`.
  - `SqlEngine.submit(sql, limit, username: Optional[str] = None) -> str`.
  - SQL cancel: a reader may cancel only their own query (`result.username == user.name`); the admin may cancel any. Anyone else gets 403.

- [ ] **Step 1: Write the failing tests:**
  - `test_enqueue_records_who_started_it`: `get_run(id).started_by == "alice"`; it is `None` when not given.
  - `test_pipeline_steps_inherit_started_by`.
  - `test_run_now_passes_the_user`: `fake_queue.enqueued[-1]` and `started_by == ["bob"]`.
  - `test_query_history_records_the_user`: `db.list_queries()[0].username == "alice"`.
  - Web: a writer's run gives `fake_queue.started_by == ["writer1"]`, and `/runs` shows "by writer1".
  - Web: `reader1` submits. A second reader, `reader2`, created through `app.state.users` and logged in with a fresh `TestClient(app)`, gets 403 on `POST /sql/cancel/q1`. `reader1` and the admin get 200.
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner -q`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement** the changes listed under Files.
- [ ] **Step 4: Run the tests and check they pass.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(runs): record who started each run and SQL query"`

### Task 7: The SQL guard refuses commands, Java calls and IDENTIFIER

**Files:**
- Modify: `jobrunner/sql_engine.py`. `_scan` also returns a third form of each statement: string literals blanked, backtick characters removed, names kept. Add `BLOCKED_MESSAGE` and `class BlockedFeatureError(ReadOnlyError)`.
- Test: `tests/jobrunner/test_sql_guard.py`

**Interfaces:**
- Produces: `check_read_only` raises `BlockedFeatureError(BLOCKED_MESSAGE)`. The web route already turns `ValueError` into a 400.

- [ ] **Step 1: Write the failing tests:**

```python
@pytest.mark.parametrize("sql", [
    "SELECT TRANSFORM(a) USING 'cat' FROM t",
    'select transform(a) using "sh -c env" from t',
    "FROM t SELECT TRANSFORM(a) ROW FORMAT DELIMITED USING 'cat'",
    "SELECT java_method('java.lang.System', 'getenv')",
    "SELECT REFLECT ('a', 'b')",
    "SELECT `reflect`('a', 'b')",
    "SELECT try_reflect('a', 'b')",
    "SELECT xpath('<a/>', 'a')",
    "SELECT xpath_string('<a/>', 'a')",
    "SELECT IDENTIFIER('java_' || 'method')('a', 'b')",
    "SELECT 1; SELECT java_method('a', 'b')",
    "SELECT /* hi */ java_method('a', 'b')",
])
def test_blocked_features_are_refused(sql):
    with pytest.raises(BlockedFeatureError, match=re.escape(BLOCKED_MESSAGE)):
        check_read_only(sql)

@pytest.mark.parametrize("sql", [
    "SELECT * FROM a JOIN b USING (id)",
    "SELECT transform(array(1, 2), x -> x + 1)",
    "SELECT 'java_method(' AS s",
    "SELECT 'USING ''x''' AS s",
    "SELECT reflected, row_format FROM t",
    "SELECT `my reflect col` FROM t",
])
def test_ordinary_queries_still_pass(sql):
    assert check_read_only(sql)
```

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_sql_guard.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement.** On the masked form, refuse `\bUSING\s*(''|"")` and `\bROW\s+FORMAT\b`. On the names form, refuse `\bIDENTIFIER\s*\(` and `\b(reflect|java_method|try_reflect|xpath\w*)\s*\(`. Both are case-insensitive.
- [ ] **Step 4: Run the tests and check they pass.** Run `python -m pytest tests/jobrunner -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "fix(sql): refuse script transforms, reflection, xpath and IDENTIFIER in the SQL editor"`

### Task 8: SQL engine session hardening; children never see the secrets

**Files:**
- Create: `jobrunner/hardening.py`
- Modify: `jobrunner/runner.py:308` (`env = {**child_env(), "PYTHONUNBUFFERED": "1", **self.env}`), `jobrunner/sql_engine.py:172` (`env = child_env()`), `jobrunner/main.py` (call `make_non_dumpable()` in the lifespan when `start_background`)
- Modify: `workspace/sql_kernel.py`
- Test: `tests/jobrunner/test_hardening.py` (new), `tests/workspace/test_sql_kernel_hardening.py` (new, `@pytest.mark.spark`)

**Interfaces:**
- Produces:
  - `SECRET_ENV = ("JOBRUNNER_PASSWORD", "JOBRUNNER_SECRET_KEY", "JOBRUNNER_USERNAME")`.
  - `child_env(base: Mapping[str, str] = os.environ) -> Dict[str, str]`.
  - `make_non_dumpable() -> bool`: True if applied (Linux, `prctl(4, 0)` through `ctypes.CDLL(None)`); no-op elsewhere.
- Produces, in `sql_kernel.py`:
  - `BLOCKED_FUNCTIONS = ("reflect", "java_method", "try_reflect", "xpath", "xpath_boolean", "xpath_double", "xpath_float", "xpath_int", "xpath_long", "xpath_number", "xpath_short", "xpath_string")`.
  - `harden_session(spark) -> None`: idempotent. Sets `spark.sql.runSQLOnFiles` to `false` and drops each function from `spark._jsparkSession.sessionState().functionRegistry()`.
  - `check_plan(frame) -> None`: raises `PermissionError(BLOCKED_MESSAGE)` when `"ScriptTransformation"` is in `frame._jdf.queryExecution().analyzed().treeString()`.
  - `run_payload` calls `harden_session` after `session()`, and `check_plan` after each `spark.sql(statement)`.

- [ ] **Step 1: Write the failing tests:**

```python
def test_child_env_drops_the_login_secrets():
    env = {"JOBRUNNER_PASSWORD": "x", "JOBRUNNER_SECRET_KEY": "y", "JOBRUNNER_USERNAME": "z", "PATH": "/bin"}
    assert child_env(env) == {"PATH": "/bin"}

async def test_job_child_cannot_see_the_secret(queue, db, monkeypatch): ...
    # JOBRUNNER_SECRET_KEY set in os.environ; a child printing os.environ.get('JOBRUNNER_SECRET_KEY', 'absent') logs "absent"

async def test_sql_kernel_starts_without_secrets(monkeypatch, settings): ...
    # a fake AsyncKernelManager records start_kernel(env=…); no SECRET_ENV key in it

@pytest.mark.skipif(sys.platform != "linux", reason="needs /proc")
def test_non_dumpable_hides_the_process_environment():
    code = ("from jobrunner.hardening import make_non_dumpable; import os; "
            "make_non_dumpable(); print(os.stat('/proc/self/environ').st_uid)")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
    assert out.strip() == "0"
```

`tests/workspace/test_sql_kernel_hardening.py` (spark-marked, local session):
- After `harden_session(spark)`, `spark.sql("SELECT java_method('java.lang.System','getProperty','user.name')")` raises `AnalysisException`.
- The same for `IDENTIFIER('java_' || 'method')(…)`, for `` text.`README.md` ``, and for `` json.`/etc/passwd` ``.
- `check_plan(spark.sql("SELECT TRANSFORM(1) USING 'cat'"))` raises `PermissionError`.
- `spark.sql("SELECT 1 AS x").collect()[0].x == 1`.
- Calling `harden_session` twice is fine.

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_hardening.py -q`. Expected: FAIL (`ModuleNotFoundError`).
- [ ] **Step 3: Implement** the interfaces above.
- [ ] **Step 4: Run the tests and check they pass.** Run `python -m pytest -q`. Expected: all PASS; the Linux-only test is skipped on Windows. The spark-marked file runs in Task 11.
- [ ] **Step 5: Commit.** `git commit -m "fix(security): the SQL engine session drops reflection and file reads; children get no login secrets"`

### Task 9: Containers: root drop, secrets only for finaimine-jobs, no kill links

**Files:**
- Modify: `docker/entrypoint.sh`. As its first statement: `if [ "$(id -u)" = 0 ]; then exec env HOME=/home/app USER=app setpriv --reuid=app --regid=app --init-groups sh "$0" "$@"; fi`
- Create: `docker/spark-defaults.conf` (`spark.ui.killEnabled false`)
- Modify: `docker/Dockerfile`. Before `USER app`: `install -d "$SPARK_HOME/conf"` and `install -m 644 /app/docker/spark-defaults.conf "$SPARK_HOME/conf/spark-defaults.conf"`.
- Modify: `deploy/casaos/docker-compose.yml`:
  - `base-env`: `JOBRUNNER_USERNAME: ""`, `JOBRUNNER_PASSWORD: ""`, `JOBRUNNER_SECRET_KEY: ""`.
  - finaimine-jobs: `user: "0:0"`, `JOBRUNNER_USERNAME: ${JOBRUNNER_USERNAME:-admin}`, `JOBRUNNER_PASSWORD: ${JOBRUNNER_PASSWORD:-}`, `JOBRUNNER_SECRET_KEY: ${JOBRUNNER_SECRET_KEY:-}`.
- Modify: `deploy/casaos/casaos-app.yml`:
  - finaimine-jobs: `user: "0:0"` and `JOBRUNNER_USERNAME: "admin"`.
  - finaimine-workspace: drop `JOBRUNNER_PASSWORD`.
  - Header comment updated.
- Modify: `deploy/casaos/.env.example`, `.env.windows.example`. Add `JOBRUNNER_USERNAME=admin` above the password, with a comment: "Wrap a password that has # $ or quotes in single quotes."
- Test: `tests/test_deploy_files.py` (lines 57–60 and 184 change: the workspace no longer has `JOBRUNNER_PASSWORD`)

- [ ] **Step 1: Write the failing tests:**

```python
SECRETS = ("JOBRUNNER_USERNAME", "JOBRUNNER_PASSWORD", "JOBRUNNER_SECRET_KEY")

def test_compose_gives_the_login_secrets_to_finaimine_jobs_only():
    for name, svc in MAIN["services"].items():
        env = svc.get("environment", {})
        if name == "finaimine-jobs":
            assert env["JOBRUNNER_PASSWORD"] == "${JOBRUNNER_PASSWORD:-}"
        else:
            assert all(env.get(k) == "" for k in SECRETS), name

def test_casaos_lists_login_settings_on_finaimine_jobs_only(): ...
def test_jobs_container_starts_as_root_in_both_files(): ...      # user == "0:0" on finaimine-jobs, absent elsewhere
def test_env_templates_have_the_admin_username(): ...           # both templates: JOBRUNNER_USERNAME == "admin", JOBRUNNER_PASSWORD == ""
def test_entrypoint_drops_root_with_app_home():
    text = (ROOT / "docker/entrypoint.sh").read_text()
    assert "setpriv --reuid=app --regid=app --init-groups" in text and "HOME=/home/app" in text
def test_spark_kill_links_are_off():
    assert "spark.ui.killEnabled false" in (ROOT / "docker/spark-defaults.conf").read_text()
    assert '$SPARK_HOME/conf/spark-defaults.conf' in (ROOT / "docker/Dockerfile").read_text()
```

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/test_deploy_files.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement** the file changes above.
- [ ] **Step 4: Run the tests and check they pass.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "fix(deploy): login secrets only in finaimine-jobs, root-owned PID 1, Spark kill links off"`

### Task 10: JupyterLab uses the app's login

**Files:**
- Create: `workspace/jupyter_auth.py`
- Modify: `workspace/jupyter_config.py`. `server_settings(env)` no longer needs or hashes a password. It adds:
  - `app_url`: `JOBRUNNER_INTERNAL_URL`, or `http://finaimine-jobs:8090`.
  - `login_url`: `http://{host}:8090/login`.
  - `forbidden_url`: `http://{host}:8090/notebooks?jupyter=forbidden`.
- Modify: `docker/jupyter_server_config.py`. Use `c.ServerApp.identity_provider_class = AppLoginIdentityProvider` and set its three URLs. Keep `IdentityProvider.token = ""`. Remove the `PasswordIdentityProvider` lines.
- Modify: `jobrunner/pages/notebooks.py` and `notebooks.html`. With `?jupyter=forbidden`, the page shows: "JupyterLab is for contributors. Ask the admin for Contributor access."
- Test: `tests/workspace/test_jupyter_auth.py` (new), `tests/workspace/test_jupyter_config.py`

**Interfaces:**
- Consumes: `GET /api/whoami` (Task 3).
- Produces:
  - `ALLOWED_ROLES = ("contributor", "admin")`, `CACHE_S = 30`.
  - `verdict(status: int, payload: Mapping) -> Tuple[str, Optional[str]]`, which returns `("allow", user)`, `("login", None)` or `("forbid", None)`.
  - `WhoamiCache` with `get(cookie, now)` and `put(cookie, verdict, now)`. Its keys are SHA-256 of the cookie.
  - `AppLoginIdentityProvider(IdentityProvider)`:
    - Traits `app_url`, `login_url`, `forbidden_url`.
    - `async get_user(handler)` returns `User(username=…)` on allow and `None` otherwise.
    - An unauthenticated browser request is redirected to `login_url`, or to `forbidden_url` when the last verdict for that cookie was forbid.

- [ ] **Step 1: Write the failing tests:**

```python
def test_verdicts():
    assert verdict(200, {"user": "bob", "role": "contributor"}) == ("allow", "bob")
    assert verdict(200, {"user": "admin", "role": "admin"}) == ("allow", "admin")
    assert verdict(200, {"user": "w", "role": "writer"}) == ("forbid", None)
    assert verdict(401, {}) == ("login", None)
    assert verdict(500, {}) == ("login", None)

def test_cache_expires_and_never_keeps_the_raw_cookie():
    cache = WhoamiCache(); cache.put("raw-cookie", ("allow", "bob"), now=0.0)
    assert cache.get("raw-cookie", now=29.0) == ("allow", "bob")
    assert cache.get("raw-cookie", now=31.0) is None
    assert "raw-cookie" not in repr(cache.__dict__)

def test_server_settings_need_no_password():
    s = server_settings({"SERVER_HOST": "192.168.1.50"})
    assert "hashed_password" not in s
    assert s["login_url"] == "http://192.168.1.50:8090/login"
    assert s["app_url"] == "http://finaimine-jobs:8090"
```

Delete `test_short_password_is_refused` from `test_jupyter_config.py`.

- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/workspace -q`. Expected: FAIL.
- [ ] **Step 3: Implement** with `tornado.httpclient.AsyncHTTPClient`. Send `Cookie: finaimine_session=<value>` and use a 3 s timeout; any error means `login`.
- [ ] **Step 4: Run the tests and check they pass.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(workspace): JupyterLab trusts the app's login; contributors and admin only"`

### Task 11: Docs, your `.env`, rebuild and live check

**Files:**
- Modify: `README.md`:
  - Login with a username: Route A table, Route B, the Windows steps, First run.
  - A new section, **Users and roles**: roles table, adding users, the contributor warning, Known limits.
  - The Workspace section: JupyterLab uses the app login, with no separate password.
  - The Settings table: `JOBRUNNER_USERNAME`.
  - Troubleshooting: "Locked out: check `JOBRUNNER_USERNAME`/`JOBRUNNER_PASSWORD` in `.env`, then `docker compose up -d`".
  - The Docs table: NEW_PLAN_05.
- Modify: this file's status line.
- Local only, never committed: `deploy/casaos/.env` gets `JOBRUNNER_USERNAME=admin` and `JOBRUNNER_PASSWORD='<the admin password you chose>'`.

- [ ] **Step 1: Unit tests on Windows.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 2: Set your `.env`** to the two values above. Run `git status --short`; expected: `.env` not listed.
- [ ] **Step 3: Rebuild and start.** Run `cd deploy/casaos && docker compose build && docker compose up -d`. Expected: after about a minute, `docker compose ps` shows all five `healthy`.
- [ ] **Step 4: Tests in the image.** Run `docker compose run --rm pipeline python -m pytest -q -m "spark or not spark"`. Expected: all PASS, including `tests/workspace/test_sql_kernel_hardening.py`.
- [ ] **Step 5: Live checks** (curl with a cookie jar, plus a look in the browser). Expected results:
  - `docker run --rm finaimine-data ls -a /app/deploy/casaos` lists no `.env*` except the two examples.
  - `docker compose exec finaimine-jobs python -c "import os;print(len(os.environ['JOBRUNNER_PASSWORD']))"` → the password's length. Logging in as `admin` / `<the admin password you chose>` → 303 to `/`.
  - Create `reader1`, `writer1` and `contributor1` on `/users`. The reader gets 403 on `POST /jobs/spark_smoke_test/run`. The writer runs it, and the run shows "by writer1" and Succeeded. The contributor creates a schedule.
  - In the SQL editor, the reader gets the block message for `SELECT TRANSFORM(1) USING 'cat'`, `SELECT java_method('java.lang.System','getProperty','user.name')`, `SELECT IDENTIFIER('java_'||'method')('a','b')`, ``SELECT * FROM text.`/proc/1/environ` `` and ``SELECT * FROM text.`README.md` ``; for the last two the message comes from Spark. `SELECT 1` works.
  - A notebook run (contributor) of a notebook that prints `os.environ.get('JOBRUNNER_SECRET_KEY','absent')`, tries `open('/proc/1/environ').read()`, and uses `spark.range(1).count()`: prints `absent`, gets PermissionError, and the count is `1`.
  - `docker compose exec finaimine-workspace env | grep -c JOBRUNNER_PASSWORD=.` and the same in `spark-worker` → `0`.
  - JupyterLab :8888: logged out → the app login; as `writer1` → the Notebooks page notice; as `contributor1` → JupyterLab opens with no password prompt.
  - The Spark master page :9080 has no "(kill)" links.
- [ ] **Step 6: Commit.** `git commit -m "docs: users and roles; NEW_PLAN_05 implemented"`
