# Return to the Platform UI After Login — Implementation Plan

> 🆕 **NEW PLAN** · Status: **implemented** (2026-12-10) on `feat/platform-login-return` · Order: 01 → 03 → 04 → 05 → 06 → 07 → **08** (independent of 07: it touches only the login page)
>
> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking. Every task ends with a test run and a commit.

**Goal:** The FinAiMine platform UI sends signed-out users to this app's login page with `?next=<UI address>`. After logging in, they land back on the UI. The return is allowed only to addresses the admin listed.

**Architecture:**
- **Setting:** `JOBRUNNER_RETURN_ORIGINS` (comma-separated origins) becomes `Settings.return_origins`.
- **Check:** a pure function `safe_return_url(raw, origins)` decides whether a `next` value may be followed.
- **Login:** `GET /login` carries a valid `next` into the form as a hidden field. `POST /login` redirects there on success.
- **CSP:** the policy's `form-action` lists the same origins, because Chrome applies `form-action` to the redirect that follows a form post. The current `form-action 'self'` would block the return.

**Tech Stack:** FastAPI · Starlette sessions · Jinja2 · pytest (the existing `tests/jobrunner` fixtures)

**Spec:** [`FinAiMine-UI/docs/superpowers/specs/2026-12-10-platform-ui-design.md`](../../FinAiMine-UI/docs/superpowers/specs/2026-12-10-platform-ui-design.md) §11.1. **Sign-out stays as it is:** the UI links to `/account`.

## Global Constraints

- **Origin format:** `scheme://host[:port]`, scheme `http` or `https`, no path, query, fragment or user info. A trailing `/` is dropped. Hosts and schemes are compared lowercase. A default port (`:80` for http, `:443` for https) is ignored when comparing.
- **Bad setting:** a malformed entry stops the app at start-up with `ValueError("JOBRUNNER_RETURN_ORIGINS: '<entry>' isn't an origin like http://casaos.local:5173")`.
- **Empty setting:** no return is ever allowed, and `next` is ignored. That is today's behaviour.
- **What `next` may be:** an absolute URL whose origin exactly equals a listed origin. Anything else is ignored silently, and the user lands on `/` as today.
- **What `next` is rejected for:** relative paths, `//host`, other schemes, user info, backslashes, control characters, or more than 2048 characters.
- **Secrets:** the setting is not a secret. It still goes only on `finaimine-jobs` in both compose files (`tests/test_deploy_files.py` keeps the two files in step).
- No new dependencies. Commit messages are `type(scope): summary`.

## Review Focus

1. **A look-alike host** (`http://casaos.local:5173.evil.example/`, `http://casaos.local:5173@evil.example/`). Expect it rejected. Pinned in Task 1's `test_rejects_lookalikes`.
2. **A user who is already logged in opens `/login?next=<allowed>`** (the UI's sign-in button while a session exists). Expect to go straight to `next`. Task 1 (`test_logged_in_get_login_follows_next`).
3. **A wrong password with `next` present.** Expect the form re-rendered with `next` still in the hidden field, so the second try still returns. Task 1 (`test_failed_login_keeps_next`).
4. **The CSP on every page** includes the origins in `form-action` and nowhere else (no widening of `connect-src` or `frame-src`). Task 1 (`test_csp_form_action_lists_return_origins_only`).
5. **Deploy files drift.** Expect both compose files to carry the variable on `finaimine-jobs` only. Task 2.

---

### Task 1: `next` on login, checked against an allowlist

**Files:**
- Create: `jobrunner/returnto.py`, `tests/jobrunner/test_login_return.py`
- Modify:
  - `jobrunner/config.py`: the `Settings.return_origins: tuple[str, ...] = ()` field, parsed in `load_settings` from `JOBRUNNER_RETURN_ORIGINS`.
  - `jobrunner/main.py`: `csp_header` and the `GET`/`POST /login` handlers.
  - `jobrunner/templates/login.html`
  - `tests/jobrunner/conftest.py`: the `settings` fixture gains `return_origins=("http://casaos.local:5173",)`.

**Interfaces:**
- Produces:
  - `jobrunner.returnto.parse_origins(raw: str) -> tuple[str, ...]`: normalised origins; raises the `ValueError` above.
  - `jobrunner.returnto.safe_return_url(raw: str | None, origins: tuple[str, ...]) -> str | None`: returns `raw` unchanged when allowed, otherwise `None`.
  - `jobrunner.main.csp_header(jupyter_url: str, return_origins: tuple[str, ...] = ()) -> str`: `form-action 'self'` followed by each origin, space-separated. All other directives are unchanged.

**Steps**

- [ ] **Step 1: Write failing tests** in `tests/jobrunner/test_login_return.py`:
  - `test_parse_origins_normalises`: `" HTTP://CasaOS.local:5173/ ,https://ui.example:443"` gives `("http://casaos.local:5173", "https://ui.example")`.
  - `test_parse_origins_rejects_path`: `"http://a:1/app"` raises `ValueError` with the exact message.
  - `test_allows_listed_origin_with_path_and_query`: `safe_return_url("http://casaos.local:5173/stocks/RELIANCE?x=1", O)` returns the same string.
  - `test_rejects_lookalikes`: each of these gives `None`:
    - `http://casaos.local:5173.evil.example/`
    - `http://casaos.local:5173@evil.example/`
    - `http://evil.example/`
    - `https://casaos.local:5173/` (wrong scheme)
    - `//casaos.local:5173/`
    - `/stocks`
    - `javascript:alert(1)`
    - `http://casaos.local:5173\\@evil.example`
    - a 2049-character URL
  - `test_none_when_no_origins_configured`
  - `test_login_with_next_redirects_there`:
    - `GET /login?next=http://casaos.local:5173/stocks` renders a page containing `name="next" value="http://casaos.local:5173/stocks"`.
    - Posting the login form with that `next` gives 303 with `location == "http://casaos.local:5173/stocks"`.
  - `test_login_with_bad_next_goes_home`: 303 to `/`, and the page had no `name="next"` field.
  - `test_failed_login_keeps_next`: a wrong password gives 401 and a page that still contains the hidden `next`.
  - `test_logged_in_get_login_follows_next`: with the `logged_in` fixture, `GET /login?next=<allowed>` gives 303 to it. `GET /login?next=http://evil.example/` gives 303 to `/`.
  - `test_csp_form_action_lists_return_origins_only`: any page's `Content-Security-Policy` contains `form-action 'self' http://casaos.local:5173`. The origin appears exactly once in the header.
- [ ] **Step 2: Run them and see them fail.** `python -m pytest tests/jobrunner/test_login_return.py -q`. Expect FAIL (no module, no field).
- [ ] **Step 3: Implement** using `urllib.parse.urlsplit`:
  - Compare `(scheme, hostname, port-or-default)` against the parsed origins.
  - Reject when `username` or `password` is set, or when the raw string contains `\\` or any character below `0x20`.
  - In `login.html`, add `{% if next %}<input type="hidden" name="next" value="{{ next }}">{% endif %}`. Jinja autoescape covers quoting.
  - Pass `settings.return_origins` to `csp_header` where `create_app` builds `csp`.
- [ ] **Step 4: Run** `python -m pytest -q`. Expect all PASS, including the existing `test_web.py` login tests and `test_web_roles.py`. No route is added.
- [ ] **Step 5: Commit.** `feat(login): return to an allowlisted platform UI address after login`

### Task 2: Deploy files and docs

**Files:**
- Modify:
  - `deploy/casaos/docker-compose.yml`: `finaimine-jobs` environment `JOBRUNNER_RETURN_ORIGINS: ${JOBRUNNER_RETURN_ORIGINS:-}`.
  - `deploy/casaos/casaos-app.yml`: the same service, `JOBRUNNER_RETURN_ORIGINS: ""`, with a header comment line in the style of the other `JOBRUNNER_*` lines: `#   JOBRUNNER_RETURN_ORIGINS → where login may send people back to, e.g. http://casaos.local:5173 (finaimine-jobs only)`.
  - `deploy/casaos/.env.example`, `deploy/casaos/.env.windows.example`: `JOBRUNNER_RETURN_ORIGINS=` with a one-line comment.
  - `tests/test_deploy_files.py`: add `test_return_origins_on_finaimine_jobs_only`.
  - `README.md`: under the users/roles section, a short "Signing in to the platform UI" paragraph: what the setting does, one example value, and that the UI, FinAiMine-AI and this app must be reached at the same host name for the shared login to work.
  - `CLAUDE.md`: one line under *Job app* about `returnto.py`.

**Steps**

- [ ] **Step 1: Write the failing test** `test_return_origins_on_finaimine_jobs_only`: both compose files define `JOBRUNNER_RETURN_ORIGINS` for `finaimine-jobs` and for no other service.
- [ ] **Step 2: Run** `python -m pytest tests/test_deploy_files.py -q`. Expect FAIL.
- [ ] **Step 3: Edit the files listed.**
- [ ] **Step 4: Run** `python -m pytest -q`. Expect all PASS.
- [ ] **Step 5: Commit.** `docs(deploy): JOBRUNNER_RETURN_ORIGINS for the platform UI sign-in`
