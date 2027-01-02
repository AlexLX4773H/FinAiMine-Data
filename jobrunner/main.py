"""
FinAiMine job runner web app (FastAPI + Jinja2 + HTMX).

    uvicorn --factory jobrunner.main:create_app --host 0.0.0.0 --port 8090

Never imports pyspark: jobs run as child processes (jobrunner.runner), and the Tables page
reads Delta through deltalake only.
"""

import hashlib
import html
import importlib.metadata
import json
import logging
import os
import platform
import secrets
import sys
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urlsplit
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, RedirectResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from markupsafe import Markup
from starlette.concurrency import run_in_threadpool

from config import settings as cfg
from config import store
from config.markets import IN, US
from jobrunner.accounts_delta import AccountsMirrorWorker, check_mirror_before_db_init
from jobrunner.auth import (DASHBOARD_ONLY_MSG, DATA_HOST_ROLE_MSG, OUTCOME_FAILURE, OUTCOME_NEITHER,
                            OUTCOME_SUCCESS, WRONG_LOGIN_MSG, CsrfError, InvalidToken, LoginRateLimiter,
                            LoginRequired, RoleRequired, SignupRateLimiter, check_expected_user, client_ip_key,
                            csrf_token, forbidden_message, make_need, make_ui_need, origin_allowed, require_csrf,
                            require_ui_csrf, ui_csrf_token)
from jobrunner.config import Settings, load_settings
from jobrunner.country import UsAnswerGuard
from jobrunner.host_policy import (HostPolicyMiddleware, InternalCORSMiddleware, is_dashboard_host, is_data_host,
                                   is_public_host)
from jobrunner.intraday_live import IntradayLiveService
from jobrunner import targets, tokens
from jobrunner.db import ACTIVE_STATUSES, RUN_STATUSES, Db, RunRow
from jobrunner.hardening import make_non_dumpable, pid1_owned_by_root
from jobrunner.jobs import JOBS, VIEWS, validate_params
from jobrunner.labels import STATUS_LABELS
from jobrunner.notebook_view import inspect_job
from jobrunner.notebooks import EXAMPLE_NOTEBOOK, seed
from jobrunner.portfolio_seal import PortfolioSealer
from jobrunner.returnto import safe_return_url, safe_workspace_path
from jobrunner.ui_session import (
    CookieSessionMiddleware,
    EXPECTED_ACCOUNT_HEADER,
    EXPECTED_USER_HEADER,
    SCOPE_UI,
    SCOPE_WORKSPACE,
    SESSION_COOKIE_MAX_AGE_S,
    SESSION_SCOPE_HEADER,
    UI_SESSION_COOKIE,
    WORKSPACE_SESSION_COOKIE,
    derive_ui_secret_key,
    ui_session,
)
from jobrunner.page_data import DataLoading, PageDataWorker
from jobrunner.pages import Web, assistant, tracking, wiki
from jobrunner import pipelines as pl
from jobrunner.pages import catalog as catalog_pages
from jobrunner.pages import config as config_pages
from jobrunner.pages import config_api as config_api_pages
from jobrunner.pages import job_notebooks as job_notebook_pages
from jobrunner.pages import notebooks as notebook_pages
from jobrunner.pages import pipelines as pipelines_pages
from jobrunner.pages import portfolio as portfolio_pages
from jobrunner.pages import profile as profile_pages
from jobrunner.pages import sql as sql_pages
from jobrunner.pages import storage as storage_pages
from jobrunner.pages import users as users_pages
from jobrunner.platform import routes as platform_routes
from jobrunner.platform.state_store import StateStore
from jobrunner.platform.warehouse import Warehouse
from jobrunner.run_steps import format_duration_s, slice_log_lines
from jobrunner.runner import RunQueue
from jobrunner.scheduler import JobScheduler, format_ist
from jobrunner.spark_status import fetch_cluster_status
from jobrunner.sql_engine import SqlEngine
from jobrunner.tables import fmt_size
from jobrunner.users import ROLE_LABELS, PasswordBusyError, TOO_MANY_ATTEMPTS_MSG, Users, sees_predictions, sees_us
from jobrunner.workspace_view import WorkspaceView

logger = logging.getLogger(__name__)

HERE = Path(__file__).resolve().parent
_STATIC_DIR = HERE / "static"
_STATIC_HASH_CACHE: dict[str, tuple[int, int, str]] = {}


def static_url(name: str) -> str:
    """Return /static/<name>?v=<sha256-12>, cached until mtime or size changes."""
    rel = name.lstrip("/")
    static_root = _STATIC_DIR.resolve()
    path = (static_root / rel).resolve()
    if static_root not in path.parents:
        raise ValueError(f"Invalid static asset path: {name!r}")
    st = path.stat()
    sig = (st.st_mtime_ns, st.st_size)
    cached = _STATIC_HASH_CACHE.get(rel)
    if cached is None or cached[:2] != sig:
        digest = hashlib.sha256(path.read_bytes()).hexdigest()[:12]
        _STATIC_HASH_CACHE[rel] = (sig[0], sig[1], digest)
    else:
        digest = cached[2]
    return f"/static/{rel}?v={digest}"


IST = ZoneInfo("Asia/Kolkata")
PAGE_SIZE = 50
LOG_TAIL_LINES = 500


def nav_sections(settings: Settings) -> list:
    """Sidebar: (section label, [(href, label, opens in a new tab, lowest role that sees it)])."""
    return [
        ("Workspace", [("/wiki", "Wiki", False, "reader"),
                       ("/workspace-assistant", "Assistant", False, "reader"),
                       ("/notebooks", "Notebooks", False, "reader"),
                       ("/storage/notebooks", "Notebook files", False, "reader")]),
        ("Data", [("/tables", "Tables", False, "reader"), ("/sql", "SQL editor", False, "reader"),
                  ("/storage/warehouse", "Warehouse files", False, "reader"), ("/config", "Config", False, "reader"),
                  ("/tracking-requests", "Tracking requests", False, "reader")]),
        ("Workflows", [("/pipelines", "Pipelines", False, "reader"), ("/", "Jobs", False, "reader"),
                       ("/runs", "Runs", False, "reader"), ("/schedules", "Schedules", False, "reader")]),
        ("Compute", [(settings.link_master, "Cluster ↗", True, "reader"),
                     (settings.link_history, "History ↗", True, "reader"),
                     ("/settings", "Settings", False, "reader"), ("/users", "Users", False, "admin")]),
    ]


CRON_PRESETS = [
    ("0 19 * * mon-fri", "Weekdays 19:00"),
    ("0 7 * * *", "Daily 07:00"),
    ("0 9 * * sat", "Saturdays 09:00"),
    ("0 8 * * sun", "Sundays 08:00"),
]

_CSP_TEMPLATE = ("default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; "
       "connect-src 'self'; frame-ancestors 'none'; {form_action}; base-uri 'none'")


def csp_header(jupyter_url: str, return_origins: tuple[str, ...] = (), *, public_host: bool = False) -> str:
    """The app's CSP; internally JupyterLab may be framed and return origins are in form-action.

    On public hosts frame-src is 'none' and form-action is 'self' so LAN addresses never leak.
    """
    if public_host:
        return _CSP_TEMPLATE.format(form_action="form-action 'self'") + "; frame-src 'none'"
    form_action = " ".join(("form-action", "'self'", *return_origins))
    return f"{_CSP_TEMPLATE.format(form_action=form_action)}; frame-src {jupyter_url}"


# ---------------------------------------------------------------- template helpers

def _parse(iso: Optional[str]) -> Optional[datetime]:
    return datetime.fromisoformat(iso) if iso else None


def fmt_time(iso: Optional[str]) -> str:
    dt = _parse(iso)
    return dt.astimezone(IST).strftime("%d %b %H:%M:%S") if dt else "—"


def fmt_when(iso: Optional[str]) -> str:
    dt = _parse(iso)
    if dt is None:
        return "never"
    local = dt.astimezone(IST)
    today = datetime.now(IST).date()
    if local.date() == today:
        return f"today {local:%H:%M}"
    if local.date() == today - timedelta(days=1):
        return f"yesterday {local:%H:%M}"
    if (today - local.date()).days < 7:
        return f"{local:%a %H:%M}"
    return f"{local:%d %b}"


def fmt_duration(run: Optional[RunRow]) -> str:
    if run is None or not run.started_at:
        return "—"
    end = _parse(run.finished_at) or datetime.now(timezone.utc)
    return format_duration_s(int((end - _parse(run.started_at)).total_seconds()))


def duration_seconds(run: Optional[RunRow]) -> str:
    if run is None or not run.started_at:
        return ""
    end = _parse(run.finished_at) or datetime.now(timezone.utc)
    return str(max(0, int((end - _parse(run.started_at)).total_seconds())))


def log_class(line: str) -> str:
    if line.startswith("# "):
        return "l-meta"
    if "[ERROR]" in line or "Traceback" in line:
        return "l-err"
    if "[WARNING]" in line:
        return "l-warn"
    if ">>> STEP" in line:
        return "l-step"
    return ""


def status_label(status: Optional[str]) -> Markup:
    icon, text, css = STATUS_LABELS.get(status or "", ("•", status or "—", "st-cancelled"))
    return Markup(f'<span class="status {css}"><span aria-hidden="true">{icon}</span> {text}</span>')


def _tail(path: str, limit: int = LOG_TAIL_LINES) -> list:
    p = Path(path)
    if not p.exists():
        return []
    lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
    return lines[-limit:]


def _key_state(name: str) -> str:
    return "set" if os.environ.get(name) else "not set"


def _store_summary() -> list:
    """The Settings page's rows about the config store; a file with errors is reported, not raised."""
    try:
        tracked = str(len(store.tracked_tickers(market=IN)))
    except (store.ConfigError, OSError):
        tracked = "universe.json has errors (see Config)"
    try:
        google = "on" if store.load("ingestion", market=IN).sources.news.google_news_rss else "off"
    except (store.ConfigError, OSError):
        google = "ingestion.json has errors (see Config)"
    return [("Tracked tickers", tracked), ("Google News RSS", google)]


def _version(package: str) -> str:
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return "not installed"


# ---------------------------------------------------------------- app factory

def create_app(settings: Optional[Settings] = None, *, queue=None, scheduler=None, db: Optional[Db] = None,
               sql_engine=None, warehouse: Optional[Warehouse] = None,
               state_store: Optional[StateStore] = None, config_store_path: Optional[Path] = None,
               intraday_live: Optional[IntradayLiveService] = None,
               us_warehouse: Optional[Warehouse] = None,
               us_intraday_live: Optional[IntradayLiveService] = None,
               start_background: bool = True) -> FastAPI:
    settings = settings or load_settings()
    if db is None:
        check_mirror_before_db_init(settings.db_path, settings.accounts_delta_path)
        db = Db(settings.db_path)
    db.init(admin_username=settings.username)
    portfolio_sealer = PortfolioSealer(settings.effective_portfolio_key, key_env=settings.portfolio_key_env)
    db.migrate_portfolios(portfolio_sealer, admin_username=settings.username)
    portfolio_key_ok = db.verify_or_init_portfolio_key(portfolio_sealer)
    if not portfolio_key_ok:
        hint = (
            "" if portfolio_sealer.key_env == "JOBRUNNER_PORTFOLIO_KEY"
            else " (or set JOBRUNNER_PORTFOLIO_KEY to the previous secret key)"
        )
        logger.error("Portfolio key check failed. Check %s%s.", portfolio_sealer.key_env, hint)
    try:
        db.seed_reservations_from_user_state(settings.user_state_db_path)
    except Exception:
        logger.warning("Could not seed username reservations from %s", settings.user_state_db_path, exc_info=True)
    try:  # the config files exist before the first page or job reads them
        created = store.ensure_seeded(market=IN)
        if created:
            logger.info("Created %s in %s from the defaults.", ", ".join(f"{n}.json" for n in created), store.root(market=IN))
    except (OSError, store.ConfigError):
        logger.warning("Could not create the config files in %s", store.root(market=IN), exc_info=True)
    try:  # on its own: trouble with the US files must not touch India's
        store.ensure_seeded(market=US)
    except (OSError, store.ConfigError):
        logger.warning("Could not create the US config files in %s", store.root(market=US), exc_info=True)
    if queue is None:
        queue = RunQueue(db, settings)
    if scheduler is None:
        scheduler = JobScheduler(db, queue, settings)
    if sql_engine is None:
        sql_engine = SqlEngine(db, settings)  # starts no kernel until the first query
    mirror_worker = AccountsMirrorWorker(db, settings.accounts_delta_path)
    live_service = intraday_live if intraday_live is not None else IntradayLiveService()
    # One budget for both: Yahoo sees one caller. The night's US job loads what this one doesn't fetch after the close.
    us_live_service = us_intraday_live if us_intraday_live is not None else IntradayLiveService(
        market=US, budget=live_service.budget, fetch_when_closed=False)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_background:  # without a handler, Python shows warnings only
            logging.basicConfig(level=logging.WARNING, format="%(asctime)s [%(levelname)s] %(message)s")
            logging.getLogger("jobrunner").setLevel(logging.INFO)
        try:
            if seed(settings.notebooks_dir, EXAMPLE_NOTEBOOK):
                logger.info("Put %s into the empty notebook folder.", EXAMPLE_NOTEBOOK.name)
        except OSError:
            logger.warning("Could not put the example notebook into %s", settings.notebooks_dir, exc_info=True)
        if start_background:
            if sys.platform.startswith("linux") and not make_non_dumpable():
                logger.warning("Could not mark the app non-dumpable; its environment may be readable by its children.")
            if pid1_owned_by_root() is False:
                logger.warning("PID 1 isn't root-owned, so jobs and notebooks can read the login secrets from "
                               "/proc/1/environ. Fix: on CasaOS, re-import casaos-app.yml (Route A); in compose, "
                               'set user: "0:0" on finaimine-jobs.')
            mirror_worker.start()
            live_service.start()
            us_live_service.start()
            await queue.start()
            scheduler.start()
            await sql_engine.start()
            page_data_worker.start()
        try:
            yield
        finally:
            if start_background:
                await run_in_threadpool(page_data_worker.stop)
            try:
                await run_in_threadpool(live_service.shutdown)
            finally:
                await run_in_threadpool(us_live_service.shutdown)
            if start_background:
                await sql_engine.stop()
                scheduler.shutdown()
                await queue.stop()
                await run_in_threadpool(mirror_worker.stop)

    app = FastAPI(title="FinAiMine Jobs", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(
        CookieSessionMiddleware,
        secret_key=settings.secret_key,
        session_cookie=WORKSPACE_SESSION_COOKIE,
        scope_key="session",
        same_site="strict",
        https_only=False,
        max_age=SESSION_COOKIE_MAX_AGE_S,
    )
    app.add_middleware(
        CookieSessionMiddleware,
        secret_key=derive_ui_secret_key(settings.secret_key),
        session_cookie=UI_SESSION_COOKIE,
        scope_key="ui_session",
        same_site="strict",
        https_only=False,
        max_age=SESSION_COOKIE_MAX_AGE_S,
    )
    app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")

    templates = Jinja2Templates(directory=HERE / "templates")
    templates.env.filters.update(time=fmt_time, when=fmt_when, duration=fmt_duration, duration_s=duration_seconds,
                                 logclass=log_class, size=fmt_size)
    templates.env.globals.update(status_label=status_label, nav=nav_sections(settings),
                                 static_url=static_url,
                                 job_notebook=lambda spec: inspect_job(spec, settings.repo_dir),
                                 links={"master": settings.link_master, "history": settings.link_history,
                                        "live": settings.link_live},
                                 role_label=lambda role: ROLE_LABELS[role],
                                 windowed_sources_by_market={"IN": store.windowed_sources(market=IN),
                                                             "US": store.windowed_sources(market=US)})
    limiter = LoginRateLimiter()
    signup_limiter = SignupRateLimiter()
    app.state.settings = settings
    app.state.db = db
    app.state.portfolio_sealer = portfolio_sealer
    app.state.portfolio_key_ok = portfolio_key_ok
    app.state.mirror_worker = mirror_worker
    app.state.login_limiter = limiter
    app.state.signup_limiter = signup_limiter
    users = app.state.users = Users(db, settings, on_change=mirror_worker.signal)
    app.state.warehouse = warehouse if warehouse is not None else Warehouse(Path(cfg.DELTA_WAREHOUSE_PATH))
    app.state.state_store = state_store if state_store is not None else StateStore(settings.user_state_db_path)
    app.state.config_store_path = Path(config_store_path) if config_store_path is not None else None
    app.state.intraday_live = live_service
    # The US beside India's (see jobrunner.country). The page worker opens the tables on startup.
    app.state.us_warehouse = (
        us_warehouse if us_warehouse is not None else Warehouse(app.state.warehouse.root, market=US))
    app.state.us_config_store_path = (
        app.state.config_store_path / US.config_subdir if app.state.config_store_path is not None else None)
    app.state.us_intraday_live = us_live_service
    page_data_worker = app.state.page_data_worker = PageDataWorker(app.state, settings)

    @app.exception_handler(DataLoading)
    async def data_loading(request: Request, exc: DataLoading):
        return JSONResponse({"detail": str(exc), "code": "data_loading"}, status_code=503,
                            headers={"Retry-After": "5"})

    need = make_need(users, lambda raw: tokens.resolve(db, raw))
    ui_need = make_ui_need(users)

    csp = csp_header(settings.jupyter_url, settings.return_origins)
    public_csp = csp_header(settings.jupyter_url, (), public_host=True)

    @app.middleware("http")
    async def security_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("Content-Security-Policy", public_csp if is_public_host(request) else csp)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("Referrer-Policy", "same-origin")
        return response

    app.add_middleware(platform_routes.PrivateNoStore)
    app.add_middleware(UsAnswerGuard)
    app.add_middleware(
        InternalCORSMiddleware,
        allow_origins=list(settings.return_origins),
        allow_credentials=True,
        allow_methods=["GET", "PUT", "POST", "PATCH", "DELETE"],
        allow_headers=[
            "Content-Type",
            "X-Requested-With",
            "X-CSRF-Token",
            SESSION_SCOPE_HEADER,
            EXPECTED_USER_HEADER,
            EXPECTED_ACCOUNT_HEADER,
        ],
    )
    app.add_middleware(HostPolicyMiddleware, fastapi_app=app, settings=settings)

    @app.exception_handler(InvalidToken)
    async def _invalid_token(request: Request, exc: InvalidToken):
        return JSONResponse({"detail": "invalid token"}, status_code=401, headers={"WWW-Authenticate": "Bearer"})

    @app.exception_handler(LoginRequired)
    async def _login_required(request: Request, exc: LoginRequired):
        if request.url.path.startswith("/api/") or request.url.path.startswith("/ui/"):
            return JSONResponse({"detail": "login required"}, status_code=401)
        if request.headers.get("HX-Request"):
            return Response(status_code=204, headers={"HX-Redirect": "/login"})
        return RedirectResponse("/login", status_code=303)

    def _is_proxied_workspace(request: Request) -> bool:
        if is_data_host(request):
            return False
        return request.headers.get(SESSION_SCOPE_HEADER, "").strip().lower() == SCOPE_WORKSPACE

    def _workspace_home(request: Request) -> str:
        return "/workspace/" if _is_proxied_workspace(request) else "/"

    def _workspace_next(request: Request, raw: Optional[str]) -> str:
        home = _workspace_home(request)
        safe = safe_workspace_path(raw)
        if not safe:
            return home
        if urlsplit(safe).path == "/":
            return home + safe[1:]
        return safe

    def _switch_next_query(request: Request) -> str:
        raw = request.url.path + (f"?{request.url.query}" if request.url.query else "")
        safe = safe_workspace_path(raw)
        if not safe or safe in ("/", "/workspace/"):
            return ""
        return f"?next={quote(safe, safe='')}"

    def render(request: Request, name: str, status_code: int = 200, **context):
        user = getattr(request.state, "user", None)  # set by need(); None on the public routes
        # Avoid calling csrf_token(request) when the caller supplied a UI-scoped CSRF token so /ui/* never touches finaimine_session.
        if "csrf" not in context:
            context["csrf"] = csrf_token(request)
        if "workspace_home" not in context:
            context["workspace_home"] = _workspace_home(request)
        if "switch_next_query" not in context:
            context["switch_next_query"] = _switch_next_query(request)
        context.setdefault("is_public_host", is_public_host(request))
        context.setdefault("signup_enabled", settings.signup_enabled)
        if "access_pending_count" not in context:
            context["access_pending_count"] = users.count_pending_access_requests() if (user is not None and user.can("admin")) else 0
        context.update(user=user, logged_in=user is not None, can=lambda role: user is not None and user.can(role))
        context.setdefault("active", "")
        return templates.TemplateResponse(request, name, context, status_code=status_code)

    # What every page needs, and web.view(request): the only way to a list or an item of the workspace.
    web = Web(settings=settings, db=db, queue=queue, scheduler=scheduler, render=render, templates=templates,
              users=users, need=need, sql_engine=sql_engine, login_limiter=limiter, signup_limiter=signup_limiter)

    def _ui_origins(request: Request) -> tuple[str, ...]:
        if is_dashboard_host(request):
            host = request.scope.get("finaimine_host")
            return (f"https://{host}",) if host else ()
        return settings.return_origins

    def _default_ui_url(request: Request) -> Optional[str]:
        if is_dashboard_host(request):
            host = request.scope.get("finaimine_host")
            return f"https://{host}/" if host else None
        return f"{settings.return_origins[0]}/" if settings.return_origins else None

    def _render_ui_login(request: Request, status_code: int = 200, *, next_url: Optional[str] = None,
                         switch_mode: bool = False, username: str = "", error: Optional[str] = None,
                         signed_in_notice: Optional[str] = None):
        current = users.resolve_readonly(ui_session(request), scope=SCOPE_UI)
        cancel_url = (next_url or _default_ui_url(request)) if (switch_mode or current is not None) else None
        return render(
            request,
            "login.html",
            status_code,
            csrf=ui_csrf_token(request),
            app_label="DASHBOARD",
            form_action="/ui/login",
            next=next_url,
            switch_mode=switch_mode,
            current_user=current,
            current_scope_label="dashboard",
            cancel_url=cancel_url,
            username=username,
            error=error,
            signed_in_notice=signed_in_notice,
        )

    def _render_workspace_switch(request: Request, status_code: int = 200, *, next_path: Optional[str] = None,
                                 username: str = "", error: Optional[str] = None):
        current = users.resolve_readonly(request.session, scope=SCOPE_WORKSPACE)
        target = next_path or _workspace_home(request)
        return render(
            request,
            "login.html",
            status_code,
            csrf=csrf_token(request),
            app_label="WORKSPACE",
            form_action="/switch-account",
            next=target,
            switch_mode=True,
            current_user=current,
            current_scope_label="Data workspace",
            cancel_url=target,
            username=username,
            error=error,
        )

    @app.exception_handler(CsrfError)
    async def _csrf_error(request: Request, exc: CsrfError):
        accept = request.headers.get("accept", "").lower()
        msg = "Your session changed in another tab. Check the current account below and try again."
        if "text/html" in accept and request.url.path == "/ui/login":
            return _render_ui_login(request, 403, error=msg, switch_mode=True)
        if "text/html" in accept and request.url.path == "/switch-account":
            return _render_workspace_switch(request, 403, error=msg)
        return JSONResponse({"detail": exc.detail}, status_code=403)

    @app.exception_handler(RoleRequired)
    async def _role_required(request: Request, exc: RoleRequired):
        message = forbidden_message(request.state.user, exc.role, data_host_floor=exc.data_host_floor)
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": message}, status_code=403)
        if request.headers.get("HX-Request"):  # a toast, not a swap: htmx leaves the page as it is on a 403
            return PlainTextResponse(message, status_code=403,
                                     headers={"HX-Trigger": json.dumps({"showToast": message})})
        # Shown as element text, so quotes needn't be escaped: the copy keeps its "can't" as written.
        return render(request, "forbidden.html", 403, message=Markup(html.escape(message, quote=False)))

    def job_view(request: Request, view: str) -> dict:
        view = view if view in VIEWS else "jobs"
        return {"groups": web.view(request).job_groups(view), "view": view, "collapsible": view == "jobs"}

    def job_table(request: Request, view: str, status_code: int = 200, toast: Optional[str] = None):
        response = render(request, "partials/job_table.html", status_code, **job_view(request, view))
        if toast:
            response.headers["HX-Trigger"] = json.dumps({"showToast": toast})
        return response

    def run_or_404(view: WorkspaceView, run_id: str) -> RunRow:
        run = view.run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="No such run")
        return run

    # ------------------------------------------------------------ public
    @app.get("/api/health")
    def health():
        return {"ok": True}

    @app.get("/api/whoami")
    def whoami(request: Request):
        """For JupyterLab (NEW_PLAN_05): who the workspace session cookie (finaimine_session) belongs to."""
        user = users.resolve_readonly(request.session, scope=SCOPE_WORKSPACE)
        if user is None:
            return JSONResponse({"detail": "login required"}, status_code=401)
        if is_data_host(request) and not user.can("contributor"):
            return JSONResponse({"detail": DATA_HOST_ROLE_MSG}, status_code=403)
        return {"user": user.name, "role": user.role, "us_access": sees_us(user)}

    def _workspace_login_next(request: Request, raw: Optional[str]) -> Optional[str]:
        if is_data_host(request):
            return safe_workspace_path(raw)
        return safe_return_url(raw, settings.return_origins)

    def _min_workspace_role(request: Request) -> tuple[str, str]:
        if is_data_host(request):
            return "contributor", DATA_HOST_ROLE_MSG
        return "reader", DASHBOARD_ONLY_MSG

    @app.get("/login")
    def login_page(request: Request):
        next_url = _workspace_login_next(request, request.query_params.get("next"))
        existing = users.resolve_readonly(request.session, scope=SCOPE_WORKSPACE)
        min_role, _ = _min_workspace_role(request)
        if existing is not None and existing.can(min_role):
            return RedirectResponse(next_url or _workspace_home(request), status_code=303)
        return render(request, "login.html", next=next_url)

    @app.post("/login", dependencies=[Depends(require_csrf)])
    async def login_submit(request: Request):
        ip = client_ip_key(request, settings.client_ip_header)
        public = is_public_host(request)
        form = await request.form()
        next_url = _workspace_login_next(request, str(form.get("next", "")))
        username = str(form.get("username", ""))
        if not limiter.reserve(ip, username, public_host=public, admin_name=settings.username):
            return render(request, "login.html", 429, next=next_url, error=TOO_MANY_ATTEMPTS_MSG)
        outcome = OUTCOME_NEITHER
        try:
            auth_result = await run_in_threadpool(users.authenticate_for_session, username, str(form.get("password", "")))
            outcome = OUTCOME_FAILURE if auth_result is None else OUTCOME_SUCCESS
        except PasswordBusyError:
            return render(request, "login.html", 429, next=next_url, error=TOO_MANY_ATTEMPTS_MSG)
        finally:
            limiter.finish(ip, username, outcome=outcome, public_host=public, admin_name=settings.username)
        if auth_result is None:
            return render(request, "login.html", 401, username=username, next=next_url, error=WRONG_LOGIN_MSG)
        user, epoch = auth_result
        min_role, denied_msg = _min_workspace_role(request)
        if not user.can(min_role):
            return render(request, "login.html", 403, username=username, next=next_url, error=denied_msg)
        request.session.clear()
        new_session = users.session_for(user, scope=SCOPE_WORKSPACE, epoch=epoch)
        new_session["csrf"] = secrets.token_urlsafe(32)
        request.session.update(new_session)
        return RedirectResponse(next_url or _workspace_home(request), status_code=303)

    @app.get("/switch-account")
    def switch_account_page(request: Request):
        next_path = _workspace_next(request, request.query_params.get("next"))
        return _render_workspace_switch(request, next_path=next_path)

    @app.post("/switch-account", dependencies=[Depends(require_csrf)])
    async def switch_account_submit(request: Request):
        ip = client_ip_key(request, settings.client_ip_header)
        public = is_public_host(request)
        form = await request.form()
        next_path = _workspace_next(request, str(form.get("next", "")))
        username = str(form.get("username", ""))
        if not limiter.reserve(ip, username, public_host=public, admin_name=settings.username):
            return _render_workspace_switch(request, 429, next_path=next_path, error=TOO_MANY_ATTEMPTS_MSG)
        outcome = OUTCOME_NEITHER
        try:
            auth_result = await run_in_threadpool(users.authenticate_for_session, username, str(form.get("password", "")))
            outcome = OUTCOME_FAILURE if auth_result is None else OUTCOME_SUCCESS
        except PasswordBusyError:
            return _render_workspace_switch(request, 429, next_path=next_path, error=TOO_MANY_ATTEMPTS_MSG)
        finally:
            limiter.finish(ip, username, outcome=outcome, public_host=public, admin_name=settings.username)
        if auth_result is None:
            return _render_workspace_switch(request, 401, next_path=next_path, username=username, error=WRONG_LOGIN_MSG)
        user, epoch = auth_result
        min_role, denied_msg = _min_workspace_role(request)
        if not user.can(min_role):
            return _render_workspace_switch(request, 403, next_path=next_path, username=username, error=denied_msg)
        request.session.clear()
        new_session = users.session_for(user, scope=SCOPE_WORKSPACE, epoch=epoch)
        new_session["csrf"] = secrets.token_urlsafe(32)
        request.session.update(new_session)
        return RedirectResponse(next_path, status_code=303)

    @app.post("/logout", dependencies=need("viewer", csrf=True))
    def logout(request: Request):
        request.session.clear()
        return RedirectResponse("/login", status_code=303)

    # ------------------------------------------------------------ UI dashboard auth (finaimine_ui_session only)
    @app.get("/ui/whoami")
    def ui_whoami(request: Request):
        """For the dashboard UI and assistant backend: validates ONLY finaimine_ui_session (never workspace session)."""
        user = users.resolve_readonly(ui_session(request), scope=SCOPE_UI)
        if user is None:
            return JSONResponse({"detail": "login required"}, status_code=401)
        return {"user": user.name, "role": user.role, "predictions": sees_predictions(user, settings),
                "us_access": sees_us(user)}

    @app.get("/ui/csrf", dependencies=ui_need("viewer"))
    def ui_csrf(request: Request):
        if not origin_allowed(request):
            raise HTTPException(status_code=403, detail="Origin not allowed.")
        return {"csrf_token": ui_csrf_token(request), "username": request.state.user.name}

    @app.get("/ui/login")
    def ui_login_page(request: Request):
        next_url = safe_return_url(request.query_params.get("next"), _ui_origins(request))
        switch_mode = request.query_params.get("switch") == "1"
        current = users.resolve_readonly(ui_session(request), scope=SCOPE_UI)
        if not switch_mode and current is not None:
            target = next_url or _default_ui_url(request)
            if target:
                return RedirectResponse(target, status_code=303)
            return _render_ui_login(
                request, 200, switch_mode=False,
                signed_in_notice=f"Signed in to the dashboard as {current.name}. Set JOBRUNNER_RETURN_ORIGINS to return automatically.",
            )
        return _render_ui_login(request, next_url=next_url, switch_mode=switch_mode)

    @app.get("/ui/switch")
    def ui_switch_page(request: Request):
        next_url = safe_return_url(request.query_params.get("next"), _ui_origins(request))
        return _render_ui_login(request, next_url=next_url, switch_mode=True)

    @app.post("/ui/login", dependencies=[Depends(require_ui_csrf)])
    async def ui_login_submit(request: Request):
        ip = client_ip_key(request, settings.client_ip_header)
        public = is_public_host(request)
        form = await request.form()
        next_url = safe_return_url(str(form.get("next", "")), _ui_origins(request))
        switch_mode = str(form.get("switch", "")) == "1"
        username = str(form.get("username", ""))
        if not limiter.reserve(ip, username, public_host=public, admin_name=settings.username):
            return _render_ui_login(
                request, 429, next_url=next_url, switch_mode=switch_mode, error=TOO_MANY_ATTEMPTS_MSG,
            )
        outcome = OUTCOME_NEITHER
        try:
            auth_result = await run_in_threadpool(users.authenticate_for_session, username, str(form.get("password", "")))
            outcome = OUTCOME_FAILURE if auth_result is None else OUTCOME_SUCCESS
        except PasswordBusyError:
            return _render_ui_login(
                request, 429, next_url=next_url, switch_mode=switch_mode, error=TOO_MANY_ATTEMPTS_MSG,
            )
        finally:
            limiter.finish(ip, username, outcome=outcome, public_host=public, admin_name=settings.username)
        if auth_result is None:
            return _render_ui_login(
                request, 401, next_url=next_url, switch_mode=switch_mode,
                username=username, error=WRONG_LOGIN_MSG,
            )
        user, epoch = auth_result
        sess = ui_session(request)
        if sess is None:
            raise RuntimeError("UI session middleware is not configured")
        sess.clear()
        new_session = users.session_for(user, scope=SCOPE_UI, epoch=epoch)
        new_session["csrf"] = secrets.token_urlsafe(32)
        sess.update(new_session)
        target = next_url or _default_ui_url(request)
        if target:
            return RedirectResponse(target, status_code=303)
        return _render_ui_login(
            request, 200, switch_mode=False,
            signed_in_notice=f"Signed in to the dashboard as {user.name}. Set JOBRUNNER_RETURN_ORIGINS to return automatically.",
        )

    @app.post("/ui/logout", dependencies=ui_need("viewer", csrf=True))
    async def ui_logout(request: Request):
        check_expected_user(request)
        sess = ui_session(request)
        if sess is not None:
            sess.clear()
        accept = request.headers.get("accept", "").lower()
        requested_with = request.headers.get("X-Requested-With", "")
        if "application/json" in accept or requested_with == "FinAiMine":
            return JSONResponse({"ok": True})
        next_url = safe_return_url(request.query_params.get("next"), settings.return_origins)
        return RedirectResponse(f"/ui/login?next={quote(next_url, safe='')}" if next_url else "/ui/login", status_code=303)

    # ------------------------------------------------------------ jobs
    @app.get("/", dependencies=need("reader"))
    def jobs_page(request: Request):
        return render(request, "jobs.html", active="/", **job_view(request, "jobs"))

    @app.get("/partials/jobs", dependencies=need("reader"))
    def jobs_partial(request: Request, view: str = "jobs"):
        return job_table(request, view)

    @app.get("/partials/status", dependencies=need("reader"))
    def status_partial(request: Request):
        running, current = web.view(request).running()
        return render(request, "partials/status_bar.html", spark=fetch_cluster_status(settings.spark_master_ui_url),
                      queue_length=queue.queue_length, running=running, running_id=current.id if current else None,
                      sql_state=sql_engine.state)

    @app.post("/jobs/{job_id}/run", dependencies=need("writer", csrf=True))
    async def run_job(request: Request, job_id: str, view: str = "jobs"):
        form = await request.form()
        if (await run_in_threadpool(web.view, request)).job(job_id) is None:
            raise HTTPException(status_code=404, detail="No such job")
        params = {k: str(v) for k, v in form.items() if k != "csrf_token"}
        try:
            clean = validate_params(job_id, params)
        except ValueError as e:
            return PlainTextResponse(str(e), status_code=400)
        run_id = queue.enqueue(job_id, clean, "manual", started_by=request.state.user.name)
        if request.headers.get("HX-Request"):
            return job_table(request, view, toast=f"Queued: {JOBS[job_id].title}")
        return RedirectResponse(f"/runs/{run_id}", status_code=303)

    # ------------------------------------------------------------ runs
    def _step_context(view: WorkspaceView, run: RunRow, step: str) -> tuple[list[str], dict]:
        if not view.is_builtin_pipeline(run.job_id):
            raise HTTPException(status_code=404, detail="No such job step")
        all_lines, parsed = view.builtin_run_steps(run)
        step_state = parsed.by_id(step)
        if step_state is None:
            raise HTTPException(status_code=404, detail="No such job step")
        ctx = view.run_context(run)
        ctx.update(step=step_state, step_total=len(parsed.steps),
                   step_active=ctx["run_active"] and step_state.status == "RUNNING",
                   has_markers=parsed.has_markers)
        return all_lines, ctx

    @app.get("/runs", dependencies=need("reader"))
    def runs_page(request: Request, job: str = "", status: str = "", q: str = "", page: int = 1):
        page = max(1, page)
        try:
            targets.parse(job)
        except ValueError:
            job = ""
        status = status if status in RUN_STATUSES else ""
        q = (q or "").strip()[:200]
        view = web.view(request)
        rows = view.runs(job, status, limit=PAGE_SIZE + 1, offset=(page - 1) * PAGE_SIZE, q=q)
        groups = view.target_groups()
        known = {value for _, items in groups for value, _ in items}
        titles = {r.job_id: view.title(r.job_id) for r in rows}
        return render(request, "runs.html", active="/runs", runs=rows[:PAGE_SIZE], has_next=len(rows) > PAGE_SIZE,
                      page=page, job=job, job_title=view.title(job) if job else "",
                      job_listed=job in known, target_groups=groups, titles=titles, status=status, q=q,
                      statuses=RUN_STATUSES, now=datetime.now(timezone.utc).isoformat(),
                      active_runs=sum(len(view.runs(status=s, limit=PAGE_SIZE)) for s in ACTIVE_STATUSES))

    @app.get("/runs/{run_id}", dependencies=need("reader"))
    def run_page(request: Request, run_id: str, tab: str = "", step: str = ""):
        view = web.view(request)
        run = run_or_404(view, run_id)
        if step:
            all_lines, ctx = _step_context(view, run, step)
            step_state = ctx["step"]
            lines = [] if ctx["step_active"] or not step_state.started else slice_log_lines(all_lines, step_state)
            return render(request, "run_detail.html", active="/runs", lines=lines, tab="step", steps=None, **ctx)
        ctx = view.run_context(run)
        if ctx["is_pipeline"]:
            tab = "log" if tab == "log" else "jobs"
            steps = None
            has_markers = False
            if ctx["is_builtin"]:
                all_lines, parsed = view.builtin_run_steps(run)
                has_markers = parsed.has_markers
                steps = pl.builtin_step_rows(run.id, parsed)
                show_unrecorded = tab == "jobs" and not ctx["run_active"] and not has_markers
                lines = all_lines[-LOG_TAIL_LINES:] if show_unrecorded or (tab == "log" and not ctx["run_active"]) else []
            else:
                show_unrecorded = False
                steps = view.run_steps(run)
                lines = [] if ctx["run_active"] or tab != "log" else _tail(run.log_path)
            return render(request, "run_detail.html", active="/runs", lines=lines, tab=tab, steps=steps,
                          has_markers=has_markers, show_unrecorded=show_unrecorded, **ctx)
        tab = "output" if tab == "output" and run.output_path else "log"
        lines = [] if ctx["run_active"] or tab == "output" else _tail(run.log_path)
        return render(request, "run_detail.html", active="/runs", lines=lines, tab=tab, steps=None,
                      has_markers=False, show_unrecorded=False, **ctx)

    @app.get("/runs/{run_id}/partials/header", dependencies=need("reader"))
    def run_header(request: Request, run_id: str, step: str = ""):
        view = web.view(request)
        run = run_or_404(view, run_id)
        if step:
            _, ctx = _step_context(view, run, step)
            return render(request, "partials/run_header.html", **ctx)
        return render(request, "partials/run_header.html", **view.run_context(run))

    @app.get("/runs/{run_id}/stream", dependencies=need("reader"))
    async def run_stream(request: Request, run_id: str, step: str = ""):
        view = await run_in_threadpool(web.view, request)
        run = run_or_404(view, run_id)
        valid_ids: list[str] = []
        if step:
            if not view.is_builtin_pipeline(run.job_id):
                raise HTTPException(status_code=404, detail="No such job step")
            valid_ids = [spec.id for spec in view.builtin_steps(run.job_id)]
            if step not in valid_ids:
                raise HTTPException(status_code=404, detail="No such job step")
        required_role = "contributor" if is_data_host(request) else "reader"
        session_snapshot = dict(request.session)

        def still_allowed() -> bool:
            current = users.resolve_readonly(session_snapshot, scope=SCOPE_WORKSPACE)
            return current is not None and current.can(required_role) and web.view_of(current).run_visible(run)

        async def events():
            stream = (
                queue.follow_step_log(run_id, step, valid_ids, keep_going=still_allowed)
                if step
                else queue.follow_log(run_id, keep_going=still_allowed)
            )
            async for line in stream:
                if not still_allowed():
                    return
                yield f"data: {line}\n\n"
            if not still_allowed():
                return
            current_view = web.view(request)
            final = current_view.run(run_id)
            if step and final is not None:
                _, parsed = current_view.builtin_run_steps(final)
                step_state = parsed.by_id(step)
                done_status = step_state.status if step_state else final.status
            else:
                done_status = final.status if final else "UNKNOWN"
            yield f"event: done\ndata: {done_status}\n\n"

        return StreamingResponse(events(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    @app.post("/runs/{run_id}/cancel", dependencies=need("writer", csrf=True))
    async def cancel_run(request: Request, run_id: str, view: str = "jobs", step: str = ""):
        view = await run_in_threadpool(web.view, request)
        run_or_404(view, run_id)
        await queue.cancel(run_id)
        if request.headers.get("HX-Target") == "job-table":
            return job_table(request, view, toast="Stopping…")
        if request.headers.get("HX-Request"):
            if step:
                _, ctx = _step_context(view, run_or_404(view, run_id), step)
                return render(request, "partials/run_header.html", **ctx)
            return render(request, "partials/run_header.html", **view.run_context(run_or_404(view, run_id)))
        return RedirectResponse(f"/runs/{run_id}", status_code=303)

    # ------------------------------------------------------------ schedules
    def schedules_view(request: Request, status_code: int = 200, error: Optional[str] = None):
        rows = []
        view = web.view(request)
        reason, waiting = scheduler.waiting()
        for s in view.schedules():
            nxt = scheduler.next_run(s.id)
            rows.append({"s": s, "title": view.title(s.job_id), "waiting": s.id in waiting,
                         "next": format_ist(nxt) if nxt else "—"})
        groups = view.target_groups()
        known = {value for _, items in groups for value, _ in items}
        return render(request, "schedules.html", status_code, active="/schedules", rows=rows, error=error,
                      waiting_for=reason if any(row["waiting"] for row in rows) else None,  # only for rows shown here
                      target_groups=groups, known_targets=known, presets=CRON_PRESETS)

    async def save_schedule(request: Request, schedule_id: Optional[int]):
        form = await request.form()
        view = await run_in_threadpool(web.view, request)
        if schedule_id is not None and view.schedule(schedule_id) is None:
            raise HTTPException(status_code=404, detail="No such schedule")
        params = {k: str(form.get(k, "")) for k in ("tickers", "period", "skip_news") if form.get(k)}
        try:
            view.check_target(str(form.get("job_id", "")))
            scheduler.upsert(schedule_id, str(form.get("name", "")), str(form.get("job_id", "")),
                             str(form.get("cron", "")).strip(), params, form.get("enabled") == "on")
        except ValueError as e:
            return schedules_view(request, 400, error=str(e))
        return RedirectResponse("/schedules", status_code=303)

    @app.get("/schedules", dependencies=need("reader"))
    def schedules_page(request: Request):
        return schedules_view(request)

    @app.post("/schedules", dependencies=need("contributor", csrf=True))
    async def create_schedule(request: Request):
        return await save_schedule(request, None)

    @app.post("/schedules/{schedule_id}", dependencies=need("contributor", csrf=True))
    async def update_schedule(request: Request, schedule_id: int):
        return await save_schedule(request, schedule_id)

    @app.post("/schedules/{schedule_id}/run-now", dependencies=need("writer", csrf=True))
    def run_schedule_now(request: Request, schedule_id: int):
        if web.view(request).schedule(schedule_id) is None:
            raise HTTPException(status_code=404, detail="No such schedule")
        run_id = scheduler.run_now(schedule_id, started_by=request.state.user.name)
        return RedirectResponse(f"/runs/{run_id}", status_code=303)

    # ------------------------------------------------------------ settings (tables: pages/catalog.py)
    @app.get("/settings", dependencies=need("reader"))
    def settings_page(request: Request):
        summary = [
            ("Delta engine", cfg.DELTA_ENGINE),
            ("Warehouse", str(cfg.DELTA_WAREHOUSE_PATH)),
            ("Spark master", cfg.SPARK_MASTER),
            *_store_summary(),
            ("Log retention", f"{settings.log_retention_days} days"),
        ]
        versions = [("Python", platform.python_version())] + [
            (pkg, _version(pkg)) for pkg in ("pyspark", "delta-spark", "deltalake", "pandas", "fastapi")]
        keys = [(name, _key_state(name)) for name in ("NEWSAPI_KEY", "FMP_KEY")]
        return render(request, "settings.html", active="/settings", summary=summary, versions=versions, keys=keys)

    @app.get("/api/status", dependencies=need("reader"))
    def api_status(request: Request):
        return {"running": web.view(request).running_id(), "queue": queue.queue_length,
                "spark": asdict(fetch_cluster_status(settings.spark_master_ui_url))}

    wiki.register(app, web)
    assistant.register(app, web)
    tracking.register(app, web)
    catalog_pages.register(app, web)
    config_pages.register(app, web)
    config_api_pages.register(app, web)
    notebook_pages.register(app, web)
    pipelines_pages.register(app, web)
    sql_pages.register(app, web)
    storage_pages.register(app, web)
    job_notebook_pages.register(app, web)
    users_pages.register(app, web)
    profile_pages.register(app, web)
    portfolio_pages.register(app, web)
    platform_routes.register(app, web)
    from jobrunner.tracking import router as tracking_router
    app.include_router(tracking_router)
    return app
