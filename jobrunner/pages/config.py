"""
The Config page (NEW_PLAN_06 D8): the config files in a JSON editor, each source's run state, and the kept
versions of each file.

Reading and validating need reader. Saving and restoring need contributor (the trust level of editing
pipelines). Resetting run state needs writer: it queues the reset_state job, like running any job.
"""

import re
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.responses import RedirectResponse

from config import store
from config.markets import IN
from config.store import CONFIG_NAMES, ConfigError, KeyRange, StaleError
from etl.run_state import market_today, wanted_start
from jobrunner.jobs import validate_params
from jobrunner.pages import Web

TABS = [("universe", "Universe"), ("ingestion", "Ingestion"), ("scoring", "Scoring"), ("state", "Run state"),
        ("history", "History")]
SAVED_MSG = "Saved. Jobs use it from their next run."
RESTORED_MSG = "Restored. Jobs use it from their next run."
STALE_MSG = ("Not saved: this file changed since you opened it. Copy your edit, reload the page, "
             "and make it again.")
VALID_MSG = "Valid. Nothing was saved."
NOT_SAVED_MSG = "Not saved: {n} problem(s) below."
NOT_VALID_MSG = "Not valid: {n} problem(s) below. Nothing was saved."
NOT_RESTORED_MSG = "Not restored: that version doesn't pass today's checks ({n} problem(s) below)."
PICK_MSG = "Pick at least one key to reset."
QUEUED_MSG = "Queued the reset. The next run of that source fetches the picked keys from the configured start."
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

Errors = List[Dict[str, str]]


def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def _on(flag: bool) -> str:
    return "on" if flag else "off"


def _percent(weight: float, total: float) -> str:
    text = f"{weight / total * 100:.1f}".rstrip("0").rstrip(".")
    return f"{text}%"


def _weekdays_behind(last: date, today: date) -> int:
    """Weekdays after `last` up to and including `today` (holidays aren't known here, so they count)."""
    days = (today - last).days
    if days <= 0:
        return 0
    weeks, rest = divmod(days, 7)
    tail = sum(1 for i in range(1, rest + 1) if (last + timedelta(days=weeks * 7 + i)).weekday() < 5)
    return weeks * 5 + tail


def _state_keys(source: str) -> Dict[str, KeyRange]:
    try:
        return store.load_state(source, market=IN).keys
    except (ConfigError, OSError):
        return {}


def _universe_summary(u: store.Universe) -> Dict[str, Any]:
    prices, funds = _state_keys("prices"), _state_keys("mutual_funds")
    groups = [("stock", "stocks", u.stocks), ("index", "indices", u.indices), ("mutual fund", "mutual funds", u.mutual_funds)]
    counts = [(_plural(len(items), one, many), sum(1 for e in items if e.enabled)) for one, many, items in groups]
    rows = [("Stock", s.ticker, s.name, s.enabled, prices.get(s.ticker)) for s in u.stocks]
    rows += [("Index", i.ticker, i.name, i.enabled, prices.get(i.ticker)) for i in u.indices]
    rows += [("Fund", f.scheme_code, f.name, f.enabled, funds.get(f.scheme_code)) for f in u.mutual_funds]
    return {"counts": counts, "rows": rows}


def _ingestion_summary(i: store.Ingestion) -> List[Tuple[str, str]]:
    s = i.sources
    start = wanted_start(market_today(IN), i.backfill_years)
    return [
        ("Backfill", f"{_plural(i.backfill_years, 'year', 'years')} (from {start})"),
        ("Overlap", f"{_plural(i.overlap_days, 'day', 'days')} fetched again before each key's last loaded date"),
        ("Prices", _on(s.prices.enabled)),
        ("Intraday", f"{_on(s.intraday.enabled)} · live {_on(s.intraday.live)} · "
                     f"keep {_plural(s.intraday.retention_days, 'day', 'days')}"),
        ("Bhavcopy", f"{_on(s.bhavcopy.enabled)} · first run {s.bhavcopy.backfill_sessions} sessions · "
                     f"at most {s.bhavcopy.max_sessions_per_run} per run"),
        ("News", f"{_on(s.news.enabled)} · Google News RSS {_on(s.news.google_news_rss)} · "
                 f"last {_plural(s.news.lookback_days, 'day', 'days')}"),
        ("Fundamentals", _on(s.fundamentals.enabled)),
        ("Mutual funds", f"{_on(s.mutual_funds.enabled)} · NAV history {_on(s.mutual_funds.backfill_history)}"),
    ]


def _scoring_summary(sc: store.Scoring) -> Dict[str, Any]:
    profile = sc.profiles[sc.active_profile]
    total = sum(profile.weights.values())
    weights = [(factor, w, _percent(w, total)) for factor, w in profile.weights.items()]
    return {"active": sc.active_profile, "description": profile.description, "weights": weights,
            "others": [name for name in sc.profiles if name != sc.active_profile]}


SUMMARIES = {"universe": _universe_summary, "ingestion": _ingestion_summary, "scoring": _scoring_summary}


def _file_view(name: str, posted: Optional[Tuple[str, str]]) -> Dict[str, Any]:
    """The file as it is on disk (with its summary, or its problems), and the editor's text and ETag."""
    view: Dict[str, Any] = {"name": name, "summary": None, "file_errors": []}
    try:
        store.ensure_seeded(market=IN)  # a deleted file comes back from the defaults, as it would for a job
        text, tag = store.read_text(name, market=IN)
    except ConfigError as e:
        text, tag, view["file_errors"] = "", "", e.errors
    except OSError as e:
        text, tag = "", ""
        view["file_errors"] = [{"loc": "", "msg": f"could not read the file: {e.strerror or e}"}]
    if text:
        try:
            view["summary"] = SUMMARIES[name](store.validate_text(name, text, market=IN))
        except ConfigError as e:
            view["file_errors"] = e.errors
    view["text"], view["etag"] = posted if posted is not None else (text, tag)
    return view


def _state_view() -> List[Dict[str, Any]]:
    today = market_today(IN)
    out = []
    for source in store.state_sources(market=IN):
        entry: Dict[str, Any] = {"source": source, "windowed": source in store.windowed_sources(market=IN), "state": None,
                                 "error": None, "key_rows": []}
        try:
            if store.has_state(source, market=IN):
                state = store.load_state(source, market=IN)
                entry["state"] = state
                entry["key_rows"] = [(key, kr, _weekdays_behind(kr.last_date, today))
                                 for key, kr in sorted(state.keys.items())]
        except (ConfigError, OSError) as e:
            entry["error"] = str(e)
        out.append(entry)
    return out


def _history_view(version: Optional[Tuple[str, str]]) -> Dict[str, Any]:
    history = [(name, store.list_history(name, market=IN)) for name in CONFIG_NAMES]
    shown = None
    if version is not None:
        name, version_id = version
        entry = next((e for e in dict(history)[name] if e.version == version_id), None)
        shown = {"name": name, "version": version_id, "entry": entry, "text": store.read_history(name, version_id, market=IN)}
    return {"history": history, "shown": shown}


def _clean_text(text: str) -> str:
    """Browsers send a textarea's lines with CRLF; the files keep LF."""
    return text.replace("\r\n", "\n")


def register(app: FastAPI, web: Web) -> None:
    def page(request: Request, tab: str, status_code: int = 200, *, posted: Optional[Tuple[str, str]] = None,
             notice: Optional[str] = None, problem: Optional[str] = None, errors: Optional[Errors] = None,
             queued_run: Optional[str] = None, version: Optional[Tuple[str, str]] = None):
        context: Dict[str, Any] = {
            "active": "/config", "tab": tab, "tabs": TABS, "notice": notice, "problem": problem,
            "errors": errors or [], "queued_run": queued_run,
            "host_path": web.settings.host_config_dir or str(store.root(market=IN)),
        }
        if tab in CONFIG_NAMES:
            context["file"] = _file_view(tab, posted)
        elif tab == "state":
            context["sources"] = _state_view()
        else:
            context.update(_history_view(version))
        return web.render(request, "config.html", status_code, **context)

    def known_name(name: str) -> str:
        if name not in CONFIG_NAMES:
            raise HTTPException(status_code=404, detail="No such config file")
        return name

    @app.get("/config", dependencies=web.need("reader"))
    def config_page(request: Request, tab: str = "universe", saved: str = "", restored: str = "", queued: str = ""):
        tab = tab if tab in dict(TABS) else "universe"
        notice, queued_run = None, None
        if tab in CONFIG_NAMES and saved:
            notice = SAVED_MSG
        elif tab in CONFIG_NAMES and restored:
            notice = RESTORED_MSG
        elif tab == "state" and _RUN_ID_RE.match(queued):
            notice, queued_run = QUEUED_MSG, queued
        return page(request, tab, notice=notice, queued_run=queued_run)

    @app.post("/config/{name}/validate", dependencies=web.need("reader", csrf=True))
    def config_validate(request: Request, name: str, text: str = Form(""), etag: str = Form("")):
        known_name(name)
        text = _clean_text(text)
        try:
            store.validate_text(name, text, market=IN)
        except ConfigError as e:
            return page(request, name, posted=(text, etag), problem=NOT_VALID_MSG.format(n=len(e.errors)),
                        errors=e.errors)
        return page(request, name, posted=(text, etag), notice=VALID_MSG)

    @app.post("/config/{name}", dependencies=web.need("contributor", csrf=True))
    def config_save(request: Request, name: str, text: str = Form(""), etag: str = Form("")):
        known_name(name)
        text = _clean_text(text)
        try:
            store.save_text(name, text, if_match=etag, who=request.state.user.name, market=IN)
        except ConfigError as e:
            return page(request, name, 400, posted=(text, etag), problem=NOT_SAVED_MSG.format(n=len(e.errors)),
                        errors=e.errors)
        except StaleError:
            return page(request, name, 409, posted=(text, etag), problem=STALE_MSG)
        return RedirectResponse(f"/config?tab={name}&saved=1", status_code=303)

    @app.get("/config/{name}/history/{version}", dependencies=web.need("reader"))
    def config_version(request: Request, name: str, version: str):
        known_name(name)
        try:
            store.read_history(name, version, market=IN)
        except ValueError:
            raise HTTPException(status_code=404, detail="No such version") from None
        return page(request, "history", version=(name, version))

    @app.post("/config/{name}/restore/{version}", dependencies=web.need("contributor", csrf=True))
    def config_restore(request: Request, name: str, version: str):
        known_name(name)
        try:
            store.restore(name, version, who=request.state.user.name, market=IN)
        except ConfigError as e:  # before ValueError: ConfigError is one
            return page(request, "history", 400, problem=NOT_RESTORED_MSG.format(n=len(e.errors)), errors=e.errors)
        except StaleError:
            return page(request, "history", 409, problem=STALE_MSG.replace("Not saved", "Not restored"))
        except ValueError:
            raise HTTPException(status_code=404, detail="No such version") from None
        return RedirectResponse(f"/config?tab={name}&restored=1", status_code=303)

    @app.post("/config/state/{source}/reset", dependencies=web.need("writer", csrf=True))
    async def config_reset(request: Request, source: str):
        if source not in store.windowed_sources(market=IN):
            raise HTTPException(status_code=404, detail="No such source")
        form = await request.form()
        keys = [str(k).strip() for k in form.getlist("keys") if str(k).strip()]
        if not keys:
            return page(request, "state", 400, problem=PICK_MSG)
        try:
            params = validate_params("reset_state", {"source": source, "keys": ",".join(keys)})
        except ValueError as e:
            return page(request, "state", 400, problem=f"Not queued: {e}.")
        run_id = web.queue.enqueue("reset_state", params, "manual", started_by=request.state.user.name)
        return RedirectResponse(f"/config?tab=state&queued={run_id}", status_code=303)
