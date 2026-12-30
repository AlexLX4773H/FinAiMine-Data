"""
The Config page (NEW_PLAN_06 D8): the config files in a JSON editor, each source's run state, and the kept
versions of each file.

Reading and validating need reader. Saving and restoring need contributor (the trust level of editing
pipelines). Resetting run state needs writer: it queues the reset_state job, like running any job.
"""

import re
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from fastapi import Depends, FastAPI, Form, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import RedirectResponse

from config import store
from config.markets import IN, US, Market
from config.store import CONFIG_NAMES, ConfigError, KeyRange, StaleError
from etl.run_state import wanted_start
from jobrunner.country import Country, countries_for, country, market_url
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


def _state_keys(source: str, market: Market) -> Dict[str, KeyRange]:
    try:
        return store.load_state(source, market=market).keys
    except (ConfigError, OSError):
        return {}


def _universe_summary(u: store.Universe | store.USUniverse, market: Market, today: date) -> Dict[str, Any]:
    prices = _state_keys("prices", market)
    if market == US:
        groups = [("stock", "stocks", u.stocks), ("index", "indices", u.indices)]
        counts = [(_plural(len(items), one, many), sum(1 for e in items if e.enabled)) for one, many, items in groups]
        rows = [("Stock", s.ticker, s.name, s.enabled, prices.get(s.ticker)) for s in u.stocks]
        rows += [("Index", i.ticker, i.name, i.enabled, prices.get(i.ticker)) for i in u.indices]
        return {"counts": counts, "rows": rows}
    funds = _state_keys("mutual_funds", market)
    groups = [("stock", "stocks", u.stocks), ("index", "indices", u.indices), ("mutual fund", "mutual funds", u.mutual_funds)]
    counts = [(_plural(len(items), one, many), sum(1 for e in items if e.enabled)) for one, many, items in groups]
    rows = [("Stock", s.ticker, s.name, s.enabled, prices.get(s.ticker)) for s in u.stocks]
    rows += [("Index", i.ticker, i.name, i.enabled, prices.get(i.ticker)) for i in u.indices]
    rows += [("Fund", f.scheme_code, f.name, f.enabled, funds.get(f.scheme_code)) for f in u.mutual_funds]
    return {"counts": counts, "rows": rows}


def _ingestion_summary(i: store.Ingestion | store.USIngestion, market: Market, today: date) -> List[Tuple[str, str]]:
    s = i.sources
    start = wanted_start(today, i.backfill_years)
    if market == US:
        return [
            ("Backfill", f"{_plural(i.backfill_years, 'year', 'years')} (from {start})"),
            ("Overlap", f"{_plural(i.overlap_days, 'day', 'days')} fetched again before each key's last loaded date"),
            ("Prices", _on(s.prices.enabled)),
            ("Intraday", f"{_on(s.intraday.enabled)} · live {_on(s.intraday.live)} · "
                         f"keep {_plural(s.intraday.retention_days, 'day', 'days')}"),
            ("News", f"{_on(s.news.enabled)} · Google News RSS {_on(s.news.google_news_rss)} · "
                     f"last {_plural(s.news.lookback_days, 'day', 'days')}"),
            ("Fundamentals", f"{_on(s.fundamentals.enabled)} · also fills company profiles and ownership"),
            ("SEC filings", _on(s.sec_filings.enabled)),
            ("Logos", _on(s.logos.enabled)),
        ]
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


def _scoring_summary(sc: store.Scoring, market: Market, today: date) -> Dict[str, Any]:
    profile = sc.profiles[sc.active_profile]
    total = sum(profile.weights.values())
    weights = [(factor, w, _percent(w, total)) for factor, w in profile.weights.items()]
    return {"active": sc.active_profile, "description": profile.description, "weights": weights,
            "others": [name for name in sc.profiles if name != sc.active_profile]}


SUMMARIES = {"universe": _universe_summary, "ingestion": _ingestion_summary, "scoring": _scoring_summary}


def _host_path(base: str, market: Market) -> str:
    if not base:
        return str(store.root(market=market))
    if not market.config_subdir:
        return base
    sep = "\\" if "\\" in base and "/" not in base else "/"
    return f"{base.rstrip('/\\')}{sep}{market.config_subdir}"


def _file_view(name: str, posted: Optional[Tuple[str, str]], market: Market, today: date) -> Dict[str, Any]:
    """The file as it is on disk (with its summary, or its problems), and the editor's text and ETag."""
    view: Dict[str, Any] = {"name": name, "summary": None, "file_errors": []}
    try:
        store.ensure_seeded(market=market)  # a deleted file comes back from the defaults, as it would for a job
        text, tag = store.read_text(name, market=market)
    except ConfigError as e:
        text, tag, view["file_errors"] = "", "", e.errors
    except OSError as e:
        text, tag = "", ""
        view["file_errors"] = [{"loc": "", "msg": f"could not read the file: {e.strerror or e}"}]
    if text:
        try:
            view["summary"] = SUMMARIES[name](store.validate_text(name, text, market=market), market, today)
        except ConfigError as e:
            view["file_errors"] = e.errors
    view["text"], view["etag"] = posted if posted is not None else (text, tag)
    return view


def _state_view(market: Market, today: date) -> List[Dict[str, Any]]:
    out = []
    for source in store.state_sources(market=market):
        entry: Dict[str, Any] = {"source": source, "windowed": source in store.windowed_sources(market=market), "state": None,
                                 "error": None, "key_rows": []}
        try:
            if store.has_state(source, market=market):
                state = store.load_state(source, market=market)
                entry["state"] = state
                entry["key_rows"] = [(key, kr, _weekdays_behind(kr.last_date, today))
                                 for key, kr in sorted(state.keys.items())]
        except (ConfigError, OSError) as e:
            entry["error"] = str(e)
        out.append(entry)
    return out


def _history_view(version: Optional[Tuple[str, str]], market: Market) -> Dict[str, Any]:
    history = [(name, store.list_history(name, market=market)) for name in CONFIG_NAMES]
    shown = None
    if version is not None:
        name, version_id = version
        entry = next((e for e in dict(history)[name] if e.version == version_id), None)
        shown = {"name": name, "version": version_id, "entry": entry, "text": store.read_history(name, version_id, market=market)}
    return {"history": history, "shown": shown}


def _clean_text(text: str) -> str:
    """Browsers send a textarea's lines with CRLF; the files keep LF."""
    return text.replace("\r\n", "\n")


def reset_request(source: str, keys: List[str], market: Market) -> Tuple[str, Dict[str, str]]:
    """The reset job of this country and its parameters. ValueError or OSError when it can't be queued."""
    job_id = "us_reset_state" if market == US else "reset_state"
    params = validate_params(job_id, {"source": source, "keys": ",".join(keys)})
    if market == US:
        loaded = store.load_state(source, market=US).keys
        missing = [key for key in params["keys"].split(",") if key not in loaded]
        if missing:
            raise ValueError(f"not in US {source} run state: {', '.join(missing)}")
    return job_id, params


def register(app: FastAPI, web: Web) -> None:
    def page(c: Country, tab: str, status_code: int = 200, *, posted: Optional[Tuple[str, str]] = None,
             notice: Optional[str] = None, problem: Optional[str] = None, errors: Optional[Errors] = None,
             queued_run: Optional[str] = None, version: Optional[Tuple[str, str]] = None):
        request, market = c.request, c.market
        countries = [
            {
                "label": other.market.label,
                "href": market_url("/config", other.market, **({} if tab == "universe" else {"tab": tab})),
                "active": other.market == market,
            }
            for other in countries_for(request, c.today)
        ]
        tabs = [(id, label, market_url("/config", market, tab=id)) for id, label in TABS]
        context: Dict[str, Any] = {
            "active": "/config", "tab": tab, "tabs": tabs, "notice": notice, "problem": problem,
            "errors": errors or [], "queued_run": queued_run,
            "host_path": _host_path(web.settings.host_config_dir, market),
            "countries": countries if len(countries) > 1 else [],
            "is_india": market == IN,
            "market_query": market_url("", market),
            "history_back_url": market_url("/config", market, tab="history"),
            "rebuild_job_title": "Rebuild run state from tables" if market == IN else "US rebuild run state from tables",
        }
        if tab in CONFIG_NAMES:
            context["file"] = _file_view(tab, posted, market, c.today)
        elif tab == "state":
            context["sources"] = _state_view(market, c.today)
        else:
            context.update(_history_view(version, market))
        return web.render(request, "config.html", status_code, **context)

    def known_name(name: str) -> str:
        if name not in CONFIG_NAMES:
            raise HTTPException(status_code=404, detail="No such config file")
        return name

    @app.get("/config", dependencies=[*web.need("reader"), Depends(country)])
    def config_page(tab: str = "universe", saved: str = "", restored: str = "", queued: str = "",
                    c: Country = Depends(country)):
        tab = tab if tab in dict(TABS) else "universe"
        notice, queued_run = None, None
        if tab in CONFIG_NAMES and saved:
            notice = SAVED_MSG
        elif tab in CONFIG_NAMES and restored:
            notice = RESTORED_MSG
        elif tab == "state" and _RUN_ID_RE.match(queued):
            notice, queued_run = QUEUED_MSG, queued
        return page(c, tab, notice=notice, queued_run=queued_run)

    @app.post("/config/{name}/validate", dependencies=[*web.need("reader", csrf=True), Depends(country)])
    def config_validate(name: str, text: str = Form(""), etag: str = Form(""), c: Country = Depends(country)):
        known_name(name)
        text = _clean_text(text)
        try:
            store.validate_text(name, text, market=c.market)
        except ConfigError as e:
            return page(c, name, posted=(text, etag), problem=NOT_VALID_MSG.format(n=len(e.errors)),
                        errors=e.errors)
        return page(c, name, posted=(text, etag), notice=VALID_MSG)

    @app.post("/config/{name}", dependencies=[*web.need("contributor", csrf=True), Depends(country)])
    def config_save(name: str, text: str = Form(""), etag: str = Form(""), c: Country = Depends(country)):
        known_name(name)
        text = _clean_text(text)
        try:
            store.save_text(name, text, if_match=etag, who=c.request.state.user.name, market=c.market)
        except ConfigError as e:
            return page(c, name, 400, posted=(text, etag), problem=NOT_SAVED_MSG.format(n=len(e.errors)),
                        errors=e.errors)
        except StaleError:
            return page(c, name, 409, posted=(text, etag), problem=STALE_MSG)
        return RedirectResponse(market_url("/config", c.market, tab=name, saved=1), status_code=303)

    @app.get("/config/{name}/history/{version}", dependencies=[*web.need("reader"), Depends(country)])
    def config_version(name: str, version: str, c: Country = Depends(country)):
        known_name(name)
        try:
            store.read_history(name, version, market=c.market)
        except ValueError:
            raise HTTPException(status_code=404, detail="No such version") from None
        return page(c, "history", version=(name, version))

    @app.post("/config/{name}/restore/{version}", dependencies=[*web.need("contributor", csrf=True), Depends(country)])
    def config_restore(name: str, version: str, c: Country = Depends(country)):
        known_name(name)
        try:
            store.restore(name, version, who=c.request.state.user.name, market=c.market)
        except ConfigError as e:  # before ValueError: ConfigError is one
            return page(c, "history", 400, problem=NOT_RESTORED_MSG.format(n=len(e.errors)), errors=e.errors)
        except StaleError:
            return page(c, "history", 409, problem=STALE_MSG.replace("Not saved", "Not restored"))
        except ValueError:
            raise HTTPException(status_code=404, detail="No such version") from None
        return RedirectResponse(market_url("/config", c.market, tab=name, restored=1), status_code=303)

    @app.post("/config/state/{source}/reset", dependencies=[*web.need("writer", csrf=True), Depends(country)])
    async def config_reset(request: Request, source: str, c: Country = Depends(country)):
        if source not in store.windowed_sources(market=c.market):
            raise HTTPException(status_code=404, detail="No such source")
        form = await request.form()
        keys = [str(k).strip() for k in form.getlist("keys") if str(k).strip()]
        if not keys:
            return page(c, "state", 400, problem=PICK_MSG)
        try:
            job_id, params = reset_request(source, keys, c.market)
        except (ValueError, OSError) as e:
            return page(c, "state", 400, problem=f"Not queued: {e}.")
        await run_in_threadpool(c.check_access_again)  # the form may have arrived slowly
        run_id = web.queue.enqueue(job_id, params, "manual", started_by=request.state.user.name)
        return RedirectResponse(market_url("/config", c.market, tab="state", queued=run_id), status_code=303)
