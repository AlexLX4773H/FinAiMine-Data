"""Review workspace-wide requests and enable instruments for ingestion.

One country at a time: ``?market=us`` is the US, for people who may see it. The badge counts both for them.
"""

import logging
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Set

from fastapi import Depends, FastAPI, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from starlette.concurrency import run_in_threadpool

from config.markets import IN
from config.store import ConfigError, StaleError
from jobrunner.auth import origin_allowed
from jobrunner.country import Country, countries_for, country, market_url
from jobrunner.pages import Web
from jobrunner.tracking import (
    BatchValidationError,
    EnabledSymbolProtectedError,
    MAX_BULK_SYMBOLS,
    SYMBOL_RE,
    classify_request_status,
    enable_requested_symbol,
    enable_requested_symbols,
    pending_requested_count,
    review_requested_symbols,
    workspace_requests,
)

logger = logging.getLogger(__name__)

_TYPE_LABELS = {"EQUITY": "Stock", "ETF": "ETF", "MUTUALFUND": "Mutual fund"}
_BULK_ACTIONS = {"enable", "reject", "hold"}
_STATUS_DISPLAY = {
    "pending": ("Pending", "pill", "0:Pending"),
    "on_hold": ("On hold", "pill pill-hold", "1:On hold"),
    "rejected": ("Rejected", "pill pill-off", "2:Rejected"),
    "enabled": ("Enabled", "pill pill-on", "3:Enabled"),
    "unavailable": ("Unavailable", "pill", "4:Unavailable"),
}
_SUMMARY_STATUS_ORDER = ("pending", "on_hold", "rejected", "enabled")


def _sort_time(iso: Optional[str]) -> str:
    if not iso:
        return ""
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_count(raw: str) -> int:
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return 0
    return value if 0 <= value <= MAX_BULK_SYMBOLS else 0


def _plural_symbols(count: int) -> str:
    return "1 symbol" if count == 1 else f"{count} symbols"


def _bulk_notice(bulk: str, count_raw: str, unchanged_raw: str) -> str:
    count = _parse_count(count_raw)
    unchanged = _parse_count(unchanged_raw)
    if bulk == "enabled":
        if count > 0:
            suffix = f" ({unchanged} already enabled)" if unchanged > 0 else ""
            return f"Enabled {_plural_symbols(count)} in the ingestion universe{suffix}."
        if unchanged > 0:
            verb = "was" if unchanged == 1 else "were"
            return f"{_plural_symbols(unchanged)} {verb} already enabled in the ingestion universe."
    elif bulk == "rejected":
        if count > 0:
            suffix = f" ({unchanged} already rejected)" if unchanged > 0 else ""
            return f"Marked {_plural_symbols(count)} as rejected{suffix}."
        if unchanged > 0:
            verb = "was" if unchanged == 1 else "were"
            return f"{_plural_symbols(unchanged)} {verb} already rejected."
    elif bulk == "on_hold":
        if count > 0:
            suffix = f" ({unchanged} already on hold)" if unchanged > 0 else ""
            return f"Put {_plural_symbols(count)} on hold{suffix}."
        if unchanged > 0:
            verb = "was" if unchanged == 1 else "were"
            return f"{_plural_symbols(unchanged)} {verb} already on hold."
    return ""


def _status_meta(row, configured: bool, configured_at: Optional[str], universe_available: bool) -> Dict[str, Optional[str]]:
    key = classify_request_status(
        row.review_status, configured=configured, universe_available=universe_available,
    )
    label, pill_class, sort_key = _STATUS_DISPLAY[key]
    if key == "unavailable":
        review_key = row.review_status if row.review_status in {"on_hold", "rejected"} else None
        review_label, review_pill_class = (
            (_STATUS_DISPLAY[review_key][0], _STATUS_DISPLAY[review_key][1])
            if review_key is not None
            else (None, None)
        )
        return {
            "key": key,
            "label": label,
            "pill_class": pill_class,
            "sort_key": sort_key,
            "timestamp": row.reviewed_at if review_key is not None else None,
            "review_label": review_label,
            "review_pill_class": review_pill_class,
        }
    timestamp = configured_at if key == "enabled" else (row.reviewed_at if key in {"on_hold", "rejected"} else None)
    return {
        "key": key,
        "label": label,
        "pill_class": pill_class,
        "sort_key": sort_key,
        "timestamp": timestamp,
        "review_label": None,
        "review_pill_class": None,
    }


_url = market_url
_countries_for = countries_for


def _pending(c: Country) -> int:
    try:
        return pending_requested_count(c.tracking, c.config_root)
    except Exception:
        logger.warning("Could not count pending tracking requests", exc_info=True)
        return 0


def _tracking_exists(c: Country) -> bool:
    path = getattr(c.tracking, "tracking_path", None)
    return bool(path and (Path(path) / "_delta_log").is_dir())


def register(app: FastAPI, web: Web) -> None:
    def page(
        c: Country,
        status_code: int = 200,
        *,
        problem: str = "",
        enabled: str = "",
        bulk: str = "",
        count: str = "",
        unchanged: str = "",
        selected_symbols: Optional[Set[str]] = None,
        submitted_codes: Optional[Mapping[str, str]] = None,
    ):
        request, market = c.request, c.market
        rows, statuses, fund_codes, universe_available = workspace_requests(c.tracking, c.config_root)
        notice = ""
        if universe_available and enabled in statuses and statuses[enabled][0]:
            notice = f"{enabled} is enabled in the ingestion universe."
        elif bulk:
            notice = _bulk_notice(bulk, count, unchanged)
        status_meta = {
            row.symbol: _status_meta(row, statuses[row.symbol][0], statuses[row.symbol][1], universe_available)
            for row in rows
        }
        status_counts: List[Dict[str, Any]] = []
        tracking_pending_count = 0
        if universe_available:
            counts = Counter(meta["key"] for meta in status_meta.values())
            tracking_pending_count = counts.get("pending", 0)
            status_counts = [
                {
                    "key": key,
                    "label": _STATUS_DISPLAY[key][0],
                    "pill_class": _STATUS_DISPLAY[key][1],
                    "count": counts[key],
                }
                for key in _SUMMARY_STATUS_ORDER
                if counts[key] > 0
            ]
        countries = [
            {
                "label": other.market.label,
                "href": market_url("/tracking-requests", other.market),
                "active": other.market == market,
                "pending": tracking_pending_count if other.market == market else _pending(other),
            }
            for other in countries_for(request, c.today)
        ]
        sql_table = "operations.tracking_requests" if market == IN else "us_operations.tracking_requests"
        sql_url = (
            "/sql?q=SELECT%20*%20FROM%20operations.tracking_requests%20ORDER%20BY%20requested_at%20DESC"
            if market == IN else (
                "/sql?q=SELECT%20*%20FROM%20us_operations.tracking_requests%20ORDER%20BY%20requested_at%20DESC"
                if _tracking_exists(c) else ""
            )
        )
        response = web.render(
            request, "tracking.html", status_code, active="/tracking-requests",
            rows=rows, statuses=statuses, status_meta=status_meta, status_counts=status_counts,
            tracking_pending_count=sum(item["pending"] for item in countries), type_labels=_TYPE_LABELS,
            fund_codes=fund_codes, universe_available=universe_available,
            problem=problem, notice=notice, sort_time=_sort_time,
            countries=countries if len(countries) > 1 else [], is_india=market == IN,
            market_query=market_url("", market), selected_symbols=selected_symbols or set(),
            submitted_codes=submitted_codes or {},
            config_universe_url=market_url("/config", market, tab="universe"),
            sql_tracking_url=sql_url, sql_tracking_table=sql_table,
        )
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/partials/tracking-pending", dependencies=web.need("reader"))
    def tracking_pending_partial(request: Request):
        count = sum(_pending(c) for c in countries_for(request, None))
        if count <= 0:
            response = HTMLResponse("")
        else:
            response = web.render(request, "partials/tracking_pending.html", tracking_pending_count=count)
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/tracking-requests", dependencies=[*web.need("reader"), Depends(country)])
    def tracking_page(
        enabled: str = "", bulk: str = "", count: str = "", unchanged: str = "", c: Country = Depends(country)
    ):
        return page(c, enabled=enabled, bulk=bulk, count=count, unchanged=unchanged)

    @app.post("/tracking-requests/bulk", dependencies=[*web.need("contributor", csrf=True), Depends(country)])
    async def bulk_action(request: Request, c: Country = Depends(country)):
        if not origin_allowed(request):
            raise HTTPException(status_code=403, detail="Origin not allowed.")
        form = await request.form()
        action = str(form.get("action", "")).strip().lower()
        submitted_codes = {
            k[len("scheme_code:"):]: str(v).strip()[:32]
            for k, v in form.items()
            if isinstance(k, str) and k.startswith("scheme_code:")
        }
        raw_symbols = [str(s).strip() for s in form.getlist("symbols")]
        # Delta and universe.json I/O can wait on locks, so keep it off the event loop.
        return await run_in_threadpool(apply_bulk, c, action, raw_symbols, submitted_codes)

    def apply_bulk(c: Country, action: str, raw_symbols: List[str], submitted_codes: Mapping[str, str]):
        seen: Set[str] = set()
        symbols = []
        invalid_symbol = False
        for sym in raw_symbols:
            if not SYMBOL_RE.fullmatch(sym):
                invalid_symbol = True
                break
            if sym not in seen:
                seen.add(sym)
                symbols.append(sym)
        if action not in _BULK_ACTIONS:
            return page(
                c, 400, problem="Unsupported bulk action.",
                selected_symbols=seen, submitted_codes=submitted_codes,
            )
        if invalid_symbol:
            return page(
                c, 400, problem="Invalid symbol in selection. No changes were made.",
                selected_symbols=seen, submitted_codes=submitted_codes,
            )
        if not symbols:
            return page(
                c, 400, problem="Select at least one tracking request.",
                selected_symbols=set(), submitted_codes=submitted_codes,
            )
        if len(symbols) > MAX_BULK_SYMBOLS:
            return page(
                c, 400, problem=f"Select at most {MAX_BULK_SYMBOLS} requests at a time. No changes were made.",
                selected_symbols=seen, submitted_codes=submitted_codes,
            )

        by_symbol = {row.symbol: row for row in c.tracking.list_requested_symbols()}
        missing = [sym for sym in symbols if sym not in by_symbol]
        if missing:
            return page(
                c, 404,
                problem=f"No tracking request found for: {', '.join(missing)}. No changes were made.",
                selected_symbols=seen - set(missing), submitted_codes=submitted_codes,
            )
        selected_rows = [by_symbol[sym] for sym in symbols]

        if action == "enable":
            try:
                changed, total = enable_requested_symbols(
                    c.tracking, c.config_root, selected_rows,
                    who=c.request.state.user.name, scheme_codes=submitted_codes,
                )
            except StaleError:
                return page(
                    c, 409,
                    problem="The universe changed while you were saving. Review and try again.",
                    selected_symbols=seen, submitted_codes=submitted_codes,
                )
            except BatchValidationError as exc:
                return page(
                    c, 400, problem=str(exc),
                    selected_symbols=seen, submitted_codes=submitted_codes,
                )
            except ConfigError as exc:
                return page(
                    c, 400, problem=str(exc),
                    selected_symbols=seen, submitted_codes=submitted_codes,
                )
            except (FileNotFoundError, UnicodeDecodeError):
                return page(
                    c, 409,
                    problem="The universe file is unavailable. Review the Universe tab in Config.",
                    selected_symbols=seen, submitted_codes=submitted_codes,
                )
            except OSError:
                logger.exception("Could not update the ingestion universe for bulk enable")
                return page(
                    c, 503,
                    problem="Could not update the universe. Review its current state and try again.",
                    selected_symbols=seen, submitted_codes=submitted_codes,
                )
            except ValueError as exc:
                return page(
                    c, 400, problem=str(exc),
                    selected_symbols=seen, submitted_codes=submitted_codes,
                )
            return RedirectResponse(
                market_url("/tracking-requests", c.market, bulk="enabled", count=changed, unchanged=total - changed),
                status_code=303,
            )

        target_status = "rejected" if action == "reject" else "on_hold"
        try:
            changed, total = review_requested_symbols(
                c.tracking, c.config_root, selected_rows, status=target_status,
            )
        except EnabledSymbolProtectedError as exc:
            return page(
                c, 409, problem=str(exc),
                selected_symbols=seen, submitted_codes=submitted_codes,
            )
        except (FileNotFoundError, UnicodeDecodeError, ConfigError):
            return page(
                c, 409,
                problem="The universe file is unavailable. Review the Universe tab in Config before updating request status.",
                selected_symbols=seen, submitted_codes=submitted_codes,
            )
        except OSError:
            logger.exception("Could not update tracking request review status (%s)", target_status)
            return page(
                c, 503,
                problem="Could not update request statuses. Review their current state and try again.",
                selected_symbols=seen, submitted_codes=submitted_codes,
            )
        except ValueError as exc:
            return page(
                c, 400, problem=str(exc),
                selected_symbols=seen, submitted_codes=submitted_codes,
            )
        return RedirectResponse(
            market_url("/tracking-requests", c.market, bulk=target_status, count=changed, unchanged=total - changed),
            status_code=303,
        )

    @app.post("/tracking-requests/{symbol}/enable",
              dependencies=[*web.need("contributor", csrf=True), Depends(country)])
    def enable(
        request: Request, symbol: str, scheme_code: str = Form("", max_length=32), c: Country = Depends(country)
    ):
        if not origin_allowed(request):
            raise HTTPException(status_code=403, detail="Origin not allowed.")
        rows = c.tracking.list_requested_symbols(symbol) if SYMBOL_RE.fullmatch(symbol) else []
        if not rows:
            raise HTTPException(status_code=404, detail="No tracking request for this symbol.")
        try:
            enable_requested_symbol(c.tracking, c.config_root, rows[0],
                                    who=request.state.user.name, scheme_code=scheme_code)
        except StaleError:
            return page(c, 409, problem="The universe changed while you were saving. Review and try again.")
        except ConfigError as exc:
            return page(c, 400, problem=str(exc))
        except (FileNotFoundError, UnicodeDecodeError):
            return page(c, 409, problem="The universe file is unavailable. Review the Universe tab in Config.")
        except OSError:
            logger.exception("Could not update the ingestion universe for %s", symbol)
            return page(c, 503, problem="Could not update the universe. Review its current state and try again.")
        except ValueError as exc:
            return page(c, 400, problem=str(exc))
        return RedirectResponse(market_url("/tracking-requests", c.market, enabled=symbol), status_code=303)
