"""Review workspace-wide requests and enable instruments for ingestion."""

import logging
from urllib.parse import urlencode

from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.responses import RedirectResponse

from config.store import ConfigError, StaleError
from jobrunner.auth import origin_allowed
from jobrunner.pages import Web
from jobrunner.tracking import SYMBOL_RE, config_root, enable_requested_symbol, workspace_requests

logger = logging.getLogger(__name__)


def register(app: FastAPI, web: Web) -> None:
    def page(request: Request, status_code: int = 200, *, problem: str = "", enabled: str = ""):
        rows, statuses, fund_codes, universe_available = workspace_requests(web.db, config_root(request))
        notice = ""
        if universe_available and enabled in statuses and statuses[enabled][0]:
            notice = f"{enabled} is enabled in the ingestion universe."
        response = web.render(
            request, "tracking.html", status_code, active="/tracking-requests",
            rows=rows, statuses=statuses, fund_codes=fund_codes, universe_available=universe_available,
            problem=problem, notice=notice,
        )
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/tracking-requests", dependencies=web.need("reader"))
    def tracking_page(request: Request, enabled: str = ""):
        return page(request, enabled=enabled)

    @app.post("/tracking-requests/{symbol}/enable", dependencies=web.need("contributor", csrf=True))
    def enable(request: Request, symbol: str, scheme_code: str = Form("", max_length=32)):
        if not origin_allowed(request):
            raise HTTPException(status_code=403, detail="Origin not allowed.")
        rows = web.db.list_requested_symbols(symbol) if SYMBOL_RE.fullmatch(symbol) else []
        if not rows:
            raise HTTPException(status_code=404, detail="No tracking request for this symbol.")
        try:
            enable_requested_symbol(web.db, config_root(request), rows[0],
                                    who=request.state.user.name, scheme_code=scheme_code)
        except StaleError:
            return page(request, 409, problem="The universe changed while you were saving. Review and try again.")
        except ConfigError as exc:
            return page(request, 400, problem=str(exc))
        except (FileNotFoundError, UnicodeDecodeError):
            return page(request, 409, problem="The universe file is unavailable. Review the Universe tab in Config.")
        except OSError:
            logger.exception("Could not update the ingestion universe for %s", symbol)
            return page(request, 503, problem="Could not update the universe. Review its current state and try again.")
        except ValueError as exc:
            return page(request, 400, problem=str(exc))
        return RedirectResponse("/tracking-requests?" + urlencode({"enabled": symbol}), status_code=303)
