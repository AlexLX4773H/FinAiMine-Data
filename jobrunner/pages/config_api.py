"""
The config and run-state API for other apps (NEW_PLAN_06 D9).

Every route takes the session cookie (with X-CSRF-Token on writes) or an API token (Authorization: Bearer),
and checks the same roles as the Config page. Saves need the file's ETag in If-Match, so two editors never
overwrite each other unseen.
"""

import json
from datetime import datetime, timezone
from typing import Any, Dict, List

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from config import store
from config.markets import US, Market
from config.store import CONFIG_NAMES, MAX_BYTES, ConfigError, StaleError
from jobrunner.country import Country, country
from jobrunner.jobs import validate_params
from jobrunner.pages import Web


def _quoted(tag: str) -> str:
    return f'"{tag}"'


def _unquoted(header: str) -> str:
    """An If-Match value without its quotes or weak prefix."""
    value = header.strip()
    if value.startswith("W/"):
        value = value[2:]
    return value.strip('"')


def _problem(status: int, detail: str, **extra: Any) -> JSONResponse:
    return JSONResponse({"detail": detail, **extra}, status_code=status)


def _known(name: str) -> str:
    if name not in CONFIG_NAMES:
        raise HTTPException(status_code=404, detail="no such config file")
    return name


def _updated_at(name: str, market: Market) -> str:
    stamp = (store.root(market=market) / f"{name}.json").stat().st_mtime
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat(timespec="seconds")


def _state_json(source: str, market: Market) -> Dict[str, Any]:
    return store.load_state(source, market=market).model_dump(mode="json")


def register(app: FastAPI, web: Web) -> None:
    def api(role: str, write: bool = False) -> List[Any]:
        return [*web.need(role, csrf=write, token=True), Depends(country)]

    @app.get("/api/config", dependencies=api("reader"))
    def api_config_list(c: Country = Depends(country)):
        store.ensure_seeded(market=c.market)
        out = []
        for name in CONFIG_NAMES:
            text, tag = store.read_text(name, market=c.market)
            try:
                store.validate_text(name, text, market=c.market)
                valid = True
            except ConfigError:
                valid = False
            out.append({"name": name, "etag": tag, "updated_at": _updated_at(name, c.market), "valid": valid})
        return out

    @app.get("/api/config/{name}", dependencies=api("reader"))
    def api_config_get(name: str, c: Country = Depends(country)):
        _known(name)
        store.ensure_seeded(market=c.market)
        text, tag = store.read_text(name, market=c.market)
        try:
            store.validate_text(name, text, market=c.market)
        except ConfigError as e:  # still answered, with the ETag, so the caller can PUT a fix
            return JSONResponse({"detail": str(e), "errors": e.errors, "etag": tag}, status_code=422,
                                headers={"ETag": _quoted(tag)})
        return JSONResponse(json.loads(text), headers={"ETag": _quoted(tag)})

    @app.put("/api/config/{name}", dependencies=api("contributor", write=True))
    async def api_config_put(request: Request, name: str, c: Country = Depends(country)):
        _known(name)
        body = await request.body()
        if len(body) > MAX_BYTES:
            return _problem(413, f"the body is larger than {MAX_BYTES // 1024} KB")
        if_match = request.headers.get("If-Match")
        if not if_match:
            return _problem(428, "If-Match is required: send the ETag from GET /api/config/" + name)
        try:
            data = json.loads(body.decode("utf-8-sig"))
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            loc = f"line {e.lineno} column {e.colno}" if isinstance(e, json.JSONDecodeError) else ""
            return _problem(422, "the body isn't JSON", errors=[{"loc": loc, "msg": str(e)}])
        text = json.dumps(data, indent=2, ensure_ascii=False) + "\n"  # the file stays easy to read and edit
        try:
            tag = store.save_text(name, text, if_match=_unquoted(if_match), who=request.state.user.name, market=c.market)
        except ConfigError as e:
            return _problem(422, str(e), errors=e.errors)
        except StaleError as e:
            return _problem(412, str(e), etag=store.read_text(name, market=c.market)[1])
        return JSONResponse({"etag": tag}, headers={"ETag": _quoted(tag)})

    @app.get("/api/config/{name}/history", dependencies=api("reader"))
    def api_config_history(name: str, c: Country = Depends(country)):
        _known(name)
        return [{"version": e.version, "saved_at": e.saved_at, "who": e.who} for e in store.list_history(name, market=c.market)]

    @app.post("/api/config/{name}/restore/{version}", dependencies=api("contributor", write=True))
    def api_config_restore(request: Request, name: str, version: str, c: Country = Depends(country)):
        _known(name)
        try:
            tag = store.restore(name, version, who=request.state.user.name, market=c.market)
        except ConfigError as e:  # before ValueError: ConfigError is one
            return _problem(422, str(e), errors=e.errors)
        except StaleError as e:
            return _problem(412, str(e))
        except ValueError:
            raise HTTPException(status_code=404, detail="no such version") from None
        return JSONResponse({"etag": tag}, headers={"ETag": _quoted(tag)})

    @app.get("/api/state", dependencies=api("reader"))
    def api_state_all(c: Country = Depends(country)):
        out: Dict[str, Any] = {}
        for source in store.state_sources(market=c.market):
            try:
                state = _state_json(source, c.market)
                out[source] = {"last_success": state["last_success"], "last_attempt": state["last_attempt"]}
            except (ConfigError, OSError) as e:
                out[source] = {"last_success": None, "last_attempt": None, "error": str(e)}
        return out

    @app.get("/api/state/{source}", dependencies=api("reader"))
    def api_state_one(source: str, c: Country = Depends(country)):
        if source not in store.state_sources(market=c.market):
            raise HTTPException(status_code=404, detail="no such source")
        try:
            return _state_json(source, c.market)
        except ConfigError as e:
            return _problem(422, str(e), errors=e.errors)

    @app.post("/api/state/{source}/reset", dependencies=api("writer", write=True))
    async def api_state_reset(request: Request, source: str, c: Country = Depends(country)):
        if source not in store.windowed_sources(market=c.market):
            raise HTTPException(status_code=404, detail="no such source with loaded dates")
        try:
            body = await request.json()
        except ValueError:
            return _problem(422, 'the body must be JSON: {"keys": [...]}')
        keys = body.get("keys") if isinstance(body, dict) else None
        if not isinstance(keys, list) or not keys or not all(isinstance(k, str) and k.strip() for k in keys):
            msg = 'keys must be a non-empty list of tickers' if c.market == US else 'keys must be a non-empty list of tickers, scheme codes or "NSE"'
            return _problem(422, msg)
        job_id = "us_reset_state" if c.market == US else "reset_state"
        try:
            params = validate_params(job_id, {"source": source, "keys": ",".join(k.strip() for k in keys)})
        except ValueError as e:
            return _problem(422, str(e))
        if c.market == US:
            try:
                state_keys = store.load_state(source, market=US).keys
            except (ConfigError, OSError) as e:
                return _problem(422, str(e))
            missing = [k for k in params["keys"].split(",") if k not in state_keys]
            if missing:
                return _problem(422, f"not in US {source} run state: {', '.join(missing)}")
        run_id = web.queue.enqueue(job_id, params, "manual", started_by=request.state.user.name)
        return JSONResponse({"run_id": run_id}, status_code=202)
