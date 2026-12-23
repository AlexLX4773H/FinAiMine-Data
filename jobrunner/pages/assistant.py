"""Workspace-only front end and proxy for wiki answers from FinAiMine-AI."""

from typing import Annotated

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, StringConstraints

from jobrunner.auth import check_expected_user, origin_allowed
from jobrunner.pages import Web
from jobrunner.ui_session import EXPECTED_USER_HEADER, SESSION_SCOPE_HEADER, WORKSPACE_SESSION_COOKIE

QUESTION_LIMIT = 1200
OFFLINE = "The workspace assistant is temporarily unavailable. You can browse the wiki directly."


class AskIn(BaseModel):
    question: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=QUESTION_LIMIT)]


class Source(BaseModel):
    title: str
    kind: str
    href: str


class Answer(BaseModel):
    answer: str
    sources: list[Source]


def register(app: FastAPI, web: Web) -> None:
    @app.get("/workspace-assistant", dependencies=web.need("reader"))
    def assistant_page(request: Request):
        return web.render(request, "assistant.html", active="/workspace-assistant", question_limit=QUESTION_LIMIT)

    @app.post("/api/assistant/ask", dependencies=web.need("reader", csrf=True), response_model=Answer)
    async def assistant_ask(request: Request, response: Response, body: AskIn):
        if not origin_allowed(request):
            raise HTTPException(403, "Origin not allowed.")
        if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
            raise HTTPException(415, "Send JSON.")
        check_expected_user(request)
        cookie = request.cookies.get(WORKSPACE_SESSION_COOKIE)
        if not cookie:
            raise HTTPException(401, "Workspace sign-in required.")
        headers = {
            "Cookie": f"{WORKSPACE_SESSION_COOKIE}={cookie}",
            SESSION_SCOPE_HEADER: "workspace",
            EXPECTED_USER_HEADER: request.state.user.name,
        }
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(100.0, connect=4.0), follow_redirects=False, trust_env=False) as client:
                upstream = await client.post(
                    f"{web.settings.assistant_api_url}/api/workspace/assistant/ask",
                    json=body.model_dump(), headers=headers,
                )
            if upstream.status_code in (401, 403, 412, 429, 503):
                detail = upstream.json().get("detail")
                raise HTTPException(upstream.status_code, detail if isinstance(detail, str) else OFFLINE)
            upstream.raise_for_status()
            answer = Answer.model_validate_json(upstream.content)
        except (httpx.HTTPError, ValueError, AttributeError):
            raise HTTPException(503, OFFLINE) from None
        response.headers["Cache-Control"] = "private, no-store"
        return answer
