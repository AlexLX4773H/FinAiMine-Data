"""
Route modules for the workspace pages (NEW_PLAN_04). Each module has register(app, web).

`Web` carries what every page needs, so a feature's routes live in their own module instead of
inside create_app.
"""

from dataclasses import dataclass
from typing import Any, Callable, List, Optional

from fastapi import Request
from fastapi.templating import Jinja2Templates

from jobrunner.config import Settings
from jobrunner.country import account_now
from jobrunner.db import Db
from jobrunner.users import CurrentUser, Users
from jobrunner.workspace_view import WorkspaceView

MISMATCH_MSG = "The passwords don't match."


def parse_request_id(raw: str) -> Optional[int]:
    if not raw or not raw.isascii() or not raw.isdigit():
        return None
    value = int(raw)
    return value if value >= 1 else None


@dataclass
class Web:
    settings: Settings
    db: Db
    queue: Any
    scheduler: Any
    render: Callable[..., Any]
    templates: Jinja2Templates
    users: Users
    need: Callable[..., List[Any]]  # need(role, csrf=False, token=False): a route's dependencies (auth.make_need)
    sql_engine: Optional[Any] = None
    login_limiter: Optional[Any] = None
    signup_limiter: Optional[Any] = None

    def view(self, request: Request) -> WorkspaceView:
        """What this request's account may see; every list and item of a page comes from here.

        A write may have waited for its form, so its account is read again: call this after the form has arrived.
        """
        user = request.state.user if request.method in ("GET", "HEAD") else account_now(request)
        return self.view_of(user)

    def view_of(self, user: Optional[CurrentUser]) -> WorkspaceView:
        return WorkspaceView(user, self.db, self.settings, self.queue, self.sql_engine)
