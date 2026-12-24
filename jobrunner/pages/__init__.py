"""
Route modules for the workspace pages (NEW_PLAN_04). Each module has register(app, web).

`Web` carries what every page needs, so a feature's routes live in their own module instead of
inside create_app.
"""

from dataclasses import dataclass
from typing import Any, Callable, List, Optional

from fastapi.templating import Jinja2Templates

from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.users import Users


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
