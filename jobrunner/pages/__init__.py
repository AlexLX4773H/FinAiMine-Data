"""
Route modules for the workspace pages (NEW_PLAN_04). Each module has register(app, web).

`Web` carries what every page needs, so a feature's routes live in their own module instead of
inside create_app.
"""

from dataclasses import dataclass
from typing import Any, Callable, Optional

from fastapi.templating import Jinja2Templates

from jobrunner.config import Settings
from jobrunner.db import Db


@dataclass
class Web:
    settings: Settings
    db: Db
    queue: Any
    scheduler: Any
    render: Callable[..., Any]
    templates: Jinja2Templates
    sql_engine: Optional[Any] = None
