"""The wiki's page about user roles: what each can see and do, and how each is created.

The answers come from the rules the app itself uses (``CurrentUser.can``, ``sees_us``, ``sees_predictions``).
Each line also names routes that need its role; test_wiki_roles.py compares them with what the routes declare.
"""

from dataclasses import dataclass
from functools import partial
from typing import Callable

from jobrunner.config import Settings
from jobrunner.users import REQUESTABLE_ROLES, ROLE_LABELS, ROLES, CurrentUser, sees_predictions, sees_us

ROLES_ENTRY = "guide:user-roles"
ROLES_TITLE = "User roles: who can see and do what"
ROLES_SUMMARY = "The six kinds of account, compared, and how each one is created."
YES, NO = "Yes", "–"
# Readers read this too: it says what Reader+ adds, so they can ask for it. It is the only mention of the US they get.
US_LINE = "US stocks: pages, news, predictions, and US tables, runs and wiki pages"


@dataclass(frozen=True)
class Line:
    what: str
    role: str | None = None  # the lowest role that may; None: ``rule`` decides
    routes: tuple[tuple[str, str], ...] = ()
    rule: Callable[[CurrentUser, Settings], str] | None = None


def _predictions(user: CurrentUser, settings: Settings) -> str:
    return YES if sees_predictions(user, settings) else "Only if switched on"


def _us(user: CurrentUser, settings: Settings) -> str:
    return YES if sees_us(user) else NO


def _higher_role(user: CurrentUser, settings: Settings) -> str:
    return YES if any(not user.can(role) for role in REQUESTABLE_ROLES) else NO


SEES = (
    Line("Markets, stocks, funds and news of India", "viewer",
         (("GET", "/api/market/overview"), ("GET", "/api/stocks"), ("GET", "/api/funds"), ("GET", "/api/news"))),
    Line("Model predictions", rule=_predictions),
    Line(US_LINE, rule=_us),
    Line("Data workspace on the home network: tables, jobs, runs, schedules, config, notebooks, wiki", "reader",
         (("GET", "/tables"), ("GET", "/"), ("GET", "/runs"), ("GET", "/schedules"), ("GET", "/config"),
          ("GET", "/notebooks"), ("GET", "/wiki"))),
    Line("Data workspace over the internet, if that is set up", "contributor"),
    Line("Users page, with everyone's accounts", "admin", (("GET", "/users"),)),
)
DOES = (
    Line("Keep a watchlist and own portfolios (private to that account)", "viewer",
         (("PUT", "/api/me/state/{key:path}"), ("POST", "/api/me/portfolios"))),
    Line("Ask the dashboard's Assistant", "viewer"),
    Line("Ask for a stock or fund to be tracked", "viewer", (("POST", "/api/tracking/requests"),)),
    Line("Ask for a higher role on the Profile page", rule=_higher_role),
    Line("Run read-only SQL, and clear one's own query history", "reader",
         (("POST", "/sql/run"), ("POST", "/sql/history/clear"))),
    Line("Ask the Data workspace's Assistant", "reader", (("POST", "/api/assistant/ask"),)),
    Line("Run and cancel jobs, pipelines and notebooks", "writer",
         (("POST", "/jobs/{job_id}/run"), ("POST", "/runs/{run_id}/cancel"), ("POST", "/pipelines/{pipeline_id}/run"),
          ("POST", "/notebooks/run"), ("POST", "/schedules/{schedule_id}/run-now"))),
    Line("Reset where a source starts collecting again (Config, run state)", "writer",
         (("POST", "/config/state/{source}/reset"),)),
    Line("Change config, schedules and pipelines", "contributor",
         (("POST", "/config/{name}"), ("POST", "/schedules"), ("POST", "/pipelines"))),
    Line("Create and edit notebooks, and open JupyterLab (runs any code)", "contributor",
         (("POST", "/notebooks/new"), ("GET", "/notebooks/open"))),
    Line("Approve, reject or hold tracking requests", "contributor", (("POST", "/tracking-requests/bulk"),)),
    Line("Clear everyone's query history", "admin"),
    Line("Add, change, disable and delete accounts, decide role requests, make API tokens", "admin",
         (("POST", "/users"), ("POST", "/users/{username}/role"), ("POST", "/users/{username}/disable"),
          ("POST", "/users/{username}/delete"), ("POST", "/users/access-requests/{request_id}/approve"),
          ("POST", "/users/tokens"))),
)
_ASKED_OR_ADDED = "The admin adds it on the Users page, or the person asks for it on their Profile page and the admin approves."
CREATED = {
    "viewer": "The person signs up in the dashboard, if sign-up is switched on, or the admin adds it on the Users page.",
    "reader": _ASKED_OR_ADDED,
    "reader_plus": _ASKED_OR_ADDED,
    "writer": _ASKED_OR_ADDED,
    "contributor": _ASKED_OR_ADDED + " Only for people trusted like the admin: a Contributor can run code on the server.",
    "admin": "Set in the server's .env file. There is exactly one, and nobody can sign up for it or be given it.",
}


def _answer(line: Line, role: str, settings: Settings) -> str:
    user = CurrentUser(name=role, role=role, from_env=role == "admin", account_id=role)
    if line.rule is not None:
        return line.rule(user, settings)
    return YES if user.can(line.role) else NO


def _table(lines: tuple[Line, ...], first: str, settings: Settings) -> str:
    rows = [[first, *(ROLE_LABELS[role] for role in ROLES)], ["---", *(["---"] * len(ROLES))]]
    rows += [[line.what, *map(partial(_answer, line, settings=settings), ROLES)] for line in lines]
    return "\n".join("| " + " | ".join(row) + " |" for row in rows)


def roles_markdown(settings: Settings) -> str:
    created = "\n".join(f"| {ROLE_LABELS[role]} | {CREATED[role]} |" for role in ROLES)
    return "\n\n".join((
        "Each role has everything the one to its left has, and more. A change of role applies on the person's next click.",
        "## What each role sees", _table(SEES, "Sees", settings),
        "## What each role can do", _table(DOES, "Can do", settings),
        "## How each account is created", "| Role | How |\n| --- | --- |\n" + created,
        "**Reader and Reader+** can do the same things. The only difference is that Reader+ also sees the US, to look at only. "
        "The predictions of a Viewer are switched on for all Viewers together, with JOBRUNNER_VIEWER_PREDICTIONS.",
    ))


def roles_text(settings: Settings) -> str:
    """The same in sentences, for the wiki's search and for the Assistant, which reads entries as plain text."""
    parts = []
    for role in ROLES:
        sees, does = ([line.what for line in lines if _answer(line, role, settings) == YES] for lines in (SEES, DOES))
        parts.append(f"{ROLE_LABELS[role]} sees: {'; '.join(sees)}. Can: {'; '.join(does)}. How it is created: {CREATED[role]}")
    return " ".join(parts)
