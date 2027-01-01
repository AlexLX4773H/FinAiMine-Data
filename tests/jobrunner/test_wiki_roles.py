"""The wiki's table of roles says what the app really allows."""

import dataclasses

import pytest

from jobrunner.users import ROLE_LABELS, ROLES
from jobrunner.wiki_roles import CREATED, DOES, ROLES_ENTRY, SEES, roles_markdown
from tests.jobrunner.test_web_roles import declared_roles


def rows(settings):
    lines = [line for line in roles_markdown(settings).splitlines() if line.startswith("| ")]
    return {cells[0]: cells[1:] for cells in ([c.strip() for c in line.strip("|").split("|")] for line in lines)}


def test_every_line_matches_the_role_its_routes_need(app):
    declared = declared_roles(app)
    for line in SEES + DOES:
        assert (line.role is None) != (line.rule is None), line.what
        for route in line.routes:
            assert declared[route] == line.role, (line.what, route)


def test_the_table_has_every_role(settings):
    table = rows(settings)
    assert table["Sees"] == table["Can do"] == [ROLE_LABELS[role] for role in ROLES]
    assert set(CREATED) == set(ROLES)


def test_reader_plus_differs_from_reader_only_by_the_us(settings):
    reader, plus = ROLES.index("reader"), ROLES.index("reader_plus")
    table = {what: cells for what, cells in rows(settings).items() if len(cells) == len(ROLES)}
    different = [what for what, cells in table.items() if cells[reader] != cells[plus]]
    assert [what[:9] for what in different if what not in ("Sees", "Can do")] == ["US stocks"]


def test_special_lines(settings):
    table = rows(settings)
    us = next(cells for what, cells in table.items() if what.startswith("US stocks"))
    assert us == ["–", "–", "Yes", "Yes", "Yes", "Yes"]
    assert table["Ask for a higher role on the Profile page"] == ["Yes", "Yes", "Yes", "Yes", "–", "–"]
    assert table["Model predictions"][0] == "Only if switched on"
    on = dataclasses.replace(settings, viewer_predictions=True)
    assert rows(on)["Model predictions"] == ["Yes"] * 6


@pytest.mark.parametrize("role", ROLES[1:])
def test_everyone_with_the_wiki_sees_the_page(client_as, role):
    client = client_as(role)
    page = client.get("/wiki", params={"entry": ROLES_ENTRY})
    assert page.status_code == 200
    assert page.text.count("<table") == 3 and "<th>Reader+</th>" in page.text.replace(' scope="col"', "")
    entry = next(e for e in client.get("/api/wiki").json()["entries"] if e["id"] == ROLES_ENTRY)
    assert entry["market"] == "both" and "Reader+ sees:" in entry["details"]


def test_search_finds_it(client_as):
    page = client_as("reader").get("/wiki", params={"q": "contributor jupyterlab role"})
    assert "User roles: who can see and do what" in page.text
