import dataclasses
from html.parser import HTMLParser
from pathlib import Path
import re
import xml.etree.ElementTree as ET

import pytest

from config import settings as cfg
from jobrunner.wiki import (
    ALLOWED_WIKI_DIAGRAMS,
    KINDS,
    MODEL_PAGES,
    _read_model_markdown,
    render_wiki_markdown,
)
from models.context import SECTOR_COLS, SHAREHOLDING_COLS
from models.features import FEATURE_COLS
from models.horizons import HORIZONS
from models.registry import active_models

_SVG_NS = {"svg": "http://www.w3.org/2000/svg"}
_STATIC_WIKI_DIR = Path(cfg.__file__).resolve().parent.parent / "jobrunner" / "static" / "wiki"
_FIRST_COL_CODE = re.compile(r"^\|\s*`([^`]+)`\s*\|")
_HORIZON_ROW = re.compile(r"^\|\s*`([^`]+)`\s*\|\s*(\d+)\s*\|\s*(Yes|No)\s*\|$")
_WIKI_ENTRY_LINK = re.compile(r"/wiki\?entry=([a-z]+:[A-Za-z0-9_.:/-]+)")
_FIGURE_IMG = re.compile(r'<figure[^>]*><img src="([^"]+)" alt="([^"]*)"[^>]*></figure>')


@pytest.fixture
def settings(settings, tmp_path):
    root = tmp_path / "notebooks"
    root.mkdir()
    return dataclasses.replace(settings, notebooks_dir=root)


@pytest.fixture(autouse=True)
def isolated_warehouse(monkeypatch, tmp_path):
    monkeypatch.setattr(cfg, "TABLE_PATHS", {
        key: str(tmp_path / "warehouse" / key) for key in cfg.TABLE_PATHS
    })
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", {
        key: str(tmp_path / "warehouse" / key) for key in cfg.BACKUP_TABLE_PATHS
    })


def _catalog_entries(client):
    response = client.get("/api/wiki")
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "private, no-store"
    return response.json()["entries"]


def _table_rows_after_heading(markdown: str, heading: str) -> list[str]:
    idx = markdown.index(heading)
    lines = markdown[idx:].splitlines()
    rows: list[str] = []
    in_table = False
    for line in lines[1:]:
        stripped = line.strip()
        if stripped.startswith("|"):
            in_table = True
            rows.append(stripped)
        elif in_table:
            break
    return rows


def test_model_category_order_entries_and_api_shape(client_as):
    kind_keys = list(KINDS.keys())
    assert kind_keys[kind_keys.index("guide") + 1] == "model"
    assert KINDS["model"] == "Prediction models"

    client = client_as("reader")
    catalog = _catalog_entries(client)
    expected_ids = [f"model:{slug}" for slug, _, _ in MODEL_PAGES]
    guide_pos = next(i for i, e in enumerate(catalog) if e["id"] == "guide:warehouse")
    assert [e["id"] for e in catalog[guide_pos + 1:guide_pos + 1 + len(expected_ids)]] == expected_ids

    by_id = {e["id"]: e for e in catalog}
    for slug, _, _ in MODEL_PAGES:
        entry = by_id[f"model:{slug}"]
        assert entry["kind"] == "model"
        assert entry["details"] == ""
        assert "<figure" not in entry["text"]
        assert '<div class="table-scroll"' not in entry["text"]
        assert len(entry["text"]) < 32_768
        assert _read_model_markdown(slug) in entry["text"]

    explained_targets = [
        "table:gold_prediction_guesses",
        "table:gold_prediction_outcomes",
        "table:gold_prediction_backtests",
        "table:gold_predictions",
        "table:silver_shareholding",
        "table:silver_company_profile",
        "table:gold_stock_features",
        "job:train_models",
        "job:score_predictions",
    ]
    for target in explained_targets:
        labels = by_id[target]["links"]
        assert "Explained in" in labels
        assert any(link["id"].startswith("model:") for link in labels["Explained in"])

    for entry in catalog:
        for label in ("Primary producer", "Written by", "Downstream tables"):
            for link in entry["links"].get(label, []):
                assert not link["id"].startswith("model:")

    backtests_details = by_id["table:gold_prediction_backtests"]["details"]
    assert "gold_prediction_outcomes" in backtests_details
    assert "Live numbers come from the app's own backtest table" not in backtests_details


def test_model_pages_render_headings_tables_and_valid_svgs(client_as):
    client = client_as("reader")
    referenced_svgs: set[str] = set()

    for slug, _, _ in MODEL_PAGES:
        page = client.get("/wiki", params={"entry": f"model:{slug}"})
        assert page.status_code == 200
        assert '<div class="wiki-prose">' in page.text
        assert "<h3>" in page.text
        assert "<table>" in page.text
        assert '<div class="table-scroll">' in page.text

        figures = _FIGURE_IMG.findall(page.text)
        assert figures, f"model:{slug} rendered no figures"
        for src, alt in figures:
            assert src.startswith("/static/wiki/")
            assert alt.strip(), f"empty alt text on {src}"
            name = src.removeprefix("/static/wiki/")
            assert name in ALLOWED_WIKI_DIAGRAMS
            referenced_svgs.add(name)

            svg_path = _STATIC_WIKI_DIR / name
            assert svg_path.is_file(), f"missing SVG {svg_path}"
            raw = svg_path.read_text(encoding="utf-8")
            lowered = raw.lower()
            for forbidden in ("<script", "<style", "style=", "<foreignobject", "href=", "url("):
                assert forbidden not in lowered, f"{forbidden} found in {name}"
            root = ET.fromstring(raw)
            view_box = [float(v) for v in root.attrib["viewBox"].split()]
            assert view_box[2] <= 560, f"viewBox too wide in {name}"
            titles = root.findall("svg:title", _SVG_NS)
            assert titles and (titles[0].text or "").strip(), f"missing title in {name}"
            for text_el in root.findall(".//svg:text", _SVG_NS):
                assert float(text_el.attrib["font-size"]) >= 15, f"small font in {name}"

            svg_resp = client.get(src)
            assert svg_resp.status_code == 200

    assert referenced_svgs == ALLOWED_WIKI_DIAGRAMS


def test_wiki_search_finds_sector_page_and_links_resolve(client_as):
    client = client_as("reader")
    search_resp = client.get("/wiki", params={"q": "secrel_21"})
    assert search_resp.status_code == 200
    assert "Sector peers model (sector-gb)" in search_resp.text

    valid_ids = {e["id"] for e in _catalog_entries(client)}
    for slug, _, _ in MODEL_PAGES:
        md = _read_model_markdown(slug)
        for target in _WIKI_ENTRY_LINK.findall(md):
            assert target in valid_ids, f"broken link {target} in {slug}.md"


def test_wiki_markdown_sanitiser_blocks_unsafe_html_and_images():
    class _AuditParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__()
            self.tags: list[tuple[str, dict[str, str | None]]] = []

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            self.tags.append((tag.lower(), {k.lower(): v for k, v in attrs}))

    adversarial = "\n\n".join([
        "Safe paragraph.",
        "<script>alert(1)</script>",
        '<p onclick="alert(2)">Click</p>',
        '<a href="javascript:alert(3)" onmouseover="x()">Bad link</a>',
        "[Bad md link](javascript:alert(4))",
        '<img src="/static/wiki/overview-flow.svg" onerror="alert(5)">',
        "![Outside](../../static/wiki/not-shipped.svg)",
        "![Remote](https://example.com/evil.svg)",
        '![Quoted " onerror="alert(6)](../../static/wiki/overview-flow.svg)',
        "```md\n![Inside fence](../../static/wiki/overview-flow.svg)\n```",
    ])
    rendered = str(render_wiki_markdown(adversarial))
    assert "alert(1)" not in rendered
    assert "alert(5)" not in rendered
    assert "not-shipped.svg" not in rendered
    assert "example.com" not in rendered

    parser = _AuditParser()
    parser.feed(rendered)
    for tag, attrs in parser.tags:
        assert tag not in {"script", "style", "iframe", "foreignobject"}
        for name, val in attrs.items():
            assert not name.startswith("on"), f"event handler attribute {name} survived on <{tag}>"
            if name == "href" and val:
                assert not val.strip().lower().startswith("javascript:")

    imgs = [(attrs.get("src"), attrs.get("alt")) for tag, attrs in parser.tags if tag == "img"]
    assert imgs == [("/static/wiki/overview-flow.svg", 'Quoted " onerror="alert(6)')]
    assert len(_FIGURE_IMG.findall(rendered)) == 1


def test_model_wiki_tables_match_code_definitions():
    inputs_rows = _table_rows_after_heading(_read_model_markdown("inputs"), "### All twenty shared inputs")
    inputs_cols = {m.group(1) for row in inputs_rows if (m := _FIRST_COL_CODE.match(row))}
    assert inputs_cols == set(FEATURE_COLS)

    stock_rows = _table_rows_after_heading(_read_model_markdown("stock-gb"), "### The nine shareholding inputs")
    stock_cols = {m.group(1) for row in stock_rows if (m := _FIRST_COL_CODE.match(row))}
    assert stock_cols == set(SHAREHOLDING_COLS)

    sector_rows = _table_rows_after_heading(_read_model_markdown("sector-gb"), "### The fourteen peer inputs")
    sector_cols = {m.group(1) for row in sector_rows if (m := _FIRST_COL_CODE.match(row))}
    assert sector_cols == set(SECTOR_COLS)

    horizon_rows = _table_rows_after_heading(_read_model_markdown("overview"), "### The eight horizons")
    parsed_horizons = [
        (m.group(1), int(m.group(2)), m.group(3) == "Yes")
        for row in horizon_rows
        if (m := _HORIZON_ROW.match(row))
    ]
    assert parsed_horizons == [(h.id, h.sessions, h.experimental) for h in HORIZONS]

    all_pages = {slug: _read_model_markdown(slug) for slug, _, _ in MODEL_PAGES}
    for info in active_models():
        assert info.id in all_pages, f"missing wiki page for active model {info.id}"
        page_text = all_pages[info.id]
        assert info.id in page_text
        assert info.version in page_text
