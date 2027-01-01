"""Tests for Task C: static_url cache busting, search bar markup, accessibility, and removals."""

import hashlib
import os
import re
from pathlib import Path

import pandas as pd
import pytest
from deltalake import write_deltalake

import config.settings as cfg
from config.markets import IN
from jobrunner import main as jr_main
from jobrunner.db import utc_now_iso

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATES_DIR = REPO_ROOT / "jobrunner" / "templates"
STATIC_DIR = REPO_ROOT / "jobrunner" / "static"

_RAW_STATIC_RE = re.compile(r"""(?:src|href)\s*=\s*["'][^"']*/static/""")
_INLINE_STYLE_ATTR_RE = re.compile(r"""\sstyle\s*=""", re.IGNORECASE)


def test_every_template_uses_static_url_for_static_assets():
    offenders = []
    for path in sorted(TEMPLATES_DIR.rglob("*.html")):
        text = path.read_text(encoding="utf-8")
        for line_no, line in enumerate(text.splitlines(), start=1):
            if _RAW_STATIC_RE.search(line):
                offenders.append(f"{path.relative_to(REPO_ROOT)}:{line_no}: {line.strip()}")
    assert not offenders, "Templates must use static_url(...) instead of hard-coded /static/ paths:\n" + "\n".join(offenders)


def test_static_url_hashes_content_updates_and_rejects_traversal(tmp_path, monkeypatch):
    fake_static = tmp_path / "static"
    fake_static.mkdir()
    asset = fake_static / "demo.js"
    asset.write_bytes(b"console.log(1);\n")

    monkeypatch.setattr(jr_main, "_STATIC_DIR", fake_static)
    monkeypatch.setattr(jr_main, "_STATIC_HASH_CACHE", {})

    first_digest = hashlib.sha256(b"console.log(1);\n").hexdigest()[:12]
    assert jr_main.static_url("demo.js") == f"/static/demo.js?v={first_digest}"
    assert jr_main.static_url("/demo.js") == f"/static/demo.js?v={first_digest}"

    # Change content and bump mtime so the hash changes immediately.
    new_bytes = b"console.log(2222);\n"
    asset.write_bytes(new_bytes)
    st = asset.stat()
    os.utime(asset, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    second_digest = hashlib.sha256(new_bytes).hexdigest()[:12]
    assert second_digest != first_digest
    assert jr_main.static_url("demo.js") == f"/static/demo.js?v={second_digest}"

    with pytest.raises(ValueError):
        jr_main.static_url("../secret.txt")
    with pytest.raises(ValueError):
        jr_main.static_url("sub/../../main.py")


def test_rendered_pages_serve_hashed_static_urls_and_icons(logged_in, db, settings):
    settings.notebooks_dir.mkdir(parents=True, exist_ok=True)
    now_iso = utc_now_iso()
    db.tracking(IN).upsert_tracking_request(
        "admin", "TCS.NS", "Tata Consultancy Services", "NSE", "EQUITY",
        now_iso, False, None, now_iso, from_env=True,
    )
    for url in ("/", "/tracking-requests", "/wiki", "/workspace-assistant"):
        html = logged_in.get(url).text
        raw_hits = re.findall(r"""(?:src|href)=["'](/static/[^"']+)["']""", html)
        assert raw_hits, url
        for ref in raw_hits:
            if ref.startswith("/static/wiki/"):
                continue  # rendered in Python by jobrunner/wiki.py
            assert re.fullmatch(r"/static/[a-zA-Z0-9._/-]+\?v=[0-9a-f]{12}", ref), f"{url}: unhashed {ref}"

    assert (STATIC_DIR / "search.svg").is_file()
    assert (STATIC_DIR / "clear.svg").is_file()
    assert logged_in.get("/static/search.svg").status_code == 200
    assert logged_in.get("/static/clear.svg").status_code == 200


def test_search_bar_markup_and_accessibility_on_all_target_pages(logged_in, db, settings):
    settings.notebooks_dir.mkdir(parents=True, exist_ok=True)
    now_iso = utc_now_iso()
    db.tracking(IN).upsert_tracking_request(
        "admin", "TCS.NS", "Tata Consultancy Services", "NSE", "EQUITY",
        now_iso, False, None, now_iso, from_env=True,
    )
    client_pages = [
        ("/users", "users", "users"),
        ("/schedules", "schedules", "schedules"),
        ("/", "jobs", "jobs"),
        ("/pipelines", "pipelines", "pipelines"),
        ("/tracking-requests", "tracking", "requests"),
        ("/tables", "tables", "tables"),
        ("/notebooks", "notebooks", "notebooks"),
        ("/storage/notebooks", "storage", "items"),
        ("/config?tab=state", "config-state", "entries"),
    ]
    for url, group, empty_noun in client_pages:
        body = logged_in.get(url).text
        assert f'data-search-for="{group}"' in body, url
        assert f'for="search-{group}"' in body, url
        assert f'id="search-{group}" type="search"' in body, url
        assert 'class="search-control"' in body, url
        assert 'class="search-icon"' in body and 'aria-hidden="true"' in body, url
        assert 'aria-label="Clear search"' in body and "data-search-clear" in body, url
        assert 'role="status" aria-live="polite" data-search-count' in body, url
        assert f'data-filter-list="{group}"' in body, url
        assert not _INLINE_STYLE_ATTR_RE.search(body), f"{url}: inline style attribute found"
        if group == "users":
            assert 'data-search-empty-noun="users"' in body, url
        if group != "config-state":
            assert "data-filter-card" in body, url
        else:
            assert 'data-filter-empty-for="config-state"' in body, url

    # Runs keeps server-side search with the shared control, clear button, and auto-submit hook.
    runs_body = logged_in.get("/runs").text
    assert "data-runs-search-form" in runs_body
    assert 'for="search-runs"' in runs_body
    assert 'id="search-runs" type="search" name="q"' in runs_body
    assert "data-runs-search-input" in runs_body
    assert 'aria-label="Clear search"' in runs_body and "data-runs-search-clear" in runs_body
    assert 'class="search-icon"' in runs_body
    assert 'id="runs-refresh"' in runs_body
    assert "data-search-for=" not in runs_body
    assert "data-filter-list=" not in runs_body


def test_warehouse_files_and_sql_editor_have_no_search_bar(logged_in, monkeypatch, tmp_path):
    prices = tmp_path / "wh" / "bronze" / "prices"
    write_deltalake(str(prices), pd.DataFrame({"ticker": ["TCS.NS"], "close": [4000.0]}))
    monkeypatch.setattr(cfg, "DELTA_WAREHOUSE_PATH", tmp_path / "wh")
    monkeypatch.setattr(cfg, "TABLE_PATHS", {"bronze_prices": str(prices)})
    monkeypatch.setattr(cfg, "BACKUP_TABLE_PATHS", {})

    for url in ("/storage/warehouse", "/storage/warehouse?path=bronze", "/sql"):
        body = logged_in.get(url).text
        for forbidden in (
            "data-search-for",
            "data-search-input",
            "data-search-count",
            "data-search-clear",
            "data-filter-list",
            "data-filter-folder",
            "data-filter-item",
            "data-filter-text",
            "data-filter-card",
            "search-field",
            "search-control",
            "search.svg",
            "clear.svg",
        ):
            assert forbidden not in body, f"{url} must not contain {forbidden!r}"


def test_theme_css_matches_dashboard_search_tokens_and_app_js_rules():
    css = (STATIC_DIR / "theme.css").read_text(encoding="utf-8")
    assert "--border-control:" in css
    assert "height: 32px;" in css
    assert "padding: 0 32px 0 36px;" in css
    assert "border: 1px solid var(--border-control);" in css
    assert "::-webkit-search-cancel-button" in css
    assert "outline: 2px solid var(--gold-bright);" in css
    assert ".filter-empty" in css

    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert "MIN_QUERY_LEN = 2" in js
    assert "data-filter-card" in js
    assert "data-search-clear" in js
    assert "data-runs-search-form" in js
