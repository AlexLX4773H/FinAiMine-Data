"""Tests for the web-only Delta cache store ``silver_fund_nav_cache``."""

import concurrent.futures
import math
from pathlib import Path

from jobrunner.platform.fund_nav_store import read_scheme_nav, upsert_scheme_nav


def test_first_write_and_filtered_read(tmp_path: Path) -> None:
    cache_path = tmp_path / "silver" / "fund_nav_cache"
    assert read_scheme_nav("120503", table_path=cache_path).points == ()

    written = upsert_scheme_nav(
        "120503",
        [
            ("2025-01-02", 101.25),
            ("2025-01-01", 100.0),
            ("2025-01-03", -5.0),
            ("2025-01-04", math.nan),
            ("2025-01-05", math.inf),
            ("2025-01-06", 0.0),
        ],
        fetched_at="2026-12-20T10:00:00+00:00",
        table_path=cache_path,
    )
    assert written == 2

    upsert_scheme_nav(
        "120504",
        [("2025-01-01", 50.5)],
        fetched_at="2026-12-20T11:00:00+00:00",
        table_path=cache_path,
    )

    a = read_scheme_nav("120503", table_path=cache_path)
    assert a.points == (("2025-01-01", 100.0), ("2025-01-02", 101.25))
    assert a.first_nav_date == "2025-01-01"
    assert a.last_nav_date == "2025-01-02"
    assert a.fetched_at == "2026-12-20T10:00:00.000000+00:00"
    assert a.source == "mfapi"

    b = read_scheme_nav("120504", table_path=cache_path)
    assert b.points == (("2025-01-01", 50.5),)
    assert read_scheme_nav("999999", table_path=cache_path).points == ()


def test_merge_idempotency_and_preserves_older_dates(tmp_path: Path) -> None:
    cache_path = tmp_path / "silver" / "fund_nav_cache"
    upsert_scheme_nav(
        "120503",
        [("2024-01-01", 80.0), ("2024-01-02", 81.0), ("2024-01-02", 81.0)],
        fetched_at="2026-12-19T10:00:00+00:00",
        table_path=cache_path,
    )
    # Subsequent partial upsert must keep 2024-01-01 and update 2024-01-02 + add 2024-01-03.
    upsert_scheme_nav(
        "120503",
        [("2024-01-02", 81.5), ("2024-01-03", 82.0)],
        fetched_at="2026-12-20T10:00:00+00:00",
        table_path=cache_path,
    )
    data = read_scheme_nav("120503", table_path=cache_path)
    assert data.points == (
        ("2024-01-01", 80.0),
        ("2024-01-02", 81.5),
        ("2024-01-03", 82.0),
    )
    assert data.first_nav_date == "2024-01-01"
    assert data.last_nav_date == "2024-01-03"


def test_concurrent_writes_are_serialized(tmp_path: Path) -> None:
    cache_path = tmp_path / "silver" / "fund_nav_cache"

    def write_one(idx: int) -> int:
        return upsert_scheme_nav(
            f"12050{idx}",
            [("2025-01-01", 10.0 + idx), ("2025-01-02", 11.0 + idx)],
            fetched_at="2026-12-20T10:00:00+00:00",
            table_path=cache_path,
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(write_one, range(4)))
    assert results == [2, 2, 2, 2]
    for idx in range(4):
        got = read_scheme_nav(f"12050{idx}", table_path=cache_path)
        assert got.points == (("2025-01-01", 10.0 + idx), ("2025-01-02", 11.0 + idx))
