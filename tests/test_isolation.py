"""Tests never use the developer's own warehouse."""

import os
import tempfile
from pathlib import Path

import pytest

from config import settings


@pytest.mark.skipif(os.environ.get("SPARK_MASTER", "").startswith("spark://"), reason="the cluster shares its warehouse")
def test_every_default_path_is_in_the_throwaway_warehouse():
    scratch = Path(tempfile.gettempdir()).resolve()
    assert scratch in Path(settings.DELTA_WAREHOUSE_PATH).resolve().parents
    outside = [key for key, path in settings.TABLE_PATHS.items() if scratch not in Path(path).resolve().parents]
    assert outside == []
