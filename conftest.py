"""Points every test run at a throwaway warehouse, before tests/conftest.py imports config.settings.

Table paths are fixed when config.settings is imported, so a test that forgets to redirect one would otherwise
write to the developer's own warehouse. Only the compose Spark cluster keeps its own, which its worker shares.
"""

import os
import shutil
import tempfile

_SCRATCH = None
if not os.environ.get("SPARK_MASTER", "").startswith("spark://"):
    _SCRATCH = tempfile.mkdtemp(prefix="finaimine-tests-")
    os.environ["DELTA_WAREHOUSE_PATH"] = _SCRATCH


def pytest_unconfigure(config):
    if _SCRATCH:
        shutil.rmtree(_SCRATCH, ignore_errors=True)
