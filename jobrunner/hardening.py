"""Keeps the login secrets away from everything the job app starts, and out of the app's /proc/<pid>/environ."""

import ctypes
import os
import sys
from typing import Dict, Mapping

SECRET_ENV = ("JOBRUNNER_PASSWORD", "JOBRUNNER_SECRET_KEY", "JOBRUNNER_USERNAME")
PR_SET_DUMPABLE = 4


def child_env(base: Mapping[str, str] = os.environ) -> Dict[str, str]:
    """The environment for a child process: `base` without the login secrets."""
    return {key: value for key, value in base.items() if key not in SECRET_ENV}


def make_non_dumpable() -> bool:
    """Mark this process non-dumpable, so /proc/<pid>/environ and ptrace belong to root only.

    A child running as the same user can no longer read the app's environment. Linux only; True if applied.
    """
    if not sys.platform.startswith("linux"):
        return False
    try:
        return ctypes.CDLL(None).prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) == 0
    except (OSError, AttributeError):
        return False
