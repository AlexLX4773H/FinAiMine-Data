"""Whether a scheduled run can start now: every job needs Spark, and most download from the internet."""

import socket
from typing import Optional

from jobrunner.config import Settings
from jobrunner.spark_status import fetch_cluster_status

# Two of the jobs' own sources. One is enough: a site that is down must not hold back every job.
SITES = ("query2.finance.yahoo.com", "news.google.com")
CONNECT_TIMEOUT_S = 5.0


def _online() -> bool:
    for host in SITES:
        try:
            with socket.create_connection((host, 443), timeout=CONNECT_TIMEOUT_S):
                return True
        except OSError:
            continue
    return False


def not_ready_reason(settings: Settings) -> Optional[str]:
    """What is missing, or None when a run can start. Takes seconds when something is: call it in a thread."""
    if not _online():
        return "no internet connection"
    cluster = fetch_cluster_status(settings.spark_master_ui_url)
    if not cluster.online or cluster.alive_workers < 1:
        return "Spark has no worker"
    return None
