"""Spark standalone cluster status from the master's /json/ page."""

from dataclasses import dataclass
from typing import Optional

import httpx


@dataclass
class ClusterStatus:
    online: bool
    alive_workers: int = 0
    cores: int = 0
    cores_used: int = 0
    memory_mb: int = 0
    active_apps: int = 0

    @property
    def starving(self) -> bool:
        """A job is waiting for an executor and has none (or nobody can tell: the master doesn't answer)."""
        return not self.online or (self.active_apps > 0 and self.cores_used == 0)


def fetch_cluster_status(master_ui_url: str, client: Optional[httpx.Client] = None,
                         timeout_s: float = 2.0) -> ClusterStatus:
    """Any error (master down, bad JSON) -> ClusterStatus(online=False)."""
    own_client = client is None
    client = client or httpx.Client(timeout=timeout_s)
    try:
        resp = client.get(f"{master_ui_url.rstrip('/')}/json/", timeout=timeout_s)
        resp.raise_for_status()
        data = resp.json()
        return ClusterStatus(
            online=str(data.get("status", "ALIVE")).upper() == "ALIVE",
            alive_workers=int(data.get("aliveworkers", 0)),
            cores=int(data.get("cores", 0)),
            cores_used=int(data.get("coresused", 0)),
            memory_mb=int(data.get("memory", 0)),
            active_apps=len(data.get("activeapps") or []),
        )
    except Exception:
        return ClusterStatus(online=False)
    finally:
        if own_client:
            client.close()
