"""Scheduled runs wait for the internet and for Spark."""

import pytest

from jobrunner import readiness
from jobrunner.spark_status import ClusterStatus


class Connection:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def world(monkeypatch, real_readiness):
    """Everything is up; tests take parts of it down."""
    state = {"down": set(), "cluster": ClusterStatus(online=True, alive_workers=1)}

    def connect(address, timeout=None):
        if address[0] in state["down"]:
            raise OSError("Name or service not known")
        return Connection()

    monkeypatch.setattr(readiness.socket, "create_connection", connect)
    monkeypatch.setattr(readiness, "fetch_cluster_status", lambda url: state["cluster"])
    return state


def test_ready_when_a_site_answers_and_spark_has_a_worker(world, settings):
    assert readiness.not_ready_reason(settings) is None
    world["down"] = {readiness.SITES[0]}  # Yahoo alone being down is no reason to hold back every job
    assert readiness.not_ready_reason(settings) is None


def test_no_internet_is_a_reason_to_wait(world, settings):
    world["down"] = set(readiness.SITES)
    assert readiness.not_ready_reason(settings) == "no internet connection"


@pytest.mark.parametrize("cluster", [ClusterStatus(online=False), ClusterStatus(online=True, alive_workers=0)])
def test_spark_without_a_worker_is_a_reason_to_wait(world, settings, cluster):
    world["cluster"] = cluster
    assert readiness.not_ready_reason(settings) == "Spark has no worker"
