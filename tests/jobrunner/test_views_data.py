import httpx
import pandas as pd
from deltalake import write_deltalake

from jobrunner.spark_status import fetch_cluster_status
from jobrunner.tables import preview, table_infos


def test_table_infos_reports_version_rows_and_operation(tmp_path):
    p = str(tmp_path / "t")
    write_deltalake(p, pd.DataFrame({"a": [1, 2, 3]}))
    write_deltalake(p, pd.DataFrame({"a": [4, 5]}), mode="append")
    info = table_infos({"t": p, "missing": str(tmp_path / "nope")})
    assert (info[0].exists, info[0].version, info[0].row_count, info[0].last_operation) == (True, 1, 5, "WRITE")
    assert info[0].last_commit_utc.endswith("+00:00") and info[0].size_mb is not None
    assert (info[1].exists, info[1].row_count) == (False, None)


def test_table_infos_never_raises_on_a_non_delta_folder(tmp_path):
    folder = tmp_path / "csv_only"
    folder.mkdir()
    (folder / "data.csv").write_text("a\n1\n")
    info = table_infos({"old": str(folder)})
    assert (info[0].exists, info[0].version) == (False, None)


def test_preview_limits_rows(tmp_path):
    p = str(tmp_path / "big")
    write_deltalake(p, pd.DataFrame({"a": range(120)}))
    assert preview(p).shape[0] == 50


def test_cluster_status_parses_master_json():
    payload = {"aliveworkers": 1, "cores": 3, "coresused": 0, "memory": 3072, "activeapps": [], "status": "ALIVE"}
    client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=payload)))
    s = fetch_cluster_status("http://spark-master:9080", client=client)
    assert (s.online, s.alive_workers, s.cores, s.memory_mb, s.active_apps) == (True, 1, 3, 3072, 0)


def test_cluster_status_offline_on_error():
    def refuse(req):
        raise httpx.ConnectError("refused")

    client = httpx.Client(transport=httpx.MockTransport(refuse))
    assert fetch_cluster_status("http://x:9080", client=client).online is False
