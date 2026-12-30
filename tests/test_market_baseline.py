import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import write_deltalake

from scripts import market_baseline as baseline


def write_outputs(root, skip=None):
    for name in ("silver/prices", "silver/news", "silver/fundamentals", "silver/mutual_funds",
                 "gold/sentiment_agg", "gold/stock_features", "gold/portfolio_summary"):
        if name != skip:
            write_deltalake(root / name, pa.table({"value": [1]}), mode="overwrite")


@pytest.mark.parametrize("missing_before", [False, True])
def test_output_not_rewritten_fails(tmp_path, missing_before):
    if not missing_before:
        write_outputs(tmp_path)
    with pytest.raises(RuntimeError, match="silver_prices"):
        with baseline.require_rewrites(tmp_path):
            write_outputs(tmp_path, skip="silver/prices")


def test_all_outputs_rewritten_pass(tmp_path):
    write_outputs(tmp_path, skip="gold/portfolio_summary")
    with baseline.require_rewrites(tmp_path):
        write_outputs(tmp_path)


@pytest.fixture
def captures(tmp_path):
    paths = tmp_path / "before", tmp_path / "after"
    for path in paths:
        path.mkdir()
        prices(path)
        (path / "api.json").write_text(json.dumps({"/api/stocks": {"status": 200, "body": {"x": None}}}))
    return paths


def prices(path, close=100.0, **extra):
    pq.write_table(pa.table({"ticker": ["TCS.NS"], "date": ["2026-12-29"], "close": [close], **extra}),
                   path / "silver_prices.parquet")


def compare(paths):
    return baseline.main(["compare", *map(str, paths)])


def test_same_input_compares_equal(captures):
    assert compare(captures) == 0


def test_changed_close_is_reported(captures, capsys):
    prices(captures[1], 100.00000000001)
    assert compare(captures) == 1
    report = capsys.readouterr().out
    for item in ("silver_prices", "TCS.NS", "2026-12-29", "close", "100.0", "100.00000000001"):
        assert item in report


def test_run_columns_are_ignored(captures):
    prices(captures[1], _transformed_at=["later"], run_id=["new"])
    assert compare(captures) == 0


@pytest.mark.parametrize("change", ["dtype", "null", "column", "table", "endpoint", "key", "status"])
def test_strict_comparison(captures, change):
    after = captures[1]
    if change == "dtype":
        prices(after, 100)
    elif change == "null":
        prices(captures[0], 0.0)
        prices(after, pa.scalar(None, type=pa.float64()))
    elif change == "column":
        prices(after, extra=[None])
    elif change == "table":
        (after / "silver_prices.parquet").unlink()
    else:
        path = after / "api.json"
        api = json.loads(path.read_text())
        if change == "endpoint":
            api.clear()
        elif change == "key":
            api["/api/stocks"]["body"].clear()
        else:
            api["/api/stocks"]["status"] = 404
        path.write_text(json.dumps(api))
    assert compare(captures) == 1


@pytest.mark.parametrize("case", ["same", "inside", "contains", "dotenv", "nonempty"])
def test_refuses_unsafe_capture_before_writing(tmp_path, monkeypatch, capsys, case):
    live = tmp_path / "secret-path"
    out = tmp_path / "out"
    config = tmp_path / "config"
    warehouse = {"same": live, "inside": live / "nested", "contains": tmp_path,
                 "dotenv": live, "nonempty": tmp_path / "copy"}[case]
    config.mkdir()
    warehouse.mkdir(parents=True, exist_ok=True)
    if case == "dotenv":
        monkeypatch.setattr(baseline, "ROOT", tmp_path)
        monkeypatch.delenv("DELTA_WAREHOUSE_PATH", raising=False)
        (tmp_path / ".env").write_text("DELTA_WAREHOUSE_PATH=secret-path")
    else:
        monkeypatch.setenv("DELTA_WAREHOUSE_PATH", str(live))
    if case == "nonempty":
        out.mkdir()
        (out / "keep").touch()
    before = set(tmp_path.rglob("*"))
    with pytest.raises(SystemExit) as error:
        baseline.main(["capture", "--warehouse", str(warehouse), "--config", str(config), "--out", str(out)])
    assert error.value.code == 2
    message = capsys.readouterr().err
    assert ("not empty" if case == "nonempty" else "DELTA_WAREHOUSE_PATH") in message
    assert "secret-path" not in message
    assert set(tmp_path.rglob("*")) == before


def test_missing_row_does_not_shift_other_keys(captures, capsys):
    table = pa.table({"ticker": ["TCS.NS"] * 2, "date": ["2026-12-28", "2026-12-29"], "close": [90., 100.]})
    pq.write_table(table, captures[0] / "silver_prices.parquet")
    assert compare(captures) == 1
    report = capsys.readouterr().out
    assert "2026-12-28" in report and "row count" in report
    assert "close" not in report


def test_limit_keeps_total(captures, capsys):
    for value, path in enumerate(captures):
        table = pa.table({"ticker": ["TCS.NS"] * 20, "date": list(range(20)), "close": [value] * 20})
        pq.write_table(table, path / "silver_prices.parquet")
    assert compare(captures) == 1
    report = capsys.readouterr().out
    assert report.count("close") == baseline.LIMIT
    assert "Total differences: 20" in report


def test_only_json_run_id_is_ignored(captures):
    path = captures[1] / "api.json"
    api = json.loads(path.read_text())
    api["/api/stocks"]["body"]["run_id"] = "new"
    path.write_text(json.dumps(api))
    assert compare(captures) == 0
    api["/api/stocks"]["body"]["issued_at"] = None
    path.write_text(json.dumps(api))
    assert compare(captures) == 1
