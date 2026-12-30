"""Record India on disposable warehouse/config copies and compare two recordings."""

import argparse
import datetime as dt
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from deltalake import DeltaTable
from dotenv.main import DotEnv
from fastapi.testclient import TestClient

from jobrunner.hardening import child_env

ROOT = Path(__file__).resolve().parents[1]
STOCKS = ("RELIANCE", "TCS", "HDFCBANK")
ENDPOINTS = (
    "/api/market/overview", "/api/stocks", "/api/index/nifty50/history",
    "/api/news", "/api/funds", "/api/predictions/board",
    *(f"/api/stocks/{stock}{suffix}" for stock in STOCKS for suffix in ("", "/history")),
)
# issued_at, run_at and published_at belong to the source data.
IGNORED_JSON_FIELDS = {"run_id"}
KEYS = ("ticker", "scheme_code", "date", "as_of_date", "period", "quarter_end", "period_end",
        "period_start", "period_type", "consolidated", "filing_id", "published_at", "headline",
        "model_id", "model_version", "horizon", "guess_id", "created_at")
LIMIT = 10
TRANSFORM_OUTPUTS = (
    "silver/prices", "silver/news", "silver/fundamentals", "silver/mutual_funds",
    "gold/sentiment_agg", "gold/stock_features", "gold/portfolio_summary",
)


@contextmanager
def require_rewrites(warehouse):
    """Check the physical India destinations independently of ETL path configuration."""
    def version(path):
        return DeltaTable(path).version() if (path / "_delta_log").is_dir() else -1

    before = {name: version(warehouse / name) for name in TRANSFORM_OUTPUTS}
    yield
    stale = [name.replace("/", "_") for name, old in before.items() if version(warehouse / name) <= old]
    if stale:
        raise RuntimeError(f"Missing or unchanged transform outputs: {', '.join(stale)}")


def overlap(a, b):
    return a.is_relative_to(b) or b.is_relative_to(a)


def capture(parser, args):
    warehouse, config, out = (p.resolve() for p in (args.warehouse, args.config, args.out))
    # Match load_dotenv's environment precedence, including variable interpolation,
    # without importing settings (which would mkdir in the configured warehouse).
    env_file = DotEnv(ROOT / ".env", override=False, encoding="utf-8").dict()
    raw = os.environ.get("DELTA_WAREHOUSE_PATH", env_file.get("DELTA_WAREHOUSE_PATH"))
    live = (ROOT / ("delta_warehouse" if raw is None else raw)).resolve()
    if any(overlap(path, live) for path in (warehouse, config, out)):
        parser.error("capture paths overlap configured DELTA_WAREHOUSE_PATH")
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        parser.error("--out is not empty")
    if not warehouse.is_dir() or not config.is_dir():
        parser.error("--warehouse and --config must be existing copies")
    if overlap(warehouse, out) or overlap(config, out):
        parser.error("--out must be separate from the copies")

    with tempfile.TemporaryDirectory() as temp:
        env = child_env()
        env.update(DELTA_ENGINE="deltalake", MARKET="IN", DELTA_WAREHOUSE_PATH=str(warehouse),
                   CONFIG_STORE_PATH=str(config), ARTIFACTS_DIR=temp, BACKUP_WAREHOUSE_PATH=temp,
                   SPARK_SQL_WAREHOUSE_DIR=temp, PYTHON_DOTENV_DISABLED="1", PYTHONHASHSEED="0")
        return subprocess.run(
            [sys.executable, "-c", "from scripts.market_baseline import run_capture; run_capture()",
             str(out), temp], cwd=ROOT, env=env,
        ).returncode


def run_capture():
    out, state = map(Path, sys.argv[1:])
    warehouse = Path(os.environ["DELTA_WAREHOUSE_PATH"])
    attempts = []

    def deny_network(*args):
        attempts.append(True)
        raise RuntimeError("Network access attempted during offline capture")

    def audit(event, args):
        # On Windows asyncio builds its wakeup socket pair over loopback.
        if event == "socket.connect" and sys._getframe(1).f_code is getattr(socket.socketpair, "__code__", None):
            return
        if event in {"socket.connect", "socket.getaddrinfo", "socket.sendto", "socket.gethostbyname"}:
            deny_network()

    sys.addaudithook(audit)
    # These imports transitively load config.settings and must see the child's paths.
    from config import settings, spark_config
    from etl import transform_gold, transform_silver
    from jobrunner.config import Settings
    from jobrunner.intraday_live import IntradayLiveService
    from jobrunner.main import create_app
    from jobrunner.platform.routes import today_ist

    prices = DeltaTable(settings.TABLE_PATHS["bronze_prices"])
    days = prices.to_pyarrow_table(columns=["date"], filters=[("ticker", "=", "^NSEI")])
    newest = pc.max(days["date"]).as_py()
    if newest is None:
        raise ValueError("No ^NSEI session in bronze_prices")
    session = dt.date.fromisoformat(str(newest)[:10])
    instant = dt.datetime.combine(session, dt.time(16), ZoneInfo("Asia/Kolkata"))
    print(f"India session {session}", flush=True)

    class Date(dt.date):
        @classmethod
        def today(cls):
            return session

    class DateTime(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz) if tz else instant.replace(tzinfo=None)

    clock = SimpleNamespace(date=Date, datetime=DateTime, timezone=dt.timezone)
    # A Delta error must not start a Spark driver or read stale Parquet fragments.
    with (
        require_rewrites(warehouse),
        patch.object(spark_config, "get_spark", side_effect=RuntimeError("Spark fallback refused")),
        patch.object(transform_silver, "datetime", clock),
        patch.object(transform_gold, "datetime", clock),
    ):
        transform_silver.run_silver_pipeline()
        transform_gold.run_gold_pipeline()

    # The temporary SQLite identity must have its own matching operational store.
    settings.TRACKING_REQUESTS_PATH = state / "tracking_requests"
    app_settings = Settings(password="test-password-123", secret_key="s" * 40, username="admin",
                            state_dir=state, notebooks_dir=state / "notebooks", repo_dir=ROOT,
                            log_retention_days=90, lock_wait_s=600, spark_master_ui_url="", server_host="localhost")
    live = IntradayLiveService(fetcher=deny_network, now_fn=lambda: instant)
    app = create_app(app_settings, start_background=False, intraday_live=live)
    app.dependency_overrides[today_ist] = lambda: session
    api = {}
    with TestClient(app, follow_redirects=False) as client:
        page = client.get("/login")
        token = re.search(r'name="csrf-token" content="([^"]+)"', page.text)
        if not token or client.post("/login", data={
            "username": app_settings.username, "password": app_settings.password, "csrf_token": token[1],
        }).status_code != 303:
            raise RuntimeError("Baseline login failed")
        for path in ENDPOINTS:
            response = client.get(path)
            if response.status_code != 200:
                raise RuntimeError(f"{path} returned HTTP {response.status_code}")
            api[path] = {"status": response.status_code, "body": response.json()}
            if path.startswith("/api/stocks/") and path.endswith("/history") and not api[path]["body"].get("bars"):
                raise RuntimeError(f"No stock history for {path}")
    if attempts:
        raise RuntimeError("Network access attempted during offline capture")

    out.mkdir(parents=True, exist_ok=True)
    for layer in ("silver", "gold"):
        for log in sorted((warehouse / layer).glob("*/_delta_log")):
            name = f"{layer}_{log.parent.name}"
            table = DeltaTable(log.parent).to_pyarrow_table()
            keys = [k for k in KEYS if k in table.column_names]
            if keys:
                table = table.sort_by([(k, "ascending") for k in keys])
            pq.write_table(table, out / f"{name}.parquet")
            print(name, table.num_rows, flush=True)

    (out / "api.json").write_text(json.dumps(api, allow_nan=False), encoding="utf-8")


class Differences:
    def __init__(self, name):
        self.name = name
        self.count = 0

    def add(self, field, before, after):
        if self.count < LIMIT:
            print(f"{self.name} {field}: {before!r} -> {after!r}")
        self.count += 1

    def report(self):
        if self.count:
            print(f"{self.name}: {self.count} differences")
        return self.count


def compare_table(left, right, diff):
    keys = [key for key in KEYS if key in left.column_names and key in right.column_names]
    if left.num_rows != right.num_rows:
        diff.add("row count", left.num_rows, right.num_rows)
    # Align by key if a row disappeared or moved, so one deletion doesn't
    # masquerade as changes to every subsequent row.
    if keys and not left.select(keys).equals(right.select(keys)):
        a, b = (pd.MultiIndex.from_frame(t.select(keys).to_pandas()) for t in (left, right))
        if a.is_unique and b.is_unique:
            for missing, present in ((a.difference(b, sort=False), True), (b.difference(a, sort=False), False)):
                shown = min(len(missing), max(0, LIMIT - diff.count))
                for values in missing[:shown]:
                    key = " ".join(f"{k}={v}" for k, v in zip(keys, values))
                    diff.add(f"{key} present", present, not present)
                diff.count += len(missing) - shown
            common = a.intersection(b, sort=False)
            left, right = left.take(a.get_indexer(common)), right.take(b.get_indexer(common))
    n = min(left.num_rows, right.num_rows)
    for name in sorted(set(left.column_names) | set(right.column_names)):
        if name.startswith("_") or name == "run_id":
            continue
        if name not in left.column_names or name not in right.column_names:
            diff.add(name, name in left.column_names, name in right.column_names)
            continue
        a, b = left[name][:n], right[name][:n]
        if a.type != b.type:
            diff.add(f"{name} dtype", a.type, b.type)
            continue
        if a.equals(b):
            continue
        equal = pc.equal(a, b)
        if pa.types.is_floating(a.type):
            equal = pc.or_(equal, pc.and_(pc.is_nan(a), pc.is_nan(b)))
        changed = pc.fill_null(pc.invert(equal), False)
        indices = pc.indices_nonzero(pc.or_(changed, pc.xor(pc.is_null(a), pc.is_null(b))))
        shown = min(len(indices), max(0, LIMIT - diff.count))
        for i in indices[:shown].to_pylist():
            key = " ".join(f"{k}={left[k][i].as_py()}" for k in keys)
            diff.add(f"{key or f'row {i}'} {name}", a[i].as_py(), b[i].as_py())
        diff.count += len(indices) - shown


def compare_json(a, b, diff, path=""):
    if isinstance(a, dict) and isinstance(b, dict):
        for key in sorted((a.keys() | b.keys()) - IGNORED_JSON_FIELDS):
            if key not in a or key not in b:
                diff.add(f"{path}.{key} present", key in a, key in b)
            else:
                compare_json(a[key], b[key], diff, f"{path}.{key}")
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            diff.add(f"{path} length", len(a), len(b))
        for i, (x, y) in enumerate(zip(a, b)):
            compare_json(x, y, diff, f"{path}[{i}]")
    elif type(a) is not type(b) or a != b:
        diff.add(path, a, b)


def compare_items(left, right, compare_one):
    total = 0
    for name in sorted(left.keys() | right.keys()):
        diff = Differences(name)
        if name not in left or name not in right:
            diff.add("present", name in left, name in right)
        else:
            compare_one(left[name], right[name], diff)
        total += diff.report()
    return total


def compare(before, after):
    def tables(folder):
        return {p.stem: p for p in folder.glob("*.parquet")}

    def compare_files(left, right, diff):
        compare_table(pq.read_table(left), pq.read_table(right), diff)

    def endpoints(folder):
        path = folder / "api.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    left, right = tables(before), tables(after)
    a, b = endpoints(before), endpoints(after)
    if not (left or right) or not (a or b):
        print("Incomplete captures: expected Parquet tables and API responses")
        return 1
    total = compare_items(left, right, compare_files) + compare_items(a, b, compare_json)
    print(f"Total differences: {total}")
    return int(total != 0)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="command")
    record = commands.add_parser("capture")
    for name in ("warehouse", "config", "out"):
        record.add_argument(f"--{name}", required=True, type=Path)
    check = commands.add_parser("compare")
    check.add_argument("before", type=Path)
    check.add_argument("after", type=Path)
    args = parser.parse_args(argv)
    if args.command == "capture":
        return capture(parser, args)
    return compare(args.before, args.after)


if __name__ == "__main__":
    sys.exit(main())
