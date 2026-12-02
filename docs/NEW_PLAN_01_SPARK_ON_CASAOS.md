# Spark on CasaOS — Implementation Plan

> 🆕 **NEW PLAN** · Status: **Tasks 1–6 implemented** (branch `feat/spark-casaos`, 2026-12-02) · **Task 7 (server deploy) pending — owner** · Order: **01** → 03 (02 any time)
>
> **Changed while implementing** (the code is the reference): the image also caps `pyarrow<26` (26+ needs NumPy 2), installs `setuptools` (PySpark 3.5 imports `distutils`, removed in Python 3.12) and checks those imports at build time; `/app` is owned by `app`; source columns are cast to the existing table's types before MERGE/append; the MERGE join is null-safe (`<=>`); `deltalake` 1.7's `history()` returns a generator.

> **For the implementing agent:** work on a branch (`feat/spark-casaos`), task by task, in order. Steps use checkbox (`- [ ]`) syntax: tick them as you go. Every task ends with a check you must run and a commit. Steps marked **👤 Owner** happen on the CasaOS server; skip them unless you have been given SSH access, and hand them to the owner. If your environment has the superpowers skills, use `superpowers:executing-plans`.

**Goal:** Run a Spark 3.5.3 standalone cluster (master, worker, history server) in Docker on the CasaOS server, and make this repo's pipeline write and read all its Delta tables through that cluster.

**Architecture:** One Docker image, built from this repo, runs every container, so Python, Java, Spark and Delta can never drift apart. A new `DELTA_ENGINE` setting chooses the engine inside the three Delta helpers in `config/spark_config.py`: `spark` on the server, `deltalake` (today's behaviour) on the Windows PC. Each pipeline run is a Spark *driver* in its own container that sends work to the worker over the compose network. Every container mounts the same warehouse folder at `/data/delta_warehouse`.

**Tech Stack:** Docker + Compose v2 on CasaOS (Ubuntu Server 24.04) · Python 3.12 · OpenJDK 17 · PySpark 3.5.3 · delta-spark 3.2.1 · `deltalake` (readers) · pytest

**Spec:** the **Decisions** table below (approved 2026-12-02) plus [`docs/GROK_PLAN.md`](GROK_PLAN.md) for everything this plan doesn't override.

> **Relation to `GROK_PLAN.md`:** this plan overrides exactly these points. Everything else in GROK_PLAN still holds.
> - **§1 "Engine: pandas + deltalake by default, PySpark optional"** → on the **server**, `DELTA_ENGINE=spark` makes Spark the writer *and* reader for the pipeline. On Windows the default stays `deltalake`.
> - **§11 "Engine policy"** (deltalake first; ETL must not depend on a live JVM) → now applies to Windows only. On the server the JVM is required, and a Spark failure must fail the job.
> - **§9 "Schedule: APScheduler or Windows Task Scheduler"** → scheduling moves to the job app ([`NEW_PLAN_03`](NEW_PLAN_03_JOB_RUNNER_UI.md)).
> - **Still in force:** table names/paths (`TABLE_PATHS`), natural keys, ML rules, readers (FinAiMine-AI/UI) use `deltalake`, and **never start Spark inside an HTTP handler**.

## Decisions (approved, don't re-open)

| # | Decision |
|---|---|
| D1 | Spark **standalone cluster** in Docker on CasaOS: `spark-master`, `spark-worker`, `spark-history`, plus a run-only `pipeline` service for command-line runs. The job app (`finaimine-jobs`) is added by NEW_PLAN_03. |
| D2 | **One image** for every service, built from `docker/Dockerfile`: `python:3.12-slim-bookworm` + `openjdk-17-jre-headless`. Don't use `bitnami/spark` or `apache/spark`: their Python differs from the driver's, which breaks any Python code that runs on executors. |
| D3 | Versions: PySpark **3.5.3**, delta-spark **3.2.1** (+ `delta-storage` **3.2.1** jar), Scala **2.12**, Java **17**, Python **3.12**. In the image only, cap `pandas<3` and `numpy<2` (PySpark 3.5 isn't built for NumPy 2 or pandas 3). |
| D4 | The Delta jars are downloaded **at build time** into PySpark's `jars/` folder and `DELTA_JARS_BAKED=1` is set. Jobs never download from Maven. |
| D5 | `DELTA_ENGINE=spark` on the server: writes, MERGEs **and** reads go through Spark, with **no silent fallback** to `deltalake`. The default is `deltalake` everywhere else. |
| D6 | Tables written by Spark must stay readable by `deltalake` (FinAiMine-AI/UI and the job app read with it): no deletion vectors, no column mapping. |
| D7 | **Single writer.** Only the server writes the warehouse. Every write run holds `flock` on `/data/state/locks/writer.lock`. Windows gets **read-only** access through a network share. |
| D8 | Host folders: warehouse `/DATA/FinAiMine/delta_warehouse` → `/data/delta_warehouse`; app state `/DATA/AppData/finaimine` → `/data/state` (`spark-events/`, `spark-work/`, `locks/`, `logs/`, `artifacts/models/`). Both can be overridden (`FINAIMINE_WAREHOUSE_DIR`, `FINAIMINE_STATE_DIR`) for local testing. The source checkout lives in `/DATA/AppData/finaimine-src`. |
| D9 | Ports are the **same inside and outside** the containers, so the links inside Spark's UIs work from your browser: master UI **9080**, worker UI **9081**, history **9180**, live job UI **9040** (job app, NEW_PLAN_03) and **9041** (command-line `pipeline` runs). Master RPC **7077** stays internal. `SPARK_PUBLIC_DNS=${SERVER_HOST}` makes the UI links use the server's address. |
| D10 | Containers run as uid/gid **1000**. Time zone **Asia/Kolkata**. |
| D11 | Spark **event logs are on** (`/data/state/spark-events`), so the History Server shows every finished run. |
| D12 | Weekly **Delta maintenance** script: OPTIMIZE (file compaction), then VACUUM keeping **168 hours** (7 days of time travel). |
| D13 | In cluster mode, every Delta path must live under `/data/…` (the shared mount). A `/tmp` path in the driver container is invisible to the worker. |
| D14 | Sized for the owner's server: Ubuntu 24.04.4 x86_64, Intel i5-4590T (**4 cores**), **12 GB RAM** with ~3 GB already used by other apps. Spark gets 3 cores (one is left for the OS, CasaOS and the driver) and peaks at about 7 GB while a job runs. |

## Global Constraints

- Don't rename tables or change `TABLE_PATHS` in `config/settings.py`.
- No hardcoded `g:\…`, `C:\…` or `/DATA/…` paths in Python. Paths come from env vars.
- Windows dev must keep working with `DELTA_ENGINE` unset: no JVM is started.
- Never commit `.env` files or keys. The existing `.env` rule in `.gitignore` already covers `deploy/casaos/.env`; confirm with `git check-ignore deploy/casaos/.env`.
- Never start Spark from an HTTP request handler.
- Tests that need a JVM are marked `@pytest.mark.spark` and run **inside the image** against the compose cluster.
- Shell scripts use LF line endings (enforced by `.gitattributes`), because they run in Linux containers.
- Exact env var names (NEW_PLAN_03 uses them too): `DELTA_ENGINE`, `DELTA_JARS_BAKED`, `DELTA_WAREHOUSE_PATH`, `ARTIFACTS_DIR`, `SPARK_MASTER`, `SPARK_MASTER_UI_URL`, `SPARK_DRIVER_MEMORY`, `SPARK_DRIVER_HOST`, `SPARK_DRIVER_BIND_ADDRESS`, `SPARK_UI_PORT`, `SPARK_EXECUTOR_MEMORY`, `SPARK_CORES_MAX`, `SPARK_SHUFFLE_PARTITIONS`, `SPARK_EVENT_LOG_DIR`, `SERVER_HOST`, `FINAIMINE_WAREHOUSE_DIR`, `FINAIMINE_STATE_DIR`, `SPARK_DAEMON_MEMORY`, `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`.
- Image tag: `finaimine-data:spark-3.5.3`. Compose project name: `finaimine`.

## Review Focus

1. **No ALIVE worker**: the smoke test exits with code 2 and prints `No ALIVE Spark workers` within seconds instead of hanging. (Task 5, `test_smoke_reports_no_workers`)
2. **All-null or mixed object columns** in a pandas frame: the Spark write succeeds and nulls stay null. (Task 2 `test_schema_maps_dtypes`; Task 5 `test_spark_write_then_deltalake_read`)
3. **A Spark-written table opened by `deltalake`**: it opens, and `min_reader_version == 1`. (Task 5 `test_spark_write_then_deltalake_read`)
4. **Partition values with special characters** (`^NSEI`, `M&M.NS`, `BAJAJ-AUTO.NS`) round-trip exactly. (Task 5 `test_spark_write_then_deltalake_read`)
5. **Duplicate keys inside one incoming batch**: MERGE doesn't fail with "multiple source rows matched"; the last row wins. (Task 5 `test_spark_upsert_updates_inserts_and_dedupes`)

---

## Architecture

```
CasaOS server (Ubuntu 24.04, Docker)          compose project "finaimine", one image
+-------------------------------------------------------------------------------+
|  spark-master    Master          UI :9080    RPC :7077 (internal only)        |
|  spark-worker    Worker          UI :9081    runs the executors               |
|  spark-history   HistoryServer   UI :9180    reads /data/state/spark-events   |
|  pipeline        command-line runs (run-only)   live UI :9041 = Spark driver  |
|  finaimine-jobs  (NEW_PLAN_03)   :8090 + live UI :9040 = Spark driver         |
+-------------------+-------------------------------------+---------------------+
                    | /data/delta_warehouse               | /data/state
   /DATA/FinAiMine/delta_warehouse          /DATA/AppData/finaimine
   (shared read-only to Windows)            spark-events, spark-work, locks, logs, artifacts
```

## File map

| File | New / Modify | Responsibility |
|---|---|---|
| `config/settings.py` | Modify | Linux-safe start-up; new env settings |
| `config/spark_config.py` | Modify | Engine routing; cluster-ready SparkSession; pandas → Spark conversion |
| `docker/Dockerfile` | New | The one image |
| `docker/constraints.txt` | New | pandas / numpy caps for the image |
| `docker/entrypoint.sh` | New | Creates the `/data/state/*` folders, then runs the command |
| `.dockerignore`, `.gitattributes` | New | Keep venv/data/secrets out of the image; LF endings for `*.sh` |
| `deploy/casaos/docker-compose.yml` | New | Spark services + `pipeline` service |
| `deploy/casaos/.env.example` | New | Server settings template |
| `scripts/__init__.py`, `scripts/spark_smoke_test.py`, `scripts/delta_maintenance.py` | New | Smoke test; weekly maintenance |
| `tests/conftest.py`, `tests/test_settings.py`, `tests/test_spark_config.py`, `tests/test_scripts.py`, `tests/test_spark_integration.py` | New | Tests |
| `requirements-dev.txt`, `pytest.ini` | New | Test dependencies and markers |
| `.gitignore` | Modify | Ignore `deploy/casaos/_local/` |
| `README.md` | Modify | Short "Run on the CasaOS server" section |

---

### Task 1: Linux-safe settings and the new env settings

**Files:**
- Modify: `config/settings.py:14-33` (Windows-only block), `config/settings.py:78-84` (Spark settings, `ARTIFACTS_DIR`), `.env.example` (one comment line)
- Create: `requirements-dev.txt`, `pytest.ini`, `tests/conftest.py`, `tests/test_settings.py`

**Interfaces:**
- Produces (module constants in `config.settings`):
  - `DELTA_ENGINE: str`: `"deltalake"` (default) or `"spark"`. Anything else raises `ValueError("DELTA_ENGINE must be 'deltalake' or 'spark'")` at import.
  - `DELTA_JARS_BAKED: bool`
  - `SPARK_DRIVER_HOST: str` (default `"127.0.0.1"`; `"auto"` allowed), `SPARK_DRIVER_BIND_ADDRESS: str` (default `"127.0.0.1"`), `SPARK_UI_PORT: int` (default `4040`)
  - `SPARK_EXECUTOR_MEMORY: str` (default `"2g"`), `SPARK_CORES_MAX: str` (default `""` = not set), `SPARK_SHUFFLE_PARTITIONS: int` (default `8`), `SPARK_EVENT_LOG_DIR: str` (default `""` = off)
  - `ARTIFACTS_DIR: Path`: env `ARTIFACTS_DIR`, absolute or relative to `BASE_DIR`, default `BASE_DIR / "artifacts" / "models"`
  - `env_bool(name: str, default: bool = False) -> bool`: true for `1`, `true`, `yes` (any case)
- Unchanged: `SPARK_MASTER`, `SPARK_DRIVER_MEMORY`, `TABLE_PATHS`, `DELTA_WAREHOUSE_PATH`.

- [ ] **Step 1: Add the test tooling**

`requirements-dev.txt`:
```
-r requirements.txt
pytest>=8.0
httpx>=0.27
```
`pytest.ini`:
```ini
[pytest]
testpaths = tests
pythonpath = .
markers =
    spark: needs a JVM and the compose Spark cluster (run inside the Docker image)
addopts = -m "not spark"
```
Run: `.\.venv\Scripts\pip install -r requirements-dev.txt`

- [ ] **Step 2: Write the fixture and the failing tests**

`tests/conftest.py`, fixture `load_settings(env: dict) -> module`. It uses `monkeypatch` to:
- delete every env var listed in Global Constraints;
- set `DELTA_WAREHOUSE_PATH` to `tmp_path / "wh"`;
- apply `env`;
- replace `dotenv.load_dotenv` with a no-op, so the developer's own `.env` can't leak in.

It then runs `importlib.reload(config.settings)` and returns the module. On teardown it undoes the patches and reloads again.

`tests/test_settings.py`:
```python
def test_delta_engine_defaults_to_deltalake(load_settings):
    assert load_settings({}).DELTA_ENGINE == "deltalake"

def test_delta_engine_rejects_unknown_value(load_settings):
    with pytest.raises(ValueError, match="DELTA_ENGINE must be 'deltalake' or 'spark'"):
        load_settings({"DELTA_ENGINE": "duckdb"})

def test_spark_defaults(load_settings):
    s = load_settings({})
    assert (s.SPARK_DRIVER_HOST, s.SPARK_DRIVER_BIND_ADDRESS, s.SPARK_UI_PORT) == ("127.0.0.1", "127.0.0.1", 4040)
    assert (s.SPARK_EXECUTOR_MEMORY, s.SPARK_CORES_MAX, s.SPARK_SHUFFLE_PARTITIONS, s.SPARK_EVENT_LOG_DIR) == ("2g", "", 8, "")
    assert s.DELTA_JARS_BAKED is False

def test_env_bool_accepts_true_spellings(load_settings):
    assert load_settings({"DELTA_JARS_BAKED": "TRUE"}).DELTA_JARS_BAKED is True
    assert load_settings({"DELTA_JARS_BAKED": "yes"}).DELTA_JARS_BAKED is True
    assert load_settings({"DELTA_JARS_BAKED": "0"}).DELTA_JARS_BAKED is False

def test_artifacts_dir_override(load_settings, tmp_path):
    assert load_settings({"ARTIFACTS_DIR": str(tmp_path / "models")}).ARTIFACTS_DIR == tmp_path / "models"
```

- [ ] **Step 3: Run them and confirm they fail**

Run: `.\.venv\Scripts\python -m pytest tests/test_settings.py -q`
Expected: FAIL with `AttributeError: module 'config.settings' has no attribute 'DELTA_ENGINE'`

- [ ] **Step 4: Implement in `config/settings.py`**
  - Wrap the JDK auto-detect and the `hadoop/` block (lines 14–29) in `if os.name == "nt":`, and build PATH with `os.pathsep` instead of `";"`.
  - Add `env_bool` and the constants above. Raise the `ValueError`, with the exact message, for any other `DELTA_ENGINE` value.
  - Read `ARTIFACTS_DIR` the same way `DELTA_WAREHOUSE_PATH` is read (absolute, or relative to `BASE_DIR`).
  - In the root `.env.example`, above `SPARK_DRIVER_MEMORY`, add: `# DELTA_ENGINE=deltalake   # 'spark' only on the CasaOS server (see deploy/casaos/.env.example)`

- [ ] **Step 5: Run them and confirm they pass**

Run: `.\.venv\Scripts\python -m pytest tests/test_settings.py -q` → `5 passed`
Then: `.\.venv\Scripts\python -c "import config.settings as s; print(s.DELTA_ENGINE)"` → `deltalake`

- [ ] **Step 6: Commit**
```
git add config/settings.py .env.example requirements-dev.txt pytest.ini tests/
git commit -m "feat(settings): Linux-safe startup and DELTA_ENGINE/Spark cluster settings"
```

---

### Task 2: Engine routing and Spark-safe conversion

**Files:**
- Modify: `config/spark_config.py` (`get_spark`, the three public helpers, new private helpers)
- Create: `tests/test_spark_config.py`

**Interfaces:**
- Consumes: the Task 1 constants.
- Produces:
  - `resolve_driver_host(value: str) -> str`: `"auto"` → `socket.gethostbyname(socket.gethostname())`; any other value is returned unchanged.
  - `get_spark(required: bool = False) -> SparkSession | None`. If Spark can't start: with `required=False` it logs a warning and returns `None` (today's behaviour); with `required=True` it raises `RuntimeError("Spark is required (DELTA_ENGINE=spark) but could not start: <reason>")`.
  - `spark_schema_for(df: pd.DataFrame) -> pyspark.sql.types.StructType`, a pure function that needs no JVM. Mapping:
    - `float*` → `DoubleType`
    - `int64`/`Int64` → `LongType`; other int widths → `IntegerType`
    - `bool`/`boolean` → `BooleanType`
    - `datetime64[ns]`, with or without a time zone → `TimestampType`
    - everything else (object, string, category) → `StringType`

    All fields are nullable.
  - `to_spark_df(spark, df: pd.DataFrame) -> pyspark.sql.DataFrame`: applies `spark_schema_for`. In StringType columns every non-null value becomes `str(value)`, and every null-like value (`None`, `NaN`, `pd.NA`, `NaT`) becomes `None`.
  - `write_delta_table`, `read_delta_table` and `upsert_delta_table` keep their signatures. When `DELTA_ENGINE == "spark"` they call these private helpers positionally and **don't catch** their errors:
    - `_spark_write(df, path, mode, partition_by)`
    - `_spark_read(path)`
    - `_spark_upsert(df, path, key_cols, partition_by)`

    Otherwise today's code runs unchanged. The missing-key `ValueError` check in `upsert_delta_table` stays in front of the routing.

**SparkSession settings in `get_spark`.** Keep the existing extension, catalog and `spark.driver.extraJavaOptions` lines, and add:

| Key | Value |
|---|---|
| `spark.master` | `SPARK_MASTER` |
| `spark.driver.host` | `resolve_driver_host(SPARK_DRIVER_HOST)` (replaces the hardcoded `127.0.0.1`) |
| `spark.driver.bindAddress` | `SPARK_DRIVER_BIND_ADDRESS` (replaces the hardcoded `127.0.0.1`) |
| `spark.ui.port` | `SPARK_UI_PORT` |
| `spark.driver.memory` / `spark.executor.memory` | `SPARK_DRIVER_MEMORY` / `SPARK_EXECUTOR_MEMORY` |
| `spark.cores.max` | `SPARK_CORES_MAX`, only when set |
| `spark.sql.shuffle.partitions` | `SPARK_SHUFFLE_PARTITIONS` |
| `spark.sql.execution.arrow.pyspark.enabled` | `true` |
| `spark.databricks.delta.schema.autoMerge.enabled` | `true` |
| `spark.databricks.delta.properties.defaults.enableDeletionVectors` | `false` |
| `spark.executor.extraJavaOptions` | `-Duser.timezone=Asia/Kolkata` |
| `spark.eventLog.enabled` / `spark.eventLog.dir` | `true` / `SPARK_EVENT_LOG_DIR`, only when set. Create the folder first if it's a `file:` path. |

Call `configure_spark_with_delta_pip(builder)` only when `DELTA_JARS_BAKED` is false; otherwise call `builder.getOrCreate()` directly.

**Spark helpers.** All three call `get_spark(required=True)`.
- `_spark_write`: `to_spark_df` → `.write.format("delta").mode(mode)`, then `.partitionBy(*partition_by)` when given, `.option("overwriteSchema", "true")` for `overwrite`, `.option("mergeSchema", "true")` for `append`, then `.save(path)`.
- `_spark_read`: if there's no `_delta_log` folder, return an empty `pd.DataFrame()`. Otherwise return `spark.read.format("delta").load(path).toPandas()`.
- `_spark_upsert`:
  1. Drop duplicate keys in the incoming frame (`keep="last"`).
  2. If there's no Delta table yet (`DeltaTable.isDeltaTable`), call `_spark_write(df, path, "overwrite", partition_by)`.
  3. Otherwise MERGE with `whenMatchedUpdateAll().whenNotMatchedInsertAll()`. Build the join condition from the key columns, quoting each name, for example:
     ```
     t.`ticker` = s.`ticker` AND t.`date` = s.`date` AND t.`source` = s.`source`
     ```
  4. Return the deduplicated frame.

- [ ] **Step 1: Write the failing tests** (`tests/test_spark_config.py`; no JVM needed)
```python
def test_schema_maps_dtypes():
    df = pd.DataFrame({"f": [1.5, np.nan], "i": [1, 2], "b": [True, False],
                       "s": ["a", None], "n": [None, None]})
    fields = spark_schema_for(df).fields
    assert [type(f.dataType).__name__ for f in fields] == [
        "DoubleType", "LongType", "BooleanType", "StringType", "StringType"]
    assert all(f.nullable for f in fields)

def test_deltalake_engine_never_starts_spark(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    monkeypatch.setattr(spark_config, "get_spark", lambda *a, **k: pytest.fail("Spark must not start"))
    path = str(tmp_path / "t")
    spark_config.write_delta_table(pd.DataFrame({"ticker": ["A"], "v": [1.0]}), path)
    spark_config.upsert_delta_table(pd.DataFrame({"ticker": ["A"], "v": [2.0]}), path, key_cols=["ticker"])
    assert spark_config.read_delta_table(path)["v"].tolist() == [2.0]

def test_spark_engine_routes_to_spark_helpers(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "spark")
    monkeypatch.setattr(spark_config, "_spark_write",
                        lambda df, path, mode, partition_by: calls.append(("write", mode)))
    monkeypatch.setattr(spark_config, "_spark_upsert",
                        lambda df, path, key_cols, partition_by: calls.append(("upsert", tuple(key_cols))) or df)
    monkeypatch.setattr(spark_config, "_spark_read", lambda path: calls.append(("read",)) or pd.DataFrame())
    df, path = pd.DataFrame({"ticker": ["A"]}), str(tmp_path / "t")
    spark_config.write_delta_table(df, path)
    spark_config.upsert_delta_table(df, path, key_cols=["ticker"])
    spark_config.read_delta_table(path)
    assert calls == [("write", "overwrite"), ("upsert", ("ticker",)), ("read",)]

def test_spark_engine_errors_are_not_swallowed(monkeypatch, tmp_path):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "spark")
    def boom(*args, **kwargs):
        raise RuntimeError("cluster down")
    monkeypatch.setattr(spark_config, "_spark_write", boom)
    with pytest.raises(RuntimeError, match="cluster down"):
        spark_config.write_delta_table(pd.DataFrame({"a": [1]}), str(tmp_path / "t"))

def test_resolve_driver_host_passes_explicit_values_through():
    assert spark_config.resolve_driver_host("10.0.0.5") == "10.0.0.5"
```

- [ ] **Step 2: Run them and confirm they fail**

Run: `.\.venv\Scripts\python -m pytest tests/test_spark_config.py -q`
Expected: FAIL with `ImportError: cannot import name 'spark_schema_for'`

- [ ] **Step 3: Implement the interfaces above in `config/spark_config.py`**

- [ ] **Step 4: Run all unit tests and confirm they pass**

Run: `.\.venv\Scripts\python -m pytest -q` → all pass (Spark tests deselected)

- [ ] **Step 5: Commit**
```
git add config/spark_config.py tests/test_spark_config.py
git commit -m "feat(delta): DELTA_ENGINE routing with Spark MERGE/write/read and safe pandas conversion"
```

---

### Task 3: The image

**Files:**
- Create: `docker/Dockerfile`, `docker/constraints.txt`, `docker/entrypoint.sh`, `.dockerignore`, `.gitattributes`

**Interfaces:**
- Produces: image `finaimine-data:spark-3.5.3` containing the repo at `/app`, with `SPARK_HOME` and `JAVA_HOME` set and `spark-class` on `PATH`. Its entrypoint creates `/data/state/{spark-events,spark-work,locks,logs,artifacts/models}` and then runs the command.

- [ ] **Step 1: Write the files**

`docker/Dockerfile`:
```dockerfile
# syntax=docker/dockerfile:1
FROM python:3.12-slim-bookworm

ARG DELTA_VERSION=3.2.1
ARG SCALA_BINARY=2.12

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Kolkata \
    JAVA_HOME=/opt/java \
    DELTA_ENGINE=spark \
    DELTA_JARS_BAKED=1 \
    DELTA_WAREHOUSE_PATH=/data/delta_warehouse \
    ARTIFACTS_DIR=/data/state/artifacts/models

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      openjdk-17-jre-headless procps curl tini tzdata util-linux ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

WORKDIR /app
COPY requirements.txt requirements-dev.txt docker/constraints.txt ./
RUN pip install -r requirements-dev.txt -c constraints.txt

# Bake the Delta jars into PySpark's jar folder: no Maven download when a job starts.
RUN JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
 && curl -fsSL -o "$JARS/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar" \
      "https://repo1.maven.org/maven2/io/delta/delta-spark_${SCALA_BINARY}/${DELTA_VERSION}/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar" \
 && curl -fsSL -o "$JARS/delta-storage-${DELTA_VERSION}.jar" \
      "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"

ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

RUN groupadd -g 1000 app && useradd -u 1000 -g 1000 -m app \
 && mkdir -p /data/state /data/delta_warehouse && chown -R app:app /data
COPY --chown=app:app . /app
USER app

ENTRYPOINT ["/usr/bin/tini", "--", "sh", "/app/docker/entrypoint.sh"]
CMD ["python", "-c", "print('finaimine-data image: choose a command in deploy/casaos/docker-compose.yml')"]
```
`docker/constraints.txt`:
```
# PySpark 3.5.x is not built for NumPy 2 or pandas 3. Applies to the image only;
# the Windows .venv may run newer versions because it uses the deltalake engine.
pandas>=2.2,<3
numpy>=1.26,<2
```
`docker/entrypoint.sh`:
```sh
#!/bin/sh
# Make sure the shared state folders exist, then run the container's command.
set -eu
mkdir -p /data/state/spark-events /data/state/spark-work /data/state/locks \
         /data/state/logs /data/state/artifacts/models
exec "$@"
```
`.dockerignore`:
```
.git
.venv
venv
**/__pycache__
*.pyc
.env
**/.env
delta_warehouse
artifacts
hadoop
notebooks
docs
.ipynb_checkpoints
deploy/casaos/_local
*.log
```
`.gitattributes`:
```
*.sh text eol=lf
```

- [ ] **Step 2: Build it**

Run: `docker build -f docker/Dockerfile -t finaimine-data:spark-3.5.3 .`
Expected: `naming to docker.io/library/finaimine-data:spark-3.5.3` and no errors.

- [ ] **Step 3: Check what's inside**
```
docker run --rm finaimine-data:spark-3.5.3 python -c "import pyspark, pandas, numpy, deltalake, delta; print(pyspark.__version__, pandas.__version__, numpy.__version__)"
docker run --rm finaimine-data:spark-3.5.3 java -version
docker run --rm finaimine-data:spark-3.5.3 sh -c "ls $SPARK_HOME/jars | grep -E '^delta-'"
docker run --rm finaimine-data:spark-3.5.3 python -m pytest -q
```
Expected, in order:
- `3.5.3 2.2.x 1.26.x`
- `openjdk version "17…`
- `delta-spark_2.12-3.2.1.jar` and `delta-storage-3.2.1.jar`
- every unit test passes (Spark tests deselected)

- [ ] **Step 4: Commit**
```
git add docker/ .dockerignore .gitattributes
git commit -m "build: single finaimine-data image (Python 3.12, JDK 17, Spark 3.5.3, Delta 3.2.1 jars baked)"
```

---

### Task 4: The compose stack

**Files:**
- Create: `deploy/casaos/docker-compose.yml`, `deploy/casaos/.env.example`
- Modify: `.gitignore` (add `deploy/casaos/_local/`)

**Interfaces:**
- Produces: services `spark-master` (hostname `spark-master`, RPC `spark://spark-master:7077`, UI 9080), `spark-worker` (UI 9081), `spark-history` (UI 9180) and `pipeline` (run-only, wrapped in `flock` on `/data/state/locks/writer.lock`, live UI 9041). Also the YAML anchors `x-finaimine` and `base-env`, which NEW_PLAN_03 reuses for `finaimine-jobs`.

- [ ] **Step 1: Write `deploy/casaos/docker-compose.yml`**
```yaml
name: finaimine

x-finaimine: &finaimine
  image: finaimine-data:spark-3.5.3
  env_file: .env
  environment: &base-env
    TZ: Asia/Kolkata
    SPARK_PUBLIC_DNS: ${SERVER_HOST:-localhost}
  volumes:
    - ${FINAIMINE_WAREHOUSE_DIR:-/DATA/FinAiMine/delta_warehouse}:/data/delta_warehouse
    - ${FINAIMINE_STATE_DIR:-/DATA/AppData/finaimine}:/data/state
  networks: [finaimine]

services:
  spark-master:
    <<: *finaimine
    build:
      context: ../..
      dockerfile: docker/Dockerfile
    hostname: spark-master
    command: ["spark-class", "org.apache.spark.deploy.master.Master",
              "--host", "spark-master", "--port", "7077", "--webui-port", "9080"]
    environment:
      <<: *base-env
      SPARK_DAEMON_MEMORY: ${SPARK_DAEMON_MEMORY:-512m}
    ports: ["9080:9080"]
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost:9080/json/"]
      interval: 30s
      timeout: 5s
      retries: 5

  spark-worker:
    <<: *finaimine
    hostname: spark-worker
    depends_on:
      spark-master: { condition: service_healthy }
    command: ["spark-class", "org.apache.spark.deploy.worker.Worker",
              "--cores", "${SPARK_WORKER_CORES:-2}", "--memory", "${SPARK_WORKER_MEMORY:-3g}",
              "--webui-port", "9081", "--work-dir", "/data/state/spark-work",
              "spark://spark-master:7077"]
    environment:
      <<: *base-env
      SPARK_DAEMON_MEMORY: ${SPARK_DAEMON_MEMORY:-512m}
      SPARK_WORKER_OPTS: "-Dspark.worker.cleanup.enabled=true -Dspark.worker.cleanup.appDataTtl=86400"
    ports: ["9081:9081"]
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost:9081/json/"]
      interval: 30s
      timeout: 5s
      retries: 5

  spark-history:
    <<: *finaimine
    hostname: spark-history
    command: ["spark-class", "org.apache.spark.deploy.history.HistoryServer"]
    environment:
      <<: *base-env
      SPARK_DAEMON_MEMORY: ${SPARK_DAEMON_MEMORY:-512m}
      SPARK_HISTORY_OPTS: >-
        -Dspark.history.fs.logDirectory=file:///data/state/spark-events
        -Dspark.history.ui.port=9180
        -Dspark.history.fs.cleaner.enabled=true
        -Dspark.history.fs.cleaner.maxAge=30d
    ports: ["9180:9180"]
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost:9180/"]
      interval: 30s
      timeout: 5s
      retries: 5

  pipeline:
    <<: *finaimine
    profiles: ["manual"]
    depends_on:
      spark-master: { condition: service_healthy }
      spark-worker: { condition: service_started }
    entrypoint: ["/usr/bin/tini", "--", "sh", "/app/docker/entrypoint.sh",
                 "flock", "--wait", "600", "/data/state/locks/writer.lock"]
    command: ["python", "run_pipeline.py"]
    environment:
      <<: *base-env
      DELTA_ENGINE: spark
      DELTA_WAREHOUSE_PATH: /data/delta_warehouse
      ARTIFACTS_DIR: /data/state/artifacts/models
      SPARK_MASTER: spark://spark-master:7077
      SPARK_MASTER_UI_URL: http://spark-master:9080
      SPARK_DRIVER_HOST: auto
      SPARK_DRIVER_BIND_ADDRESS: 0.0.0.0
      SPARK_UI_PORT: "9041"
      SPARK_DRIVER_MEMORY: ${SPARK_DRIVER_MEMORY:-1g}
      SPARK_EXECUTOR_MEMORY: ${SPARK_EXECUTOR_MEMORY:-2g}
      SPARK_SHUFFLE_PARTITIONS: ${SPARK_SHUFFLE_PARTITIONS:-8}
      SPARK_EVENT_LOG_DIR: file:///data/state/spark-events
    ports: ["9041:9041"]

networks:
  finaimine: {}

x-casaos:
  architectures: [amd64, arm64]
  main: spark-master
  category: Developer
  title: { en_us: FinAiMine }
  tagline: { en_us: Spark + Delta warehouse for Indian stocks }
  port_map: "9080"
  scheme: http
  index: /
```

- [ ] **Step 2: Write `deploy/casaos/.env.example`**
```
# ---- Where the data lives on the host ----
FINAIMINE_WAREHOUSE_DIR=/DATA/FinAiMine/delta_warehouse
FINAIMINE_STATE_DIR=/DATA/AppData/finaimine
# The server's LAN IP or hostname (used in links inside Spark's UIs). Local test: localhost
SERVER_HOST=192.168.1.50

# ---- Sizing for a 12 GB / 4-core server (see Task 7 step 2 in NEW_PLAN_01) ----
SPARK_DAEMON_MEMORY=512m
SPARK_WORKER_CORES=3
SPARK_WORKER_MEMORY=4g
SPARK_EXECUTOR_MEMORY=3g
SPARK_DRIVER_MEMORY=1536m
SPARK_SHUFFLE_PARTITIONS=6

# ---- Optional data API keys (see NEW_PLAN_02). Leave empty. ----
NEWSAPI_KEY=
FMP_KEY=
```
Add `deploy/casaos/_local/` to `.gitignore`.

- [ ] **Step 3: Bring it up locally (Docker Desktop on this PC)**

Create `deploy/casaos/.env` from the example, changing these values: `FINAIMINE_WAREHOUSE_DIR=./_local/delta_warehouse`, `FINAIMINE_STATE_DIR=./_local/state`, `SERVER_HOST=localhost`, `SPARK_WORKER_CORES=2`, `SPARK_WORKER_MEMORY=2g`, `SPARK_EXECUTOR_MEMORY=1g`, `SPARK_DAEMON_MEMORY=384m`. Relative paths resolve from `deploy/casaos/`. Then:
```
cd deploy/casaos
docker compose build
docker compose up -d spark-master spark-worker spark-history
docker compose ps
curl.exe -s http://localhost:9080/json/
```
Expected:
- `docker compose ps` shows three services as `healthy`.
- The JSON contains `"aliveworkers" : 1` and `"status" : "ALIVE"`.
- http://localhost:9080, http://localhost:9081 and http://localhost:9180 open in a browser.
- `git check-ignore deploy/casaos/.env` prints the path.

- [ ] **Step 4: Commit**
```
git add deploy/casaos/docker-compose.yml deploy/casaos/.env.example .gitignore
git commit -m "feat(deploy): CasaOS compose stack with Spark master, worker, history server and pipeline runner"
```

---

### Task 5: Smoke test, Spark integration tests, maintenance script

**Files:**
- Create: `scripts/__init__.py`, `scripts/spark_smoke_test.py`, `scripts/delta_maintenance.py`, `tests/test_scripts.py`, `tests/test_spark_integration.py`
- Modify: `tests/conftest.py` (fixtures `spark_engine`, `shared_tmp_dir`)

**Interfaces:**
- Consumes: Task 2 helpers. `config.settings.SPARK_MASTER`, `DELTA_WAREHOUSE_PATH` and `TABLE_PATHS` are imported by name into each script, so tests can monkeypatch them on the script module.
- Produces:
  - `scripts.spark_smoke_test.alive_workers(master_ui_url: str, timeout_s: float = 3.0) -> int | None`: GET `{master_ui_url}/json/` and return its `aliveworkers` field, or `None` if the master can't be reached.
  - `scripts.spark_smoke_test.main() -> int`:
    1. If `SPARK_MASTER` starts with `spark://`, check the workers via env `SPARK_MASTER_UI_URL` (default `http://spark-master:9080`):
       - `None`: print `Spark master UI not reachable at <url>` and return `2`.
       - `0`: print `No ALIVE Spark workers` and return `2`.
    2. Write 3 rows to `<DELTA_WAREHOUSE_PATH>/_smoke/<run_id>` with `write_delta_table`.
    3. `upsert_delta_table` one changed row and one new row on `key_cols=["ticker"]`.
    4. Read the table back with `deltalake.DeltaTable(...).to_pandas()` and check there are 4 rows and the changed value.
    5. Delete the folder, print `SMOKE OK spark=<version> rows=4` and return `0`.

    Any exception prints `SMOKE FAILED: <error>` and returns `1`.
  - `scripts.delta_maintenance.main(retain_hours: int = 168) -> int`: for each `TABLE_PATHS` entry that has a `_delta_log`, run `DeltaTable.forPath(spark, path).optimize().executeCompaction()`, then `.vacuum(retain_hours)`, and print `<name>: optimized, vacuumed`. Missing tables print `<name>: skipped (no table)`. It keeps going after a failure, and returns `1` if any table failed, else `0`.
  - Both modules end with `if __name__ == "__main__": sys.exit(main())`, so they run as `python -m scripts.<name>`.

- [ ] **Step 1: Write the failing tests**

`tests/conftest.py` additions:
- `spark_engine`: monkeypatches `config.spark_config.DELTA_ENGINE` to `"spark"`, and skips the test unless `SPARK_MASTER` starts with `spark://`.
- `shared_tmp_dir`: yields `Path(DELTA_WAREHOUSE_PATH) / "_pytest" / uuid4().hex` (created first, removed afterwards). Use it instead of `tmp_path` for Spark tests (D13).

`tests/test_scripts.py`:
```python
def test_smoke_reports_no_workers(monkeypatch, capsys):
    monkeypatch.setattr(spark_smoke_test, "SPARK_MASTER", "spark://spark-master:7077")
    monkeypatch.setattr(spark_smoke_test, "alive_workers", lambda url, timeout_s=3.0: 0)
    assert spark_smoke_test.main() == 2
    assert "No ALIVE Spark workers" in capsys.readouterr().out
```
`tests/test_spark_integration.py` (`pytestmark = pytest.mark.spark`):
```python
def test_spark_write_then_deltalake_read(spark_engine, shared_tmp_dir):
    df = pd.DataFrame({"ticker": ["^NSEI", "M&M.NS", "BAJAJ-AUTO.NS"],
                       "date": ["2026-11-30"] * 3,
                       "close": [1.0, np.nan, 3.0],
                       "note": [None, None, None]})
    path = str(shared_tmp_dir / "rt")
    write_delta_table(df, path, partition_by=["ticker"])
    dt = DeltaTable(path)
    back = dt.to_pandas()
    assert sorted(back["ticker"]) == sorted(df["ticker"])
    assert back["note"].isna().all()
    assert back.loc[back["ticker"] == "M&M.NS", "close"].isna().all()
    assert dt.protocol().min_reader_version == 1

def test_spark_upsert_updates_inserts_and_dedupes(spark_engine, shared_tmp_dir):
    path = str(shared_tmp_dir / "up")
    upsert_delta_table(pd.DataFrame({"k": ["a", "b"], "v": [1.0, 2.0]}), path, key_cols=["k"])
    upsert_delta_table(pd.DataFrame({"k": ["b", "b", "c"], "v": [20.0, 21.0, 3.0]}), path, key_cols=["k"])
    out = read_delta_table(path).sort_values("k")
    assert out["v"].tolist() == [1.0, 21.0, 3.0]
    assert DeltaTable(path).history(1)[0]["operation"] == "MERGE"
```

- [ ] **Step 2: Run the unit test and confirm it fails**

Run: `.\.venv\Scripts\python -m pytest tests/test_scripts.py -q`
Expected: FAIL with `ModuleNotFoundError: No module named 'scripts'`

- [ ] **Step 3: Implement `scripts/__init__.py` (empty), `scripts/spark_smoke_test.py` and `scripts/delta_maintenance.py`**

- [ ] **Step 4: Rebuild the image and run everything against the local cluster**
```
cd deploy/casaos
docker compose build
docker compose up -d spark-master spark-worker spark-history
docker compose run --rm pipeline python -m pytest -m spark -q
docker compose run --rm pipeline python -m scripts.spark_smoke_test
docker compose stop spark-worker
docker compose run --rm --no-deps pipeline python -m scripts.spark_smoke_test
docker compose start spark-worker
```
Expected:
- `2 passed`
- `SMOKE OK spark=3.5.3 rows=4`
- With the worker stopped: exit code 2 and `No ALIVE Spark workers`
- http://localhost:9180 lists the finished runs (app name `FinAIMine`).

- [ ] **Step 5: Commit**
```
git add scripts/ tests/
git commit -m "feat(scripts): Spark smoke test, Delta maintenance, Spark integration tests"
```

---

### Task 6: Run the real pipeline on the local stack, check Windows still works, update README

**Files:**
- Modify: `README.md` (new section "Run on the CasaOS server (Spark)")

- [ ] **Step 1: Run the pipeline on a few tickers through the cluster**
```
cd deploy/casaos
docker compose run --rm pipeline python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news
docker compose run --rm pipeline python -m scripts.delta_maintenance
```
Expected:
- The first run ends with `PIPELINE COMPLETE`.
- `_delta_log` folders exist under `deploy/casaos/_local/delta_warehouse/bronze/prices`, `silver/prices` and `gold/stock_features`.
- The QA step flags nothing new compared with a Windows run.
- Maintenance prints one line per table and exits 0.

- [ ] **Step 2: Read Gold from Windows with `deltalake`**

Run: `.\.venv\Scripts\python -c "from deltalake import DeltaTable; print(len(DeltaTable(r'deploy/casaos/_local/delta_warehouse/gold/stock_features').to_pandas()))"`
Expected: a positive number.

- [ ] **Step 3: Windows regression (no Spark)**

With `DELTA_ENGINE` unset, run: `.\.venv\Scripts\python run_pipeline.py --tickers RELIANCE.NS,^NSEI --skip-news`
Expected: `PIPELINE COMPLETE`, with no `SparkSession` or Ivy download lines in the output.

- [ ] **Step 4: Add the README section** (6–10 lines): link to this plan; the compose file path; a ports table (9080 master, 9081 worker, 9180 history, 9041 live UI of CLI runs); and "Windows dev keeps using `deltalake`; only the server writes the shared warehouse."

- [ ] **Step 5: Commit**
```
git add README.md
git commit -m "docs: how to run the pipeline on the CasaOS Spark cluster"
```

---

### Task 7 (👤 Owner): Deploy to the CasaOS server

- [ ] **1. Check the server** (SSH in):
```bash
lsb_release -ds; uname -m; nproc; free -h; df -h /DATA
docker version --format '{{.Server.Version}}'; docker compose version
sudo ss -tulpn | grep -E ':(8090|9040|9041|9080|9081|9180)\b' || echo "ports free"
```
Expect: Ubuntu 24.04, `x86_64`, `nproc` = 4, about 11.6 GiB total memory, Docker 24+ with Compose v2, `ports free`, and at least 10 GB free on `/DATA`. If a port is taken, change both numbers of that port in the compose file.

- [ ] **2. Choose sizing** for `deploy/casaos/.env`. Your server (12 GB, 4 cores) uses the first row, which is what `.env.example` already contains:

| Server | `SPARK_DAEMON_MEMORY` | `SPARK_WORKER_MEMORY` | `SPARK_EXECUTOR_MEMORY` | `SPARK_DRIVER_MEMORY` | `SPARK_WORKER_CORES` | `SPARK_SHUFFLE_PARTITIONS` |
|---|---|---|---|---|---|---|
| **12 GB, 4 cores (this server)** | 512m | 4g | 3g | 1536m | 3 | 6 |
| 8 GB | 512m | 3g | 2g | 1g | `nproc` − 1 | 2 × cores |
| 16 GB or more | 1g | 8g | 6g | 2g | `nproc` − 1 | 2 × cores |

Executor memory must be no more than worker memory.

**Memory budget on this server while a job runs:** ~3 GB your other apps already use + about 1 GB for the three Spark services + up to 3.4 GB for the executor + about 2.5 GB for the driver (JVM + Python/pandas) ≈ 10 GB of 11.6 GB. When no job is running, Spark needs about 1 GB. If `free -h` ever shows swap in use during a run, set `SPARK_EXECUTOR_MEMORY=2g` and `SPARK_WORKER_MEMORY=3g`, then `docker compose up -d`.

- [ ] **3. Create the folders**
```bash
sudo mkdir -p /DATA/FinAiMine/delta_warehouse /DATA/AppData/finaimine /DATA/AppData/finaimine-src
sudo chown -R 1000:1000 /DATA/FinAiMine /DATA/AppData/finaimine /DATA/AppData/finaimine-src
```

- [ ] **4. Get the code**
```bash
command -v git || sudo apt-get install -y git
git clone <your GitHub repo URL> /DATA/AppData/finaimine-src
```
Run `git remote -v` on your PC to see the URL. For a private repo, use a GitHub personal access token as the password.

- [ ] **5. Configure**
```bash
cd /DATA/AppData/finaimine-src/deploy/casaos
cp .env.example .env
nano .env      # SERVER_HOST = the server's LAN IP; sizing from step 2
```

- [ ] **6. Build and start**
```bash
docker compose build
docker compose up -d spark-master spark-worker spark-history
docker compose ps
```

- [ ] **7. Look at it**: `http://<server-ip>:9080` shows "Alive Workers: 1"; `:9081` shows the worker; `:9180` shows the History Server.

- [ ] **8. Smoke test**: `docker compose run --rm pipeline python -m scripts.spark_smoke_test` → `SMOKE OK`

- [ ] **9. First full load** (the first run backfills 5 years, so it takes a while):
```bash
docker compose run --rm pipeline python run_pipeline.py
docker compose run --rm pipeline python run_pipeline.py --train
```
Expect `PIPELINE COMPLETE` both times.

- [ ] **10. Give Windows read-only access**
  - CasaOS → **Files** → open `/DATA/FinAiMine` → right-click `delta_warehouse` → **Share**.
  - Windows → File Explorer → `\\<server-ip>` → right-click `delta_warehouse` → **Map network drive** → `W:`.
  - Point **FinAiMine-AI**'s `.env` (and any notebook you run) at `DELTA_WAREHOUSE_PATH=W:/`. Use the drive letter, not a `\\server` path. Keep **this repo's** Windows `.env` on `./delta_warehouse`, so a Windows run can never write to the server's warehouse.
  - If CasaOS Files can't share that folder, use Samba directly: `sudo apt-get install -y samba`, add the block below to `/etc/samba/smb.conf`, then run `sudo smbpasswd -a <your-linux-user>` and `sudo systemctl restart smbd`.
```ini
[delta_warehouse]
   path = /DATA/FinAiMine/delta_warehouse
   read only = yes
   guest ok = no
   valid users = <your-linux-user>
```

- [ ] **11. Updating later**
```bash
cd /DATA/AppData/finaimine-src && git pull
cd deploy/casaos && docker compose build && docker compose up -d
```

- [ ] **12. CasaOS dashboard note**: containers started from the command line may appear in CasaOS with limited controls. Manage this stack with the commands above. Importing the compose file through CasaOS's "Install a customized app" may refuse the `build:` section; that's fine, because you don't need it.

**Done when:**
- The master UI shows 1 ALIVE worker, and the History Server lists the smoke test and the first pipeline run.
- `docker compose run --rm pipeline python -m pytest -m spark -q` passes on the server.
- Gold tables open from Windows via `W:` with `deltalake`.
- After `sudo reboot`, the three Spark services come back on their own.

---

## Growing later (not part of this plan)

- **More workers on the same box:** copy the `spark-worker` service as `spark-worker-2` with UI port 9082 (same image, same mounts).
- **Workers on another machine:** the warehouse must move to shared storage (NFS) or object storage (MinIO/S3 with `hadoop-aws`), because every executor has to see the same path. This needs its own plan.
- **Spark 4 / Delta 4** (Scala 2.13, newer pandas): its own plan.
- **JupyterLab on the server** from the same image: its own plan.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Job hangs with "Initial job has not accepted any resources" | Executor memory is bigger than worker memory, or the worker can't reach the driver | Lower `SPARK_EXECUTOR_MEMORY`. The driver container needs `SPARK_DRIVER_HOST=auto` and `SPARK_DRIVER_BIND_ADDRESS=0.0.0.0`. |
| `Python in worker has different version` | A service isn't using the project image | Every service must use `finaimine-data:spark-3.5.3` |
| `ClassNotFoundException: io.delta.sql.DeltaSparkSessionExtension` | The Delta jars aren't in the image | Rebuild; check `ls $SPARK_HOME/jars \| grep delta` |
| `FileNotFoundException` on an executor | The table path isn't under `/data` | Every Delta path must be under `/data/delta_warehouse` (D13) |
| `Permission denied` under `/data` | Host folders aren't owned by uid 1000 | `sudo chown -R 1000:1000 /DATA/FinAiMine /DATA/AppData/finaimine` |
| `port is already allocated` | Another CasaOS app uses that port | Change both numbers of that port in the compose file |
| `flock` waits, then exits | Another write job is running | Wait for it; check the job app or `docker ps` |
| History Server is empty | `SPARK_EVENT_LOG_DIR` isn't set on the driver | Set it on the `pipeline` / `finaimine-jobs` service |
| pandas / Arrow conversion errors | pandas 3 or NumPy 2 got into the image | Check the build used `-c constraints.txt` |
| `sh: 1: set: Illegal option -` | `entrypoint.sh` has CRLF line endings | `.gitattributes` must be committed; re-checkout the file and rebuild |
