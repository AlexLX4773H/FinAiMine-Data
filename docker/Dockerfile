# syntax=docker/dockerfile:1
# One image for every FinAiMine container: Spark master, worker, history server,
# command-line pipeline runs and (NEW_PLAN_03) the job app.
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
    ARTIFACTS_DIR=/data/state/artifacts/models \
    CONFIG_STORE_PATH=/data/config \
    PYTHONPATH=/app

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      openjdk-17-jre-headless procps curl tini tzdata util-linux ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

WORKDIR /app
COPY requirements.txt requirements-dev.txt docker/constraints.txt ./
RUN pip install -r requirements-dev.txt -c constraints.txt \
 && python -c "import numpy, pandas, pyarrow, deltalake, pyspark, delta; from distutils.version import LooseVersion"

# Bake the Delta jars into PySpark's jar folder: no Maven download when a job starts.
RUN JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
 && curl -fsSL -o "$JARS/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar" \
      "https://repo1.maven.org/maven2/io/delta/delta-spark_${SCALA_BINARY}/${DELTA_VERSION}/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar" \
 && curl -fsSL -o "$JARS/delta-storage-${DELTA_VERSION}.jar" \
      "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"

ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# The user the containers run as. On a Linux PC whose user isn't 1000, build with
#   --build-arg APP_UID=$(id -u) --build-arg APP_GID=$(id -g)
# so the bind-mounted data folders stay writable. (Windows / Docker Desktop: keep the defaults.)
ARG APP_UID=1000
ARG APP_GID=1000
RUN groupadd -o -g "${APP_GID}" app && useradd -o -u "${APP_UID}" -g "${APP_GID}" -m app \
 && mkdir -p /data/state /data/delta_warehouse /data/config && chown -R app:app /data \
 && chown app:app /app
COPY --chown=app:app . /app
# Every IPython kernel (JupyterLab, notebook runs) gets a lazy `spark` and %%sql: workspace/notebook_helpers.py
RUN install -d -o app -g app /home/app/.ipython /home/app/.ipython/profile_default \
      /home/app/.ipython/profile_default/startup \
 && install -o app -g app -m 644 /app/docker/ipython_startup.py \
      /home/app/.ipython/profile_default/startup/00-finaimine.py \
 && mkdir -p /data/notebooks && chown app:app /data/notebooks

# Resource defaults baked into the image (after the copy, so changing one doesn't re-run pip).
# Empty = decide when the container starts. Runtime settings (.env, CasaOS) still win over these.
#   FINAIMINE_PROFILE: auto (measure the host) | server-12g | laptop-32g
#   FINAIMINE_CPUS / FINAIMINE_MEMORY: what "auto" may use in total, e.g. 8 / 16g
#   SPARK_*: fixed sizes, e.g. --build-arg SPARK_WORKER_MEMORY=6g
ARG FINAIMINE_PROFILE=auto
ARG FINAIMINE_CPUS=
ARG FINAIMINE_MEMORY=
ARG SPARK_WORKER_CORES=
ARG SPARK_WORKER_MEMORY=
ARG SPARK_EXECUTOR_MEMORY=
ARG SPARK_DRIVER_MEMORY=
ARG SPARK_DAEMON_MEMORY=
ARG SPARK_SHUFFLE_PARTITIONS=
ARG INTERACTIVE_SPARK_CORES=
ARG INTERACTIVE_SPARK_MEMORY=
RUN mkdir -p /etc/finaimine \
 && printf '%s\n' "# Written by docker build from --build-arg; see config/resources.py" \
      "FINAIMINE_PROFILE=${FINAIMINE_PROFILE}" \
      "FINAIMINE_CPUS=${FINAIMINE_CPUS}" \
      "FINAIMINE_MEMORY=${FINAIMINE_MEMORY}" \
      "SPARK_WORKER_CORES=${SPARK_WORKER_CORES}" \
      "SPARK_WORKER_MEMORY=${SPARK_WORKER_MEMORY}" \
      "SPARK_EXECUTOR_MEMORY=${SPARK_EXECUTOR_MEMORY}" \
      "SPARK_DRIVER_MEMORY=${SPARK_DRIVER_MEMORY}" \
      "SPARK_DAEMON_MEMORY=${SPARK_DAEMON_MEMORY}" \
      "SPARK_SHUFFLE_PARTITIONS=${SPARK_SHUFFLE_PARTITIONS}" \
      "INTERACTIVE_SPARK_CORES=${INTERACTIVE_SPARK_CORES}" \
      "INTERACTIVE_SPARK_MEMORY=${INTERACTIVE_SPARK_MEMORY}" \
      > /etc/finaimine/build.env \
 && env -i PATH="$PATH" python -m config.resources --check
# Spark UIs: no kill links (the defaults file is read by every Spark process in the image).
RUN install -d "$SPARK_HOME/conf" \
 && install -m 644 /app/docker/spark-defaults.conf "$SPARK_HOME/conf/spark-defaults.conf"
# The image runs as app. Only finaimine-jobs overrides this (compose "user: 0:0") and its entrypoint drops back to app.
USER app

ENTRYPOINT ["/usr/bin/tini", "--", "sh", "/app/docker/entrypoint.sh"]
CMD ["python", "-c", "print('finaimine-data image: choose a command in deploy/casaos/docker-compose.yml')"]
