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
    ARTIFACTS_DIR=/data/state/artifacts/models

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

RUN groupadd -g 1000 app && useradd -u 1000 -g 1000 -m app \
 && mkdir -p /data/state /data/delta_warehouse && chown -R app:app /data \
 && chown app:app /app
COPY --chown=app:app . /app
USER app

ENTRYPOINT ["/usr/bin/tini", "--", "sh", "/app/docker/entrypoint.sh"]
CMD ["python", "-c", "print('finaimine-data image: choose a command in deploy/casaos/docker-compose.yml')"]
