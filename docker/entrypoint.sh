#!/bin/sh
# Make sure the shared state folders exist, size Spark for this machine, then run the container's command.
set -eu
mkdir -p /data/state/spark-events /data/state/spark-work /data/state/locks \
         /data/state/logs /data/state/artifacts/models /data/state/notebook_runs

# SPARK_WORKER_CORES, SPARK_*_MEMORY and SPARK_SHUFFLE_PARTITIONS: explicit settings win, then the image's
# build defaults, then FINAIMINE_PROFILE (auto = measured from this host). See config/resources.py.
sizing="$(python -m config.resources --shell)"   # an assignment, so set -e stops on a bad setting
eval "$sizing"

exec "$@"
