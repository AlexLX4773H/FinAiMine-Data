#!/bin/sh
# Make sure the shared state folders exist, size Spark for this machine, then run the container's command.
set -eu

# finaimine-jobs starts as root (compose: user "0:0") so PID 1's environment, which holds the login secrets,
# is unreadable to code running as app. Drop to app before creating anything, so nothing is root-owned.
if [ "$(id -u)" = 0 ]; then exec env HOME=/home/app USER=app setpriv --reuid=app --regid=app --init-groups sh "$0" "$@"; fi

mkdir -p /data/state/spark-events /data/state/spark-work /data/state/locks \
         /data/state/logs /data/state/artifacts/models /data/state/notebook_runs

# SPARK_WORKER_CORES, SPARK_*_MEMORY and SPARK_SHUFFLE_PARTITIONS: explicit settings win, then the image's
# build defaults, then FINAIMINE_PROFILE (auto = measured from this host). See config/resources.py.
sizing="$(python -m config.resources --shell)"   # an assignment, so set -e stops on a bad setting
eval "$sizing"

exec "$@"
