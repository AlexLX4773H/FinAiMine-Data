#!/bin/sh
# Make sure the shared state folders exist, then run the container's command.
set -eu
mkdir -p /data/state/spark-events /data/state/spark-work /data/state/locks \
         /data/state/logs /data/state/artifacts/models
exec "$@"
