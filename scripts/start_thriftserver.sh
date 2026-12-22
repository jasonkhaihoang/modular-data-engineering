#!/usr/bin/env bash
# Start the Spark Thrift Server (Delta extensions) — used by the Compose service
# and local dev. Requires Spark 4 / Java 17 and network access on first run to
# resolve the Delta jars into .dbt_deps/ivy.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="${PYTHONPATH:-$PWD/src}"
# The apache/spark image ships PySpark under /opt/spark/python (not site-packages).
if [ -d /opt/spark/python ]; then
  export PYTHONPATH="$PYTHONPATH:/opt/spark/python"
  for py4j in /opt/spark/python/lib/py4j-*-src.zip; do
    [ -e "$py4j" ] && export PYTHONPATH="$PYTHONPATH:$py4j"
  done
fi
PYTHON_BIN="${PYTHON_BIN:-python3}"
exec "$PYTHON_BIN" -m data_platform.io.thriftserver
