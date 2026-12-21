#!/usr/bin/env bash
# Start the Spark Thrift Server (Delta extensions) — used by the Compose service
# and local dev. Requires Spark 4 / Java 17 and network access on first run to
# resolve the Delta jars into .dbt_deps/ivy.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="${PYTHONPATH:-$PWD/src}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
exec "$PYTHON_BIN" -m data_platform.io.thriftserver
