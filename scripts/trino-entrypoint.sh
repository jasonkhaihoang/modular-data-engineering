#!/usr/bin/env bash
# Render Trino catalog templates from environment and launch Trino.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
"$SCRIPT_DIR/render-trino-catalogs.sh"
exec /usr/lib/trino/bin/launcher run --etc-dir "${TRINO_ETC_DIR:-/etc/trino}"
