#!/usr/bin/env bash
# Generate both domains' Cube models from semantic/<domain>/ Ossie inputs and
# start the local semantic stack (UC + read-only Trino + shared Cube).
# Generated models under build/cube/model are build/start artifacts (gitignored).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-$REPO_ROOT/.venv/bin/python}"
ENV="${ENV:-dev}"
DOMAINS="${SEMANTIC_DOMAINS:-shipping finance}"

cd "$REPO_ROOT"
export PYTHONPATH="$REPO_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"

for domain in $DOMAINS; do
  "$PYTHON_BIN" -m data_platform.semantic generate --domain "$domain" --env "$ENV"
done

"$REPO_ROOT/scripts/worktree-compose.sh" up -d unitycatalog trino cube
