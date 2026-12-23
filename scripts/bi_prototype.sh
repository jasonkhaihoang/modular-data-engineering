#!/usr/bin/env bash
# Repeatable thin BI prototype lifecycle/provisioning for the M4 visual gate (#44).
#
# Prototype services (Superset + Metabase) are opt-in via the `bi-prototype`
# Compose profile in docker-compose.prototype.yml; Metabase is never part of the
# permanent stack. The base stack (unitycatalog, trino, cube) must be up first
# (`make semantic-up` or `scripts/start_cube.sh`). Override COMPOSE_FILE to add
# an isolation override (e.g. alternate host ports) or COMPOSE_PROJECT_NAME to
# match the base stack's project.
#
# Usage:
#   scripts/bi_prototype.sh up            # build + start Superset/Metabase prototype
#   scripts/bi_prototype.sh provision [superset|metabase|both]
#   scripts/bi_prototype.sh status [superset|metabase|both]
#   scripts/bi_prototype.sh render [--domain shipping|finance] [--json]
#   scripts/bi_prototype.sh down          # stop prototype containers only
#   scripts/bi_prototype.sh cleanup       # remove prototype containers + volumes
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-$REPO_ROOT/.venv/bin/python}"
if [ ! -x "$PYTHON_BIN" ]; then
  PYTHON_BIN="${PYTHON_BIN_FALLBACK:-python3}"
fi
export PYTHONPATH="$REPO_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"

PROJECT="${COMPOSE_PROJECT_NAME:-$(basename "$REPO_ROOT")}"
COMPOSE_FILES="${COMPOSE_FILE:-docker-compose.yml:docker-compose.prototype.yml}"
COMPOSE_ARGS=()
IFS=':' read -ra _files <<< "$COMPOSE_FILES"
for file in "${_files[@]}"; do
  [ -n "$file" ] && COMPOSE_ARGS+=(-f "$file")
done

compose() {
  (cd "$REPO_ROOT" && COMPOSE_PROJECT_NAME="$PROJECT" docker compose "${COMPOSE_ARGS[@]}" --profile bi-prototype "$@")
}

PROTOTYPE_SERVICES=(superset metabase)

usage() {
  sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'
}

cmd="${1:-}"
shift || true
case "$cmd" in
  up)
    compose up -d --build "${PROTOTYPE_SERVICES[@]}"
    ;;
  provision)
    tool="${1:-both}"
    shift || true
    "$PYTHON_BIN" -m data_platform.bi provision --tool "$tool" "$@"
    ;;
  status)
    tool="${1:-both}"
    "$PYTHON_BIN" -m data_platform.bi status --tool "$tool"
    ;;
  render)
    "$PYTHON_BIN" -m data_platform.bi render "$@"
    ;;
  down)
    compose stop "${PROTOTYPE_SERVICES[@]}"
    ;;
  cleanup)
    compose rm -sf "${PROTOTYPE_SERVICES[@]}"
    # Disposable prototype metadata lived in the containers; remove any legacy
    # prototype-only scratch volumes if an earlier run created them.
    docker volume rm -f "${PROJECT}_supersetdb" "${PROJECT}_metabasedb" >/dev/null 2>&1 || true
    ;;
  *)
    usage >&2
    exit 2
    ;;
esac
