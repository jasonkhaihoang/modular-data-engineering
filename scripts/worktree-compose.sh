#!/usr/bin/env bash
# Canonical Compose entrypoint for worktrees.
#
# In the main checkout this delegates to normal Compose. In a linked worktree it:
#   - assigns a worktree-specific COMPOSE_PROJECT_NAME (mde-wt-<worktree>),
#   - injects docker-compose.worktree.yml with alternate host ports,
#   - refuses to start a second heavy stack while another stack is running,
#     unless ALLOW_CONCURRENT_STACKS=1 is set explicitly.
#
# Usage:
#   scripts/worktree-compose.sh --project-name
#   scripts/worktree-compose.sh up -d unitycatalog trino
#   scripts/worktree-compose.sh --profile streaming up -d kafka apicurio
#   scripts/worktree-compose.sh down
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
GIT_DIR_RAW="$(git -C "$REPO_ROOT" rev-parse --git-dir 2>/dev/null || true)"
GIT_COMMON_RAW="$(git -C "$REPO_ROOT" rev-parse --git-common-dir 2>/dev/null || true)"

normalize_path() {
  local path="$1"
  case "$path" in
    /*) ;;
    *) path="$REPO_ROOT/$path" ;;
  esac
  (cd "$path" 2>/dev/null && pwd -P) || printf '%s\n' "$path"
}

sanitize_name() {
  printf '%s' "$1" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9_-'
}

LINKED=0
PROJECT=""
if [ -n "$GIT_DIR_RAW" ] && [ -n "$GIT_COMMON_RAW" ]; then
  GIT_DIR="$(normalize_path "$GIT_DIR_RAW")"
  GIT_COMMON="$(normalize_path "$GIT_COMMON_RAW")"
  if [ "$GIT_DIR" != "$GIT_COMMON" ]; then
    LINKED=1
    MAIN_ROOT="$(cd "$(dirname "$GIT_COMMON")" && pwd -P)"
    MAIN_PROJECT="$(sanitize_name "$(basename "$MAIN_ROOT")")"
    SLUG="$(sanitize_name "$(basename "$REPO_ROOT")")"
    PROJECT="${COMPOSE_PROJECT_NAME:-mde-wt-${SLUG:-worktree}}"
    if [ "$PROJECT" = "$MAIN_PROJECT" ]; then
      echo "error: refusing to use the main Compose project '$PROJECT' from worktree $REPO_ROOT" >&2
      echo "unset COMPOSE_PROJECT_NAME or choose a worktree-specific project name" >&2
      exit 2
    fi
    export COMPOSE_PROJECT_NAME="$PROJECT"
    FILES="${COMPOSE_FILE:-docker-compose.yml}"
    case ":$FILES:" in
      *:docker-compose.worktree.yml:*) ;;
      *) FILES="$FILES:docker-compose.worktree.yml" ;;
    esac
    export COMPOSE_FILE="$FILES"
    export METABASE_PROTOTYPE_PORT="${METABASE_PROTOTYPE_PORT:-28090}"
  else
    MAIN_ROOT="$REPO_ROOT"
    MAIN_PROJECT="$(sanitize_name "$(basename "$MAIN_ROOT")")"
    PROJECT="${COMPOSE_PROJECT_NAME:-$MAIN_PROJECT}"
  fi
else
  MAIN_ROOT="$REPO_ROOT"
  MAIN_PROJECT="$(sanitize_name "$(basename "$MAIN_ROOT")")"
  PROJECT="${COMPOSE_PROJECT_NAME:-$MAIN_PROJECT}"
fi

if [ "${1:-}" = "--project-name" ]; then
  printf '%s\n' "$PROJECT"
  exit 0
fi

# Resource guard: the local stack is sized for one active stack (4 vCPU / 6 GB
# Docker Desktop). Refuse starting another stack from a worktree unless the
# operator explicitly overrides this.
if [ "$LINKED" = 1 ] && [ "${ALLOW_CONCURRENT_STACKS:-0}" != "1" ]; then
  STARTING=0
  for arg in "$@"; do
    case "$arg" in
      up|start|run) STARTING=1 ;;
    esac
  done
  if [ "$STARTING" = 1 ] && command -v docker >/dev/null 2>&1; then
    CONFLICTS="$(
      docker ps --format '{{.Label "com.docker.compose.project"}}|{{.Label "com.docker.compose.service"}}' 2>/dev/null \
        | awk -F'|' -v current="$PROJECT" '
          BEGIN {
            split("unitycatalog trino cube superset grafana spark-thriftserver spark-thriftserver-finance kafka apicurio debezium oltp-shipping oltp-finance airflow-webserver metabase", heavy, " ")
            for (i in heavy) heavy_service[heavy[i]] = 1
          }
          $1 != "" && $1 != current && heavy_service[$2] { print $1 }
        ' \
        | sort -u \
        | tr '\n' ' ' \
        | sed 's/[[:space:]]*$//'
    )"
    if [ -n "$CONFLICTS" ]; then
      echo "error: refusing to start a second Compose stack from worktree $REPO_ROOT." >&2
      echo "active stack(s): $CONFLICTS" >&2
      echo "The local Docker budget supports one shared service stack at a time." >&2
      echo "Stop the active stack first, or set ALLOW_CONCURRENT_STACKS=1 to override (not recommended)." >&2
      exit 1
    fi
  fi
fi

cd "$REPO_ROOT"
exec docker compose "$@"
