#!/usr/bin/env bash
# Bootstrap a linked git worktree for local development.
#
# Links the main checkout's .venv into the worktree (never overwriting an
# existing one). The shared venv's editable install points at the main checkout,
# so use `make` (which exports PYTHONPATH=<worktree>/src) or set
# `PYTHONPATH="$PWD/src"` for direct `.venv/bin/python` commands.
#
# Usage: scripts/worktree-setup.sh
set -euo pipefail

worktree_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
if ! git -C "$worktree_root" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  echo "error: $worktree_root is not inside a git worktree" >&2
  exit 1
fi

git_dir="$(git -C "$worktree_root" rev-parse --git-dir)"
git_common="$(git -C "$worktree_root" rev-parse --git-common-dir)"

normalize_path() {
  local path="$1"
  case "$path" in
    /*) ;;
    *) path="$worktree_root/$path" ;;
  esac
  (cd "$path" && pwd -P)
}

git_dir="$(normalize_path "$git_dir")"
git_common="$(normalize_path "$git_common")"
main_root="$(cd "$(dirname "$git_common")" && pwd -P)"
main_venv="$main_root/.venv"

if [ ! -x "$main_venv/bin/python" ]; then
  echo "error: main checkout .venv is missing or incomplete at $main_venv" >&2
  echo "Create it in the main checkout first:" >&2
  echo "  cd $main_root && python3.11 -m venv .venv && .venv/bin/pip install -e '.[dev]'" >&2
  exit 1
fi

if [ "$worktree_root" = "$main_root" ]; then
  echo "main checkout ready: $worktree_root"
  exit 0
fi

if [ -e "$worktree_root/.venv" ] || [ -L "$worktree_root/.venv" ]; then
  if [ ! -x "$worktree_root/.venv/bin/python" ]; then
    echo "error: existing $worktree_root/.venv is not usable (missing bin/python)" >&2
    exit 1
  fi
  echo "using existing worktree .venv: $worktree_root/.venv"
else
  ln -s "$main_venv" "$worktree_root/.venv"
  echo "linked worktree .venv -> $main_venv"
fi

WORKTREE_SRC="$worktree_root/src" \
PYTHONPATH="$worktree_root/src${PYTHONPATH:+:$PYTHONPATH}" \
"$worktree_root/.venv/bin/python" -c '
import os
from pathlib import Path
import data_platform
expected = Path(os.environ["WORKTREE_SRC"]).resolve()
actual = Path(data_platform.__file__).resolve()
if expected not in actual.parents:
    raise SystemExit(
        f"worktree import failed: data_platform resolved to {actual}, expected under {expected}; "
        "check PYTHONPATH"
    )
'

echo "worktree ready: $worktree_root"
echo "python: make targets export PYTHONPATH=$worktree_root/src;"
echo "        for direct Python commands set PYTHONPATH=\"$worktree_root/src\" (shared .venv is editable-installed from the main checkout)."
echo "compose: use make or scripts/worktree-compose.sh; never run the base Compose project from this worktree."
if [ -x "$worktree_root/scripts/worktree-compose.sh" ]; then
  echo "isolated Compose project: $("$worktree_root/scripts/worktree-compose.sh" --project-name)"
fi
