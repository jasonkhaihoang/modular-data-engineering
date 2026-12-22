#!/bin/sh
# Local pre-commit hygiene guard: whitespace errors / conflict markers in staged diff.
# Install: ln -sf ../../scripts/pre-commit.sh .git/hooks/pre-commit
set -eu
git diff --cached --check
