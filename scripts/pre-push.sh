#!/bin/sh
# Block direct pushes to main. Land work via PR merge (gh pr merge) instead.
# Install: ln -sf ../../scripts/pre-push.sh .git/hooks/pre-push
while read -r local_ref _ remote_ref _; do
  case "$remote_ref" in
    refs/heads/main|refs/heads/master)
      echo "BLOCKED: direct push to $remote_ref. Open a PR and merge it instead (gh pr merge)." >&2
      exit 1
      ;;
  esac
done
exit 0
