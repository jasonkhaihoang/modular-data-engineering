# Plans and workflow — modular-data-engineering

## Implementation plans

Plans are the implementer's build plan: build order, worktrees, per-AC
verification. Approval-relevant scaffolding/topology decisions go in the ticket
body or design doc, not the plan.

- Keep ephemeral implementation plans in a dedicated plans folder, separate
  from canonical docs under `docs/design`.
- One branch per fix slice; each slice: `pytest tests/` green + `make run-shipping`
  smoke before merge.
- Direct push to `main` is blocked — open a PR and merge it.

## Tooling

Keep workflows tool-agnostic; any specific tool is optional, never required.
