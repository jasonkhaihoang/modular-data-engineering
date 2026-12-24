# Plans and workflow — modular-data-engineering

## Implementation plans

Plans are the implementer's build plan: build order, worktrees, per-AC
verification. Approval-relevant scaffolding/topology decisions go in the ticket
body or design doc, not the plan.

- Keep ephemeral implementation plans in a dedicated plans folder, separate
  from canonical docs under `docs/design`.
- For multi-ticket work, use one integration branch and one branch per
  ticket/slice. Each slice branches from the integration branch and merges the
  current integration tip before reporting done.
- Push each finished slice branch and open a PR **into the integration branch**
  so CI validates the slice in isolation; merge only after its checks pass.
  Cheap/local checks run before opening the PR; heavier behavior/service checks
  that need CI resources may be verified by PR CI and must be green before
  merge.
- Keep a draft PR from the integration branch to `main` with closing references
  for the parent and slice tickets. Mark it ready only when all slices are
  verified; direct pushes to `main` remain blocked.
- Record verification evidence per slice in the milestone verification log
  (`docs/verification/<milestone>/README.md`) and comment the evidence on the
  ticket issue. For service-backed slices, start the Compose service platform
  and record commands, URLs, observable counts/responses, and screenshots where
  useful; service-down checks must skip cleanly. Update the integrated PR
  Evidence section from these records before marking ready.

## Tooling

Keep workflows tool-agnostic; any specific tool is optional, never required.
