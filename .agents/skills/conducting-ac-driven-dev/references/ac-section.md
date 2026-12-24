# Authoring the `## Acceptance Criteria` section

This is the format for the section you add to the functional spec's
`README.md` (`docs/functional/<area>/<spec>/README.md`) after the spec is
written. It is the spine the rest of the pipeline traces. Then design the
sibling `coverage/README.md` with `TC-N` test cases and non-test verification
items; see `docs/design/standard/testing.md` § Functional specs and verification
coverage.

## Format rules

- Heading is exactly `## Acceptance Criteria` so the invariant test can locate it.
- Each criterion is a bullet led by a bold stable ID: `**AC-1**`, `**AC-2**`, … Numbering is
  per-spec and starts at 1.
- IDs are **append-only**. Once `AC-3` is referenced in a design spec, issue, or test, never renumber
  it. New criteria get the next free number even if it reads out of logical order.
- Each criterion is a single **observable, testable behaviour** — phrased as something a thin-interface
  or shell test could assert. If you cannot imagine the test, the criterion is too vague; sharpen it.
- Derive criteria from the spec's existing `Outputs` and `Invariants`. You are enumerating and IDing
  the behavioural contract that is already there in prose — not inventing new scope.
- One criterion = one behaviour. Split compound "and" statements into separate AC-N so each can be
  defended (and falsified) independently.

## Worked example

Given a spec whose Invariants prose says *"the renderer never reports a green design when the check
could not actually run; an internal evaluation error produces `error`, not `failure`"* and whose
Outputs include *"a PR status of pass / failure / error"*, the section becomes:

```markdown
## Acceptance Criteria

- **AC-1** When the modified-model set and design declaration agree, the check emits a `pass` status.
- **AC-2** When any drift class is detected, the check emits a `failure` status naming the drift class.
- **AC-3** When the evaluator cannot run (modified set unavailable, transient failure), the check emits
  `error`, never `failure` and never `pass` — a green design is never reported for a check that did not
  run.
- **AC-4** A re-pushed PR re-runs the check from scratch; no prior `failure` or `error` is cached.
```

Each line is one behaviour, each has a stable ID, each is something a test can assert against the thin
interface `run_design_drift(...)`.

## How the IDs travel downstream

| Stage | Where AC-N appears | Checked by |
|-------|--------------------|-----------|
| Coverage (step 1b) | Sibling `coverage/README.md` declares `TC-N` test cases and non-test verification items for each AC-N | invariant test (AC-N has TC-N in coverage; TC metadata) |
| Design (step 2) | The design spec maps each AC-N to a design element / source anchor | invariant test (AC-N present in `docs/design/**`) |
| Issue (step 3) | Issue body lists the AC-N and matching TC-N/verification items the slice delivers | process (issue/PR body) |
| Test (step 4) | Test name or docstring cites the AC-N, e.g. `test_ac3_evaluator_failure_emits_error`; tests implement the agreed TC-N | invariant test (AC-N present in a test) |
| PR (step 7) | PR body carries the AC-N IDs and evidence | process |

Citing AC-N in the **test name** (not only the docstring) is preferred — it makes the grep robust and
makes a failing test name self-documenting about which criterion regressed.
