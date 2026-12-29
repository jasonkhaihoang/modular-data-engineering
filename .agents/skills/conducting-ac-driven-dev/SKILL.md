---
name: conducting-ac-driven-dev
description: >-
  Conduct AC-driven delivery end to end: grill, spec, verification coverage,
  design, tickets, implement-spec, PR, land. Owns pipeline entry even for one
  stage. Skips only observational requests and no-AC mechanical changes.
  Delegates each rung to its instrument skill; holds the two human gates and
  the per-AC evidence walk.
---

# Conducting AC-Driven Development

Run the ladder in order. Each rung names its instrument — invoke it, never
paraphrase it (see [trigger-the-skill.md](references/trigger-the-skill.md)).
You hold the two human gates (🚦) and the evidence walk; the instruments play
the notes.

The one thread: **every acceptance criterion the spec promises must be provably
delivered by its verification coverage.** Without it the pipeline is
disconnected steps and an orphaned criterion falls on the floor. With it, an
orphan turns the build red. Tests are one part of verification; snapshots,
commands, mutation proofs and artifact checks count too.

Doctrine: `AGENTS.md` (thin interface, imperative shell, invariants) says what to
test; `codebase-design` supplies deeper module vocabulary;
`modularize-codebase-architecture` handles existing-code architecture refactors
at rung 2. This skill says in what order and how to prove it.

```mermaid
flowchart TB
    GQ([grill-with-docs<br/>rung 0, optional]) --> SP[to-spec<br/>rung 1a: AC-N]
    SP --> CV[verification coverage<br/>rung 1b: TC-N + checks 🚦]
    CV --> DG{master impact?}
    DG -- yes --> TD[to-design + modularize<br/>rung 2 🚦]
    DG -- no --> TK
    TD --> TK[to-tickets<br/>rung 3]
    TK --> IM[implement-spec<br/>rung 4 + plan]
    IM --> EV{evidence walk<br/>rung 5}
    EV -- gap --> IM
    EV -- green --> PR[pr<br/>rung 7]
    PR --> LD[land<br/>post-merge]
    LD --> DONE([clean tree<br/>issues closed])
    RE([re-enter<br/>any rung]) -. orient first .-> SP
    RE -. orient first .-> DG
    RE -. orient first .-> IM
```

| # | Step | Instrument | Gate |
|---|------|-----------|------|
| 0 | Shape a fuzzy idea (optional) | `grill-with-docs` | Skip if clear. |
| 1a | Functional spec + AC-N | `to-spec`, then you add AC-N | — |
| 1b | Verification coverage: test cases (`TC-N`) + non-test checks | `to-spec` coverage pass | 🚦 Human approves AC-N + coverage. |
| 2 | Design, master impact only | `to-design` + `modularize-codebase-architecture` for existing-code architecture changes | 🚦 Human approves design or skip. |
| 3 | Vertical slices → issues | `to-tickets` | One issue per slice; body lists AC-N + TC-N/verification items. |
| 4 | Plan, then implement | `implement-spec` | Per-issue worktree; write tests from `TC-N`, run coverage checks; TDD/eval-driven per tag. |
| 5 | Evidence walk per issue | — | ✅ Each AC-N: coverage item + command + observation + verdict. |
| 6 | Broader validation | Real PR | Integration / E2E / smoke. |
| 7 | Raise PR, then land | `pr`, then `land` | PR carries AC-N; post-merge close-out. |

If an instrument is unavailable, stop and report — never improvise a
replacement. The same the other way: an available instrument must actually be
invoked. Tracker-agnostic: `gh` or Linear MCP, `Blocked by #N` lines or native
edges — the load-bearing parts are stable AC-N IDs, AC-N in every issue body,
and the evidence walk.

## Rung 1b: verification coverage

Before design, turn every `AC-N` into a verification plan in the spec's sibling
`coverage/` folder. The spec is `docs/functional/<area>/<spec>/README.md`; its
coverage is `coverage/README.md`.

- `## Test cases`: each `TC-N` names its `AC-N`, the edge case, the expected
  observable outcome, and the test target(s). Cover positive, negative and
  boundary cases at the lowest altitude that proves them.
- Non-test verification mechanisms where they prove something tests cannot:
  smoke/CLI commands, snapshots/golden outputs, state/artifact assertions,
  mutation/traceability proofs, negative probes, service or manual checks.
- Tests are one part of verification; coverage owns the whole plan. Format and
  edge-case checklist: `docs/design/standard/testing.md` § Functional specs and
  verification coverage.

The human gate approves `AC-N` + coverage together. Design, tickets and
implementation consume `TC-N` and the other verification items; they never
invent expectations later. If implementation finds a gap, return here first.

## Rung 2: master impact only

Ask first: does the change touch module roles, seam/adapter boundaries,
orchestrator or entrypoints, layers, contract placement, or build order? If yes,
invoke `modularize-codebase-architecture` alongside `to-design`: modularize
supplies the current→target role assessment and candidate slice plan, then
`to-design` maps AC-N and amends the canonical doc. Stay at the design gate
before code; implementation belongs to rung 4. If no — a new transform behind
an existing seam, a new product through the existing shell — **skip to rung 3**:
no design doc, ephemeral or otherwise. Each AC-N is **mapped to** a design
element alongside its coverage; design consumes IDs, never mints them.

## Rung 4: plan, then implement

No plan is written for ticket creation (rung 3) — tickets come straight from
the spec's AC-N, verification coverage, and design mapping. The implementation
plan gate applies to code only, and it is the **implementer's build plan**, not
a design for approval: ticket order from blocking edges, worktree + branch
names, file-level changes per ticket, and the coverage commands per AC-N.
Scaffolding and topology choices that need human sign-off belong in the ticket
body at rung 3 (or the design doc at rung 2 when master-level) — by rung 4
those decisions are made and the plan only says in what order the code lands
and how each AC-N gets proven. Then one implementer per ticket, each on its own
worktree named `<abbr>-XXXX-short-description` (`<abbr>` = project
abbreviation, e.g. `MDE-0007-bronze-ingest`), each invoking the discipline
tagged at rung 3 (`TDD` or `eval-driven`; see
[eval-driven-branch.md](references/eval-driven-branch.md)). Implementers write
tests from the agreed `TC-N` and run the non-test verification items in
`coverage/`.

## Rung 5: the evidence walk

The gate is **AC-N coverage with observed evidence** — never a count, never
citation presence alone. A passing test proves the chain *exists*; it does not
prove the criterion *holds*. For each AC-N the issue claims, walk every item in
the spec's `coverage/`, state what was run and what was observed:

- **Behavioural**: run the path (CLI at each scale, pipeline end to end);
  record counts, tables, sanity numbers against what was promised.
- **Negative**: show the reject path firing live (quarantine rows with reason
  codes, breach naming contract + table) — not just unit-tested in isolation.
- **Traceability**: prove load-bearing links by mutation. Change the upstream
  artifact alone (a YAML column, a threshold) and show the downstream gate flips
  verdict with zero code changes. Bake the mutation into a regression test.
- **Discipline**: grep the cores for the forbidden (file/env/singleton access)
  and record the empty result; record suite wall-time against budget.

"42 tests pass" is a summary a checker must reject. Each criterion needs its
own line of proof: the command, the observation, the verdict.

Raise a PR once the cheap/local checks and every available verification item
pass; heavier behavior or service-backed items that require CI resources may
remain pending and must be named as pending in the PR evidence. Merge only
after every claimed `AC-N` has its required evidence observed passing — never
from a skipped or unrun check.

The gate also checks **process**: the issue is conforming only if the
implementing skill was invoked for it. Passing tests with no invocation mean
the chain was bypassed — redo through the instrument, don't wave it through.

## Rung 7: land

After merge, `land` verifies `main`, closes each delivered issue with the merge
SHA plus the per-AC-N evidence summary, files leftovers as new follow-up
issues, deletes issue worktrees/branches and the ephemeral dated doc, and
confirms a clean tree.

## Design docs: canonical vs ephemeral

Canonical docs are the standing sources implementation refers to (system view,
module map, seams, contracts, build order): stable paths, no dates, amended by
deliberate edit. Everything else is an **ephemeral dated plan**
(`docs/plans/<slug>-YYYY-MM-DD.md`): AC-N → modules + tests, useful in flight,
deleted once its AC-N verify green (keep a one-line pointer to the merge
commit in the issue body). If a second feature reaches for the same ephemeral
doc, promote the surviving insight into a canonical doc — then still delete the
original. The traceability invariant scans canonical docs only.

## The enforcement engine

`tests/unit/test_traceability.py` runs in the pytest gate. Functional specs live
at `docs/functional/<area>/<spec>/README.md`; coverage lives in the sibling
`coverage/` folder. For every AC-N and TC-N in that functional tree it asserts:
(1) the AC-N appears in a canonical design doc, (2) the AC-N appears in at
least one test name or docstring, (3) the AC-N has at least one normative TC-N
in coverage, (4) every TC-N is cited by a test, and (5) every functional spec
has `coverage/README.md` with a `## Test cases` section. **Presence, not
completeness** — one citation passes, so keep AC-defending tests in one
authoritative place per spec. Specs with no AC-N or TC-N impose no ID
constraint. Non-test verification items in coverage are checked procedurally at
rung 5 until automated coverage exists. The issue link (AC-N → tracker) is
procedural: rung 3 lists IDs in issue bodies, rung 7 carries them in the PR.
Eval-case citations in `skills/**/evals/` are not yet scanned — hold those
procedurally at rung 5.

## Entering mid-cycle

Invoke at any rung; the ladder is order + gates, not a start-from-scratch
requirement. **Orient before you act**: read the spec (AC-N present?), its
`coverage/` verification plan, the design, open issues, the touched source
files. Resume at the first rung whose output is missing or changing; gates
re-fire on what you touch (design gate on revisit; spec + coverage gate only if
AC-N or coverage changes).

Reconcile behaviour changes back to the AC-N thread, append-only on IDs:

- **New behaviour** → append a new AC-N (never renumber), add its coverage
  items, re-approve, map it, cover it.
- **Changed behaviour** → edit the text in place, keep the ID, update coverage,
  mapping and test.
- **Dropped behaviour** → mark withdrawn (never recycle), remove coverage
  mapping and test.

The invariant must be green before the feature is done — it catches whatever a
resumed entry skipped.

## AC-N and coverage authoring

Specs state behaviour ("the system must do X"), never design. Add an
`## Acceptance Criteria` section to the functional spec's `README.md`;
enumerate outputs and invariants into observable, testable criteria with stable
IDs — see the format in [references/ac-section.md](references/ac-section.md).
Then design the sibling `coverage/README.md` with `TC-N` test cases and any
non-test verification items per AC-N. IDs are the spine the invariant walks:
once published and referenced, never renumber — append. Lazily: only specs run
through this pipeline get AC-N; never back-fill the repo.
