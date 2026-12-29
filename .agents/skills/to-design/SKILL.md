---
name: to-design
description: >-
  Author or amend the master architecture design from a functional spec: map
  each AC-N to a design element, place Data, Calculation, Shell, Seam, and
  Adapter roles with explicit boundaries, use codebase-design as deeper
  vocabulary, invoke modularize-codebase-architecture for existing-code
  architecture changes, and write the canonical design doc. Invoke when a spec
  is approved and needs its architecture, when the conductor reaches rung 2,
  when a feature changes module roles, seam/adapter boundaries, orchestrator
  or entrypoints, contract placement, or build order, or when the user says
  "design this," "update the architecture," or "write the design doc." Skips
  feature-local design that does not touch the master architecture — assesses
  and says so instead.
---

# To Design

Turn an approved functional spec into the master architecture design — the
canonical doc implementation refers to. This skill owns **rung 2** of the
pipeline: it consumes AC-N IDs (never mints them) and maps each one to a design
element. It composes with `codebase-design` for deeper module/interface/depth
vocabulary and with `modularize-codebase-architecture` when existing code
architecture changes: modularize supplies the current→target role assessment
and candidate slice plan; this skill maps AC-N to the design and writes the
canonical doc.

## Process

1. **Read the spec, coverage and code.** Load the functional spec's `README.md`
   (AC-N list) and its sibling `coverage/` verification plan, then read the
   implementation files the feature touches — runners, modules, existing tests,
   current design docs. Know what exists before proposing any change. A feature
   that looks new may have partial implementation; a resume may have diverged
   from the last design.

2. **Assess the blast radius.** Decide whether the change is master-level or
   feature-local:
   - *Master-level* (module roles, seam/adapter boundaries, orchestrator or
     entrypoints, contract placement, build order, new layers or adapters):
     invoke `modularize-codebase-architecture` for the existing-code current→
     target role assessment and candidate slice plan, then amend the canonical
     design doc. Keep implementation out of rung 2: stop at the design gate.
     Use the human design gate as the approval gate; if `modularize` is
     manual-invocation only, ask the human to invoke it before continuing.
   - *Feature-local* (one new transform behind an existing seam, one new SQL
     product through the existing shell, no new adapters or role changes):
     **skip the design doc** and say so — name the existing seam and shell the
     feature rides on, and send the work straight to `to-tickets`. A dated
     ephemeral doc is written only on explicit human request.
   
   Done when: the assessment is stated in one sentence naming the seam or the
   reason no seam changes, and master-level work has the modularize role
   assessment and candidate slice consumed.

3. **Place the modules.** For master-level work, apply the
   `modularize-codebase-architecture` and `codebase-design` lenses to every new
   or changed module:
   - Separate **Data** (inert values and declarations), **Calculation** (pure
     decisions and transformations; owns business rules), **Shell** (workflow
     and side effects; shells may call shells; the top-level application shell
     is the orchestrator), **Seam** (I/O interface), and **Adapter** (concrete
     I/O). **Entrypoints** wire concrete adapters and invoke the orchestrator;
     shells depend on calculations and seams only.
   - Put each **seam** where an intentional boundary or meaningful variation
     exists (remote service, SDK, storage, framework detail). Multiple
     adapters are strong evidence; one production adapter protecting a real
     external boundary can still justify a port, while a test double alone
     does not justify wrapping a trivial internal helper. Name the adapters on
     each side.
   - Run the **deletion test** on every proposed module: if deleting it makes
     the complexity vanish, it was a pass-through — merge it. If complexity
     reappears across callers, it earns its keep.
   - Keep shells shared per layer, not per entity: one shell parameterized by
     name beats N copy-paste shells.
   
   Done when: every AC-N in scope maps to exactly one calculation, shell, or
   contract check, and every proposed module passes the deletion test. Coverage
   items (`TC-N` tests and non-test verification) are consumed as written;
   design never mints new verification expectations. If design exposes a gap in
   the coverage plan, return to the spec/coverage gate instead of papering over
   it.

4. **Write the canonical doc.** Amend (never rewrite) the master design at its
   stable path — no dates, no per-feature sections. The doc carries these
   sections; omit only what the feature genuinely does not touch:
   - *Principles*: calculations pure, shells coordinate effects, seams at I/O
     edges, adapters wired at entrypoints, contracts-as-code.
   - *System view*: data-flow diagram with quarantine branches, contract gates,
     and per-stage test edges (which test layer guards which stage).
   - *Layer responsibilities*: table of layer → code → allowed → forbidden.
   - *Module map*: dependency diagram plus repo layout listing.
   - *Seams*: the store/seam interface, what each adapter is, what varies.
   - *Contract placement*: which contract gates which stage, format-only vs
     runtime enforcement.
   - *Testing strategy*: cheapest altitude that proves each behavior per
     `AGENTS.md` testing doctrine (pure calculations unit-tested; shells
     behavior-tested through seams; pipeline/service where needed).
   - *Decisions*: choice + why, one row per locked decision.
   - *Build order*: slice sequence with the harness spec linked.
   
   Done when: the doc reads as the standing truth a builder can implement from
   without asking what goes where, and every section still bears on the system
   (prune what the change made stale).

## Completion criterion

The design is done when every in-scope AC-N maps to a design element, every
coverage item is accounted for, the modularize role assessment and candidate
slice are consumed for existing-code architecture changes, every new module
passes the deletion test, the canonical doc is amended (or the skip is stated
with the existing seam named), and a builder reading only the spec, coverage
and this doc could write the `to-tickets` slices without further design
questions.
