---
name: to-design
description: >-
  Author or amend the master architecture design from a functional spec: map
  each AC-N to a design element, place functional cores behind imperative shells at
  real I/O seams using the codebase-design vocabulary, and write the canonical
  design doc. Invoke when a spec is approved and needs its architecture, when
  the conductor reaches rung 2, when a feature changes seams layers or contract
  placement, or when the user says "design this," "update the architecture," or
  "write the design doc." Skips feature-local design that does not touch the
  master architecture — assesses and says so instead.
---

# To Design

Turn an approved functional spec into the master architecture design — the
canonical doc implementation refers to. This skill owns **rung 2** of the
pipeline: it consumes AC-N IDs (never mints them) and maps each one to a design
element. It composes with `codebase-design`: that skill is the vocabulary
(module, interface, seam, adapter, depth); this skill is the procedure that
applies it to a spec and writes the doc down.

## Process

1. **Read the spec, coverage and code.** Load the functional spec's `README.md`
   (AC-N list) and its sibling `coverage/` verification plan, then read the
   implementation files the feature touches — runners, modules, existing tests,
   current design docs. Know what exists before proposing any change. A feature
   that looks new may have partial implementation; a resume may have diverged
   from the last design.

2. **Assess the blast radius.** Decide whether the change is master-level or
   feature-local:
   - *Master-level* (new seams, new layers, moved contract enforcement, new
     store or adapter, changed build order): amend the canonical design doc.
   - *Feature-local* (one new transform behind an existing seam, one new SQL
     product through the existing shell, no new adapters): **skip the design
     doc** and say so — name the existing seam and shell the feature rides on,
     and send the work straight to `to-tickets`. A dated ephemeral doc is
     written only on explicit human request.
   
   Done when: the assessment is stated in one sentence naming the seam or the
   reason no seam changes.

3. **Place the modules.** For master-level work, apply the `codebase-design`
   lens to every new or changed module:
   - Separate **functional core** (pure input→output, no I/O, no session
      creation) from **imperative shell** (reads store, calls core, writes store,
     computes nothing).
   - Put each **seam** where behaviour actually varies (two adapters minimum —
     one adapter is structure, not a seam). Name the adapters on each side.
   - Run the **deletion test** on every proposed module: if deleting it makes
     the complexity vanish, it was a pass-through — merge it. If complexity
     reappears across callers, it earns its keep.
   - Keep shells shared per layer, not per entity: one shell parameterized by
     name beats N copy-paste shells.
   
   Done when: every AC-N in scope maps to exactly one core, shell, or contract
   check, and every proposed module passes the deletion test. Coverage items
   (`TC-N` tests and non-test verification) are consumed as written; design
   never mints new verification expectations. If design exposes a gap in the
   coverage plan, return to the spec/coverage gate instead of papering over it.

4. **Write the canonical doc.** Amend (never rewrite) the master design at its
   stable path — no dates, no per-feature sections. The doc carries these
   sections; omit only what the feature genuinely does not touch:
   - *Principles*: cores pure, one shared shell per layer, store injection,
     contracts-as-code.
   - *System view*: data-flow diagram with quarantine branches, contract gates,
     and per-stage test edges (which test layer guards which stage).
   - *Layer responsibilities*: table of layer → code → allowed → forbidden.
   - *Module map*: dependency diagram plus repo layout listing.
   - *Seams*: the store/seam interface, what each adapter is, what varies.
   - *Contract placement*: which contract gates which stage, format-only vs
     runtime enforcement.
   - *Testing strategy*: the four altitudes per `AGENTS.md` testing doctrine
     (thin interface, imperative shell, pipeline behavior e2e, real smoke e2e —
     never inner pure functions directly) plus what each asserts.
   - *Decisions*: choice + why, one row per locked decision.
   - *Build order*: slice sequence with the harness spec linked.
   
   Done when: the doc reads as the standing truth a builder can implement from
   without asking what goes where, and every section still bears on the system
   (prune what the change made stale).

## Completion criterion

The design is done when every in-scope AC-N maps to a design element, every
coverage item is accounted for, every new module passes the deletion test, the
canonical doc is amended (or the skip is stated with the existing seam named),
and a builder reading only the spec, coverage and this doc could write the
`to-tickets` slices without further design questions.
