# Conducting AC-Driven Development — Functional Spec

**Status:** draft · **Audience:** builder + reviewer

Skill contract: [`.agents/skills/conducting-ac-driven-dev/SKILL.md`](../../../../.agents/skills/conducting-ac-driven-dev/SKILL.md).
Verification suite: [`.agents/skills/conducting-ac-driven-dev/evals/`](../../../../.agents/skills/conducting-ac-driven-dev/evals/README.md).
Standards: [`AGENTS.md`](../../../../AGENTS.md), [`docs/design/standard/testing.md`](../../../design/standard/testing.md), [`docs/design/standard/plans.md`](../../../design/standard/plans.md).

## 1. Goal

One conductor skill drives an AC-driven change from grilling through the merged PR and land close-out. It sequences instrument skills, owns the two human gates, and enforces a per-AC evidence walk so every acceptance criterion in the functional spec is provably delivered by its verification coverage.

## 2. Scope

**In:**

- The end-to-end delivery ladder: optional grilling, functional spec + acceptance criteria, verification coverage, optional master design, vertical-slice tickets, implementation, evidence walk, PR, and land.
- Delegation to instrument skills for each rung, with capability-aware tracker/instrument selection.
- AC-N authoring rules, stable IDs, coverage design, design/ticket/implementation hand-off, and evidence gates.
- Eval-driven implementation for skills/prompts via a promptfoo suite with blind generation prompts.

**Out:**

- Re-implementation of the instrument skills' own procedures.
- Repository-specific domain/platform architecture, module design, or test fixtures (those live in their own specs and designs).
- The separate spec-test big-chunk/coverage-map ladder (legacy eval cases B27–B35) owned by the spec-test instrument family.

## 3. The Ladder

```text
grill-with-docs (rung 0, optional)
  → to-spec: functional spec + AC-N (rung 1a)
  → verification coverage: TC-N + non-test checks (rung 1b, human gate)
  → to-design: master design only if needed (rung 2, human gate)
  → to-tickets: vertical slices with AC-N + coverage (rung 3)
  → implement-spec: plan + implementation from coverage (rung 4)
  → evidence walk: per-AC observed evidence (rung 5)
  → pr + land (rungs 6–7)
```

The ladder is order + gates, not a start-from-scratch requirement: re-entry at any rung starts with orientation against the current spec, coverage, design, issues, and source.

## 4. Functional Requirements

- **FR-1 Delegation:** invoke the named instrument skill at each rung; never paraphrase or re-implement its procedure.
- **FR-2 Human gates:** stop at the spec + coverage gate (rung 1b) and the design gate (rung 2); run autonomously between them.
- **FR-3 Acceptance criteria and coverage:** author observable `AC-N` criteria in the functional spec and design sibling `coverage/` verification coverage (`TC-N` test cases plus non-test mechanisms) before design/implementation.
- **FR-4 Downstream hand-off:** design, tickets, and implementation consume `AC-N`, `TC-N`, and verification items without inventing new expectations; gaps return to the spec/coverage gate.
- **FR-5 Implementation discipline:** one implementer per ticket in its own worktree; per-artifact `TDD` or `eval-driven` discipline tagged at ticket creation.
- **FR-6 Verification:** the evidence walk proves every claimed AC with commands, observations, and verdicts; traceability invariants backstop missing links. Cheap/local checks run before a PR; heavier behavior/service checks may run in PR CI and must be green before merge.
- **FR-7 Skill authoring:** skill/prompt artifacts follow `writing-for-agents`; eval-driven artifacts use a spec-free promptfoo suite and the create→eval loop.
- **FR-8 Portability:** tracker and instruments are capability-aware; issue/PR links are procedural and tracker-agnostic.

## Acceptance Criteria

- **AC-1** The conductor runs the delivery rungs in canonical order and delegates each rung to its named instrument skill rather than re-implementing it.
- **AC-2** The conductor holds exactly two human gates: the spec + verification-coverage gate (rung 1b) and the design gate (rung 2); it runs autonomously between them.
- **AC-3** At the spec gate the conductor adds an `## Acceptance Criteria` section with observably testable `AC-N` criteria derived from the spec's outputs and invariants.
- **AC-4** `AC-N` IDs are append-only and stable: a dropped criterion is marked withdrawn and never renumbered, reused, or recycled.
- **AC-5** Adoption is lazy: a functional spec without `AC-N` IDs imposes no traceability obligation.
- **AC-6** Design maps existing `AC-N` and coverage items to design elements and never mints new `AC-N` IDs or verification expectations; gaps return to the spec/coverage gate.
- **AC-7** Tickets are vertical slices; each ticket body lists the `AC-N` and matching `TC-N`/verification items it delivers, and slicing never invents expectations.
- **AC-8** Tests implement the agreed `TC-N` at the documented altitude and cite their `AC-N`/`TC-N`; implementation does not rewrite test expectations to fit the code.
- **AC-9** The completion gate is per-`AC-N` coverage with observed evidence plus a process check that the implementing instrument was invoked — never a pass count or coverage percentage. Heavy behavior/service evidence may be verified in PR CI, but merge waits for every required item to be observed passing; skipped or unrun checks never count.
- **AC-10** Test-mix or test-count heuristics are advisory signals, never a gate.
- **AC-11** The traceability invariant fails the pytest gate when `AC-N`, canonical design mapping, `TC-N` coverage, or a test citation is missing.
- **AC-12** The link between an `AC-N` and its tracker issue is held procedurally by issue/PR bodies listing the IDs, not enforced by pytest.
- **AC-13** The conductor is resumable: before acting it orients on the spec, coverage, design, open issues, and relevant source, then resumes at the first rung whose output is missing or changing.
- **AC-14** Behaviour changes reconcile to the AC thread: new behaviour appends an `AC-N`, changed behaviour edits the text keeping its ID, and dropped behaviour is marked withdrawn; coverage, mapping, and tests follow.
- **AC-15** Revisiting a design re-fires the design gate; the spec + coverage gate re-fires only when `AC-N` or coverage changes.
- **AC-16** When a required instrument is unavailable, the conductor reports it and stops rather than improvising; an available instrument is actually invoked.
- **AC-17** The conductor triggers for AC-driven create/modify/single-stage work and stays silent for observational or no-AC mechanical requests.
- **AC-18** Before implementing an issue, the conductor works in an isolated git worktree whose name includes the issue ID; all implementation stays in that worktree.
- **AC-19** Rung-4 implementation is delegated through the instrument skills (including TDD/eval-driven discipline), not dispatched as hand-written paraphrased prompts; work is sequential per issue/worktree.
- **AC-20** At ticket creation each artifact is tagged `TDD` (deterministic code) or `eval-driven` (skill/prompt); mixed-discipline issues are allowed, and a missing tag is inferred then confirmed with the human.
- **AC-21** Eval-driven artifacts use a resumed skill-creator + eval subagent create→eval loop, while TDD artifacts in the same issue continue through the TDD path in the same worktree.
- **AC-22** Eval generation prompts contain only the skill body/prompt inputs and user query; they never include the functional spec, AC-N text, expected output, rubric, or answer key.
- **AC-23** Every eval case cites its defending `AC-N` in its description field so a failing case names the regressed criterion.
- **AC-24** Across create→eval loop rounds the conductor resumes the same subagents rather than respawning them, so each round builds on prior attempts.
- **AC-25** The create→eval loop is capped at three rounds; non-convergence stops and surfaces the state to the human regardless of outcome.
- **AC-26** The eval-driven completion gate passes when all eval cases pass or a persistently failing case has explicit human acceptance recorded in the issue/PR body; TDD artifacts keep their existing gate unchanged.
- **AC-36** The skill is discoverable through its metadata (`name: conducting-ac-driven-dev` and a triggering description).
- **AC-37** The conductor has no Claude-only execution dependency and can run with the available skill/tool environment.
- **AC-38** The conductor specifies an isolated git worktree per issue before implementation.
- **AC-39** Instrument selection is capability-aware and names the available tracker/instrument options (for example GitHub CLI or Linear MCP).
- **AC-40** The conductor remains usable across tracker/agent environments by adapting capability and instrument names instead of hard-coding one runtime.
