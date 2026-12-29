# Modularize Codebase Architecture — Functional Spec

**Status:** draft · **Audience:** builder + reviewer

Skill contract: [`.agents/skills/modularize-codebase-architecture/SKILL.md`](../../../../.agents/skills/modularize-codebase-architecture/SKILL.md).
Verification suite: [`.agents/skills/modularize-codebase-architecture/evals/`](../../../../.agents/skills/modularize-codebase-architecture/evals/README.md).
Standards: [`AGENTS.md`](../../../../AGENTS.md), [`docs/design/master/architecture.md`](../../../design/master/architecture.md), [`docs/design/standard/testing.md`](../../../design/standard/testing.md).

## 1. Goal

One skill that assesses existing code for locality and explicit boundaries, proposes a target modularization as an approval-gate HTML report, and — after approval — refactors it in small verified vertical slices using the Data → Calculation → Shell → Seam → Adapter vocabulary.

## 2. Scope

**In:**

- Reading the host repository's own language, specs, ADRs and testing doctrine before proposing changes.
- Mapping current code into Data, Calculation, Shell, Orchestrator, Entrypoint, Seam and Adapter roles.
- Assessment candidates, dependency categories, seam/adapter splits and an approval-gate HTML report.
- Incremental vertical slices, executable boundary tests, tests at the cheapest proving altitude, verified evidence and post-slice evaluation.
- Model-invoked triggering with boundaries against `to-design`, `codebase-design`, `conducting-ac-driven-dev` and `improve-codebase-architecture`.

**Out:**

- Authoring canonical master design documents (`to-design`) and owning end-to-end AC-driven delivery (`conducting-ac-driven-dev`).
- Definition of generic deep-module vocabulary (`codebase-design`).
- Repository-specific edge-case lists; each host repository owns its own spec coverage.

## 3. Functional Requirements

- **FR-1 Host grounding:** read the host repo's own language/decisions and map conceptually to this skill's vocabulary.
- **FR-2 Role and boundary design:** classify code into the canonical roles, with pure calculations, shell coordination, seam interfaces and concrete adapters.
- **FR-3 Locality:** optimize for concentrated knowledge — how many files must be opened, understood and changed to change one behavior correctly — with deep modules and the deletion test.
- **FR-4 Approval gate:** propose candidates in a self-contained HTML report and stop before edits.
- **FR-5 Vertical-slice delivery:** after approval, implement one slice at a time, keep verification at the cheapest altitude, enforce boundaries with executable tests, verify with observed evidence, and report deferred items honestly.
- **FR-6 Automatic triggering:** be model-invocable, trigger for existing-code modularization/assessment, and stay out of sibling skills' lanes.
- **FR-7 Agent-runtime scenario evaluation:** later verify trigger → load → report → slice behavior in a fixture repo via a real agent runtime (Pi or OpenHands SDK), not promptfoo's single-turn chat provider.

## Acceptance Criteria

- **AC-1** The skill grounds itself in the host repository's own docs, language and ADRs before acting, uses generic names, and states its vocabulary when no architecture docs exist.
- **AC-2** The skill separates **Data**, **Calculation**, **Shell**, **Orchestrator**, **Entrypoint**, **Seam** and **Adapter** roles; calculations own decisions, shells coordinate workflow/effects, seams define I/O, adapters perform I/O, and entrypoints/test harnesses wire adapters.
- **AC-3** Dependency direction is explicit: calculations import no infrastructure; shells depend on calculations and seams only; adapters own SDK/infrastructure details; entrypoints compose; shared/platform code holds no domain/tenant defaults or ambient global config reads.
- **AC-4** The skill promotes locality as the primary objective and applies the deletion test: remove shallow pass-throughs; keep/deepen modules that hide real decisions.
- **AC-5** A seam protects an intentional boundary or meaningful variation; multiple adapters are strong evidence but one production adapter protecting a real boundary can justify a port; a test double alone does not justify wrapping a trivial internal helper.
- **AC-6** Failure ownership is explicit: invalid business input/invariants belong to calculations, infrastructure/transport errors and low-level idempotent retries to adapters, and application recovery/mapping to shells/orchestrators.
- **AC-7** Before code edits the skill produces a self-contained HTML report in the OS temp directory with candidate cards, dependency categories, recommendation strength, before/after role diagrams, top recommendation, slice order, and stops for approval.
- **AC-8** After approval the skill refactors in small vertical slices, updates spec/coverage first when behavior/acceptance changes, checks post-slice locality/interface/depth/dependency/testability/concept-count improvements, and stops before unapproved wide/behavior-changing refactors.
- **AC-9** The skill moves tests to the cheapest proving altitude, deletes obsolete shallow-module tests, enforces boundaries with executable tests (AST/import or import-linter), tests owned services as real pinned service-backed behavior, and keeps third-party services behind contract-pinned fakes with opt-in live tests.
- **AC-10** The skill minimizes human time: the agent does mechanical legwork, defaults to one vertical slice, asks only decision-critical questions, marks assumptions explicitly, and returns a concise decision-ready report plus a verified slice.
- **AC-11** The skill is model-invocable (`allow_implicit_invocation: true`, no `disable-model-invocation`) and triggers for existing-code modularization/refactor assessment, while deferring canonical master-doc authoring to `to-design`, deep-module vocabulary questions to `codebase-design`, end-to-end AC delivery to `conducting-ac-driven-dev`, architecture scan-and-grill reports to `improve-codebase-architecture`, and observational/mechanical requests to `none`.
