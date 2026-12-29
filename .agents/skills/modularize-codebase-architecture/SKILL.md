---
name: modularize-codebase-architecture
description: >-
  Design and refactor existing code for locality to the Data → Calculation →
  Shell → Seam → Adapter architecture with explicit boundaries and
  altitude-appropriate tests. Use for existing-code modularization and
  architecture refactor assessment, seam/adapter extraction, and incremental
  vertical slices. Use to-design for canonical master design authoring,
  codebase-design for generic deep-module vocabulary, and
  conducting-ac-driven-dev for end-to-end AC-driven delivery.
---

# Modularize Codebase Architecture

Refactor code to the **Data → Calculation → Shell → Seam → Adapter** architecture. These are **conceptual roles, not a sequential runtime pipeline**.

## Roles

- **Data** describes and carries information, including calculation inputs and results.
- **Calculation** transforms information and makes decisions; pure and unit-tested.
- **Shell** coordinates calculations and effects; shells may call other shells. The **Orchestrator** is the top-level application shell.
- **Seam** defines an I/O capability; **Adapter** implements it and performs I/O.
- **Entrypoint** (CLI `main`, scheduled job/DAG task, worker/service `main`, HTTP handler, test harness) wires concrete adapters and invokes the orchestrator.
- **Deep modules** apply to every kind — calculations, shells, seams, adapters — and shallow pass-throughs fail the deletion test.

## Governing principles

1. **Locality over decomposition.** Locality is the primary objective of modularization: organize modules so the knowledge required to understand, change, and verify a behavior is concentrated behind a clear interface. Optimize for the locality of decisions, rules, and responsibilities — not the number of files, modules, dependencies, or abstractions. Concentrate knowledge that belongs together and keep unrelated knowledge separate; a good module hides its internal decisions from callers. When a requirement changes, ask: **how many files must I open to read, understand, and touch to make the change correctly?**
2. **Pure calculations, imperative coordination, explicit boundaries.** Calculations own decisions; shells own workflows; seams define capabilities; adapters perform I/O; entrypoints compose the application.
3. **Test at the cheapest altitude that proves the behavior.** Test observable behavior through real local substitutes and seams; keep one proof per behavior.

## References

- Deep-module vocabulary (module, interface, depth, seam, adapter, leverage, locality): load the `codebase-design` skill if available.
- Code shapes, refactoring recipes, locality example, dependency categories, service-boundary testing: [REFERENCE.md](REFERENCE.md).
- Approval-gate HTML proposal format: [HTML-REPORT.md](HTML-REPORT.md).

## Ground in the host repository

The repository's own language and decisions are authoritative. Read them before acting if present: README/AGENTS/developer guide, glossary or ubiquitous-language docs, architecture/design docs, testing standard, and ADRs. Locate them via the repo map or directory layout rather than assuming fixed filenames. Use the repo's names and map conceptually to this vocabulary; keep domain names unchanged. If no architecture docs exist, state the vocabulary you will use and get agreement before broad refactoring.

**One binding, many entrypoints:** use **one declarative binding per domain/context** (a data value — call it `DomainBinding` only if that fits) and allow **multiple orchestrator entrypoints** (e.g. CLI command, DAG task, job main, HTTP handler, test harness) for the same binding. Triggers/schedules live on entrypoints, not on the binding. The **orchestrator** is the top-level application shell, not the entrypoint/test harness that wires adapters.

## Working efficiently with the human

The human's time goes to domain/stakeholder intent, trade-offs, and approvals. The agent owns the mechanical legwork: locating specs/ADRs/tests, tracing call paths, mapping roles, producing the proposal report, writing/running tests, and checking boundaries. Default to the smallest useful scope and **one vertical slice**, listing deferred candidates in the report instead of solving everything at once. Ask only decision-critical questions; state assumptions explicitly and mark them for confirmation. Return a concise, decision-ready HTML report and a verified slice — not raw analysis.

## Architectural invariants

**Dependency direction**

- Calculations must not depend on infrastructure.
- Shells must not depend on concrete infrastructure — depend on calculations and seams only.
- Adapters implement seams and may depend on external SDKs and infrastructure-specific details; those details belong in the adapter.
- Composition/wiring happens at the outermost boundary (entrypoint or test harness).
- Calculations may be shared by multiple shells without another orchestration abstraction.

**Seam rule:** a seam must protect an intentional boundary (remote service, SDK, storage, framework detail) or isolate meaningful variation. Multiple implementations (e.g. production + injected test/local adapter) are strong evidence, but a test double alone does not justify wrapping a trivial internal helper.

**Failure-mode ownership**

| Failure | Owner |
|---|---|
| Invalid business input; business invariant violation | Calculation |
| Network timeout; database connection failure; SDK/transport error; low-level idempotent transport retry/backoff | Adapter (map to a seam-defined error; do not leak SDK exceptions inward) |
| Application-level retry/recovery decisions; mapping an infrastructure failure to an application outcome | Shell / orchestrator |

Keep these responsibilities separate: calculations must not know infrastructure exceptions; adapters must not decide business recovery; shells coordinate workflow without owning domain meaning.

## Process

### 1. Scope before scanning

**YAGNI:** deepening pays off where change is frequent. If the user names a module, subsystem, or pain point, take it. Otherwise inspect recent history (`git log --oneline`) and let hot paths pull attention first; widen only if changes are scattered. Read the requirements/spec and relevant ADRs before proposing a target. Do not re-litigate accepted ADRs; surface real friction and ask before reopening one.

**Done when:** one sentence of scope, the constraints/ADRs that bound it, and no code changes yet.

### 2. Map the current code by role

Spawn a fresh-context explore sub-agent for broad areas so its read is not anchored. Classify affected modules as **Data**, **Calculation**, **Shell**, **Orchestrator**, **Entrypoint**, **Seam**, or **Adapter**, and mark dependency arrows. Look for:

- calculations doing I/O or depending on env, clock, random, globals, mutable module state;
- **shells constructing or importing concrete adapters** instead of receiving seams — this hardcodes the environment and blocks injected test/local adapters; move construction to the entrypoint/test harness;
- seams and adapters co-located in one module, or seams violating the **seam rule**;
- shared/platform code holding hardcoded defaults for one domain/tenant/product, or reading global config/env/path variables instead of receiving configuration from the entrypoint;
- **duplicated shell lifecycles** — the same setup/cleanup/wiring sequence repeated across shells instead of one shared shell/orchestrator owning it;
- **duplicated declarative bindings/config** — the same declarations copied across shells, entrypoints, or tests instead of one binding consumed by multiple orchestrator entrypoints;
- **business rules in shells** — domain validation/decision logic (conditions, thresholds, invariants, domain choices) inside imperative shell code. Shells may branch on execution outcomes to coordinate workflow, but decisions about what an outcome means for the domain (reject/substitute/partially fulfill) belong in calculations;
- shallow pass-through modules (apply the **deletion test** below);
- untested or hard-to-test behavior; wrong test altitude.

**Deletion test:** imagine deleting the module and inlining it into its callers. If complexity **vanishes** (it only forwarded calls), it is a shallow pass-through — delete it. If complexity **reappears duplicated** across callers because the module hid a real decision, it earns its keep — keep it and deepen its interface if needed. If complexity remains but has no clear owner, move the related knowledge behind one cohesive deep module. Concentrate repeated knowledge behind one deep module with a small interface.

**Done when:** a current-role map and concrete candidates, each with file/line evidence and its deletion-test result.

### 3. Design the target and get approval

For each candidate at selection time, capture only its role, seam shape, and candidate solution — defer final interfaces until the user picks one. State its **dependency category** (`in-process`, `local-substitutable`, `remote-owned ports & adapters`, or `true external`) because it decides the seam and test strategy. When a candidate is selected, grill constraints, dependencies, desired shape, and surviving tests with the user (use grilling/domain-modeling skills if available); record a durable new term in its owning language doc and offer an ADR when a load-bearing reason rejects a candidate.

For the chosen target define:

- **kind** (data / calculation / shell / orchestrator / entrypoint / seam / adapter);
- **interface** (explicit inputs, returns, invariants, error modes, hidden details);
- **seam vs adapter split** satisfying the **seam rule**;
- **injection point** (which entrypoint or test harness constructs the adapter; what shells receive);
- **declarative binding shape** where a domain/context is involved, allowing multiple orchestrator entrypoints;
- **failure-mode ownership** per the invariant above;
- **test plan** at the cheapest altitude that proves it.

If interfaces are unclear, run **Design It Twice**: spawn 3+ sub-agents with different constraints (minimal, flexible, common-case, ports & adapters), compare depth, locality, and seam placement, then recommend a design.

At the approval gate, render the target design and candidates as a self-contained HTML report in the OS temp directory per [HTML-REPORT.md](HTML-REPORT.md), open it for the user, and keep it ephemeral unless the user asks to promote parts to durable docs. Include before/after role diagrams, candidate cards, dependency categories, recommendation strength (**Strong / Worth exploring / Speculative**), a top recommendation, and slice order.

If a candidate changes behavior or acceptance criteria, update the spec/coverage first and map the target to those approved verification items. The spec/coverage gate is owned by the person approving the change; the implementer/agent writes and runs the tests/checks and records observed evidence (CI where available), and verification must pass before merge — design approval requires that the behavior change and its verification coverage are agreed, not that they already pass. Stop for approval before a wide or behavior-changing refactor or record an ADR.

**Done when:** the target role map, dependency categories, candidate ranking, and slice order are approved with every test/requirement consequence identified.

### 4. Refactor in vertical slices

Preserve behavior unless the spec/ADR changes. Use the code shapes and recipes in [REFERENCE.md](REFERENCE.md). Move in this order unless the code dictates otherwise:

1. extract pure **calculations** from shells and test them at unit altitude (plain data/frames in → out);
2. define or split the **seam** interface from its **adapters**; keep seam interfaces free of I/O and client imports;
3. make shells accept seams, calculations, and explicit inputs (clock/now, config, paths, readers); no concrete adapter construction;
4. wire concrete adapters in the **entrypoint or test harness** (composition root) and pass them to the **orchestrator**;
5. consolidate one declarative **binding** per domain/context; expose multiple orchestrator entrypoints if needed;
6. delete or fold shallow wrappers after their replacements are verified.

Keep changes local and reviewable; do not rename broadly for cosmetic reasons alone. Preserve repository invariants (ownership, isolation, contract/schema rules). Do not commit or push unless the user asks.

**Slice evaluation — after each slice, confirm it actually improved the architecture** (boundary compliance alone is not enough):

- Did duplicated knowledge decrease? (locality)
- Did the interface become simpler? (interface quality)
- Did implementation details become more hidden? (module depth)
- Did dependencies become more predictable? (architecture)
- Did the cheapest proof become cheaper? (testability)
- Did the number of concepts increase unnecessarily? (complexity control)

**Done when:** each slice runs with boundaries enforced, tests moved to the right altitude, and the slice evaluation shows a net improvement; no pass-through remains without a real decision.

### 5. Enforce boundaries with executable tests

Add or extend a boundary test (AST/import analysis, or `import-linter` if already adopted) to assert the repository's rules:

- pure calculations/data import no seams, adapters, or service clients;
- shells import calculations and seam interfaces/Protocols only — never concrete adapters;
- only entrypoints and test harnesses construct concrete adapters;
- shared/platform code contains no hardcoded defaults for a single domain/tenant/product and no reads of ambient global config/env/path state outside configuration/entrypoint wiring;
- domain/module isolation rules from the repository (e.g. one domain never imports another; shared platform never imports a domain).

Also enforce the **seam rule**, and run the boundary test after every slice.

**Done when:** the boundary suite fails on each agreed violation and passes on the target structure.

### 6. Move tests to the right altitude

Use the repository's own test standards; every behavior gets one cheapest proof, without duplicate coverage:

| Module kind | Primary test altitude |
|---|---|
| Data declarations and calculations | Unit + contract (pure, no external I/O) |
| Seams and adapters | Behavior — seam (real local/temp dependency or injected test adapter) |
| Shells | Behavior — shell/job (one shell at a time, real local substitute) |
| Declarative SQL/model logic | Engine-appropriate model/unit tests (if the framework supports static-input unit tests) |
| Custom materialization/engine mechanics | Behavior — engine (real local temp fixture) |
| Orchestrator | Composed e2e on an explicit temp/local environment |
| Entrypoint/trigger | Static/binding tests |
| Owned/open-source service | Service-backed behavior (real pinned local containers) |
| Third-party/closed service | Contract-pinned fake/stub; opt-in live against the real service |

Delete obsolete tests for deleted shallow modules. Use real local/temp dependencies and real seams at the boundary; stop at the integration boundary (never test engine or third-party internals). See [REFERENCE.md](REFERENCE.md) for service-boundary detail.

**Done when:** each changed behavior has one test at its cheapest altitude, and all moved/removed tests are accounted for.

### 7. Verify and report

Run the repo's static checks/lint/type checks and the targeted tests (cheap first, then behavior/e2e). If requirements/acceptance criteria or docs changed, run traceability/docs-reference checks. Run `git diff --check`. Report files changed, the role map delivered, boundary tests + commands/results, and any deferred work or ADR conflicts truthfully. Leave commits/push for explicit approval.

**Done when:** all required checks pass and the report records changed files, the role map, boundary tests with commands/results, and deferred items truthfully.
