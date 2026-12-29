---
name: modularize-codebase-architecture
description: Design and refactor code to the Data → Calculation → Shell → Seam → Adapter architecture with explicit boundaries and altitude-appropriate tests.
disable-model-invocation: true
---

# Modularize Codebase Architecture

Design and refactor code to follow this architecture principle:

**Data → Calculation → Shell → Seam → Adapter**

These are **conceptual roles, not a sequential runtime pipeline**: Data describes and carries information (including calculation inputs and results); Calculation transforms information and makes decisions; Shell coordinates calculations and effects; Seam defines an I/O capability; Adapter performs I/O; Entrypoint composes and wires the application. Calculations are pure and unit-tested; the **Orchestrator** is the top-level application shell; **Seams** are interfaces at the I/O edge and **Adapters** implement them; **Entrypoints** (CLI `main`, scheduled job/DAG task, worker/service `main`, HTTP handler, test harness) wire concrete adapters and invoke the orchestrator. Shells and calculations depend only on seams/calculations, never on concrete adapters. Deep modules apply to every kind — calculations, shells, seams, adapters — and shallow pass-throughs fail the deletion test.

## Governing principles

1. **Locality over decomposition.** Locality is the primary objective of modularization: organize modules so the knowledge required to understand, change, and verify a particular behavior is concentrated behind a clear interface. Optimize for the locality of decisions, rules, and responsibilities — not the number of files, modules, dependencies, or abstractions. Concentrate knowledge that belongs together while keeping unrelated knowledge separate; a good module hides its internal decisions from callers. When a requirement changes, ask: **how much of the codebase must I understand and touch to make that change correctly?**
2. **Pure policy, imperative coordination, explicit boundaries.** Calculations own decisions; shells own workflows; seams define capabilities; adapters perform I/O; entrypoints compose the application.
3. **Test at the cheapest altitude that proves the behavior.** Do not mock away the behavior being verified; do not test implementation details; do not duplicate proofs.

Load the `codebase-design` skill (if available) for shared deep-module vocabulary: module, interface, depth, seam, adapter, leverage, locality.

## Ground in the host repository

The repository's own language and decisions are authoritative. Read them before acting if present: README/AGENTS/developer guide, glossary or ubiquitous-language docs, architecture/design docs, testing standard, and ADRs. Locate them via the repo map or directory layout — do not assume fixed filenames. If the repo uses different names, follow them and map conceptually to this vocabulary; do not rename domain concepts. If no architecture docs exist, state the vocabulary you will use and get agreement before broad refactoring.

**Additional vocabulary:** use **one declarative binding per domain/context** (a data value — call it `DomainBinding` only if that fits) and allow **multiple orchestrator entrypoints** (e.g. CLI command, DAG task, job main, HTTP handler, test harness) for the same binding. Triggers/schedules live on entrypoints, not on the binding. The **orchestrator** is the top-level application shell, not the entrypoint/test harness that wires adapters.

## Dependency invariants

- Policy/calculations must not depend on infrastructure.
- Workflow/shells must not depend on concrete infrastructure — depend on calculations and seams only.
- Adapters implement seams and may depend on external SDKs and infrastructure-specific details; those details belong in the adapter.
- Composition/wiring happens at the outermost boundary (entrypoint or test harness).
- Calculations may be shared by multiple shells without another orchestration abstraction.

## Failure-mode ownership

| Failure | Owner |
|---|---|
| Invalid business input; business invariant violation | Calculation / domain policy |
| Network timeout; database connection failure; SDK/transport error; low-level idempotent transport retry/backoff | Adapter (map to a seam-defined error; do not leak SDK exceptions inward) |
| Application-level retry/recovery policy; mapping an infrastructure failure to an application outcome | Shell / orchestrator |

Keep these responsibilities separate: calculations must not know infrastructure exceptions; adapters must not decide business recovery policy; shells coordinate workflow without owning domain meaning.

## Process

### 1. Scope before scanning

**YAGNI:** deepening pays off where change is frequent. If the user names a module, subsystem, or pain point, take it. Otherwise inspect recent history (`git log --oneline`) and let hot paths pull attention first; widen only if changes are scattered. Read the requirements/spec and relevant ADRs before proposing a target. Do not re-litigate accepted ADRs; surface real friction and ask before reopening one.

**Done when:** one sentence of scope, the constraints/ADRs that bound it, and no code changes yet.

### 2. Map the current code by role

Spawn a fresh-context explore sub-agent for broad areas so its read is not anchored. Classify affected modules as **Data**, **Calculation**, **Shell**, **Orchestrator**, **Entrypoint**, **Seam**, or **Adapter**, and mark dependency arrows. Look for:

- calculations doing I/O or depending on env, clock, random, globals, mutable module state;
- **shells constructing or importing concrete adapters** instead of receiving seams. A shell that constructs `ConcreteAdapter(...)` internally hardcodes its environment and cannot be tested with an injected test/local adapter; move construction to the entrypoint/test harness and pass the seam into the shell;
- seams and adapters co-located in one module, or a seam introduced without protecting an intentional boundary or isolating meaningful variation. Remote service, SDK, storage or framework boundaries can justify a port with one production implementation; a test double alone does not justify wrapping a trivial internal helper in a Protocol;
- shared/platform code holding hardcoded defaults for one domain/tenant/product, or reading global config/env/path variables instead of receiving configuration from the entrypoint;
- **duplicated shell lifecycles** — the same setup/cleanup/wiring sequence repeated across shells (e.g. each shell opens clients, starts sessions, looks up config and closes them itself) instead of one shared orchestrator/shell owning that lifecycle;
- **duplicated declarative bindings/config** — the same domain/module declarations copied across multiple shells, entrypoints, or tests instead of one binding consumed by multiple orchestrator entrypoints;
- **business rules in shells** — policy/validation/decision logic (conditions, thresholds, invariants, domain choices) inside imperative shell code instead of pure calculations. Shells may branch on execution outcomes to coordinate workflow, but decisions about what an outcome means (reject/retry/substitute/partially fulfill) belong in calculations or explicit policy modules;
- shallow pass-through modules (apply the **deletion test** below);
- untested or hard-to-test behavior; wrong test altitude.

**Deletion test:** imagine deleting the module and inlining it into its callers. If the complexity **vanishes** (it only forwarded calls), it is a shallow pass-through — delete it. If complexity **reappears duplicated** across callers because the module hid a real decision, it earns its keep — keep it and deepen its interface if needed. Concentrate repeated knowledge behind one deep module with a small interface.

**Done when:** a current-role map and concrete candidates, each with file/line evidence and its deletion-test result.

### 3. Design the target and get approval

For each candidate, define at selection time only its role, seam shape, and candidate solution — do not settle final interfaces before the user picks one. State its **dependency category** (`in-process`, `local-substitutable`, `remote-owned ports & adapters`, or `true external`) because it decides the seam and test strategy. When a candidate is selected, grill constraints, dependencies, desired shape, and surviving tests with the user (use grilling/domain-modeling skills if available); record a durable new term in its owning language doc and offer an ADR when a load-bearing reason rejects a candidate.

For the chosen target define:

- **kind** (data / calculation / shell / orchestrator / entrypoint / seam / adapter);
- **interface** (explicit inputs, returns, invariants, error modes, hidden details);
- **seam vs adapter split** and why real variation justifies the seam (at least two adapters, including a test/local adapter);
- **injection point** (which entrypoint or test harness constructs the adapter; what shells receive);
- **declarative binding shape** where a domain/context is involved, allowing multiple orchestrator entrypoints;
- **test plan** at the cheapest altitude that proves it.

When interfaces are unclear, run **Design It Twice**: spawn 3+ sub-agents with different constraints (minimal, flexible, common-case, ports & adapters) and compare depth, locality, seam placement, then recommend a design. Render the target design and candidates as a self-contained HTML report in the OS temp directory per [HTML-REPORT.md](HTML-REPORT.md) (before/after role diagrams, candidate cards, dependency categories, recommendation strength, top recommendation, slice order), open it for the user, and keep it ephemeral unless the user asks to promote parts to durable docs. Label recommendations **Strong / Worth exploring / Speculative**. If a candidate changes behavior or acceptance criteria, update the spec/coverage first and map the target to those approved verification items. The spec/coverage gate is owned by the person approving the change; the implementer/agent writes and runs the tests/checks and records observed evidence (CI where available), and verification must pass before merge — design approval requires that the behavior change and its verification coverage are agreed, not that they already pass. Do not implement a wide or behavior-changing refactor before the user approves the target or records an ADR.

**Done when:** the target role map, dependency categories, candidate ranking, and slice order are approved with every test/requirement consequence identified.

### 4. Refactor in vertical slices

Preserve behavior unless the spec/ADR changes. Move in this order unless the code dictates otherwise:

1. extract pure **calculations** from shells and test them at unit altitude (plain data/frames in → out);
2. define or split the **seam** interface from its **adapters**; keep seam interfaces free of I/O and client imports;
3. make shells accept seams, calculations, and explicit inputs (clock/now, config, paths, readers); no concrete adapter construction;
4. wire concrete adapters in the **entrypoint or test harness** (composition root) and pass them to the **orchestrator**;
5. consolidate one declarative **binding** per domain/context; expose multiple orchestrator entrypoints if needed;
6. delete or fold shallow wrappers after their replacements are verified.

Keep changes local and reviewable; do not rename broadly for cosmetic reasons alone. Preserve repository invariants (writer ownership, layer/domain isolation, contract/quarantine rules). Do not commit or push unless the user asks.

**After each slice, evaluate whether it actually improved the architecture** (boundary compliance alone is not enough):

- Did duplicated knowledge decrease? (locality)
- Did the interface become simpler? (interface quality)
- Did implementation details become more hidden? (module depth)
- Did dependencies become more predictable? (architecture)
- Did the cheapest proof become cheaper? (testability)
- Did the number of concepts increase unnecessarily? (complexity control)

**Done when:** each slice runs with boundaries enforced, tests moved to the right altitude, and the architecture evaluation shows a net improvement; no pass-through remains without a real decision.

### 5. Enforce boundaries with executable tests

Add or extend a boundary test (AST/import analysis, or `import-linter` if already adopted) to assert the repository's rules:

- pure calculations/data import no seams, adapters, or service clients;
- shells import calculations and seam interfaces/Protocols only — never concrete adapters;
- only entrypoints and test harnesses construct concrete adapters;
- shared/platform code contains no hardcoded defaults for a single domain/tenant/product and no reads of ambient global config/env/path state outside configuration/entrypoint wiring;
- domain/module isolation rules from the repository (e.g. one domain never imports another; shared platform never imports a domain).

Also enforce the seam rule: a seam must protect an intentional boundary (remote service, SDK, storage, framework detail) or isolate meaningful variation; multiple implementations are strong evidence, but a test double alone does not justify wrapping a trivial internal helper. Run the boundary test after every slice.

**Done when:** the boundary suite fails on each agreed violation and passes on the target structure.

### 6. Move tests to the right altitude

Use the repository's own test standards; every behavior should have one cheapest proof, not duplicate coverage:

| Module kind | Primary test altitude |
|---|---|
| Data declarations and calculations | Unit + contract (pure, no external I/O) |
| Seams and adapters | Behavior — seam (real local/temp dependency or injected test adapter) |
| Shells | Behavior — shell/job (one action shell at a time, real local substitute) |
| Declarative SQL/model logic | Engine-appropriate model/unit tests (if the framework supports static-input unit tests) |
| Custom materialization/engine mechanics | Behavior — engine (real local temp fixture) |
| Orchestrator | Composed e2e on an explicit temp/local environment |
| Entrypoint/trigger | Static/binding tests |
| Owned/open-source service (our Trino/DB/queue, etc.) | Service-backed behavior — real pinned local containers; assert our config/integration contract, never service internals |
| Third-party/closed service we do not control | Contract-pinned fake/stub behind the port for local behavior; opt-in live tests against the real service |

Delete obsolete tests for deleted shallow modules. Do not mock calculations; use real local/temp dependencies and real seams at the boundary. Do not test third-party/engine internals.

**Done when:** each changed behavior has one test at its cheapest altitude, and all moved/removed tests are accounted for.

### 7. Verify and report

Run the repo's static checks/lint/type checks and the targeted tests (cheap first, then behavior/e2e). If requirements/acceptance criteria or docs changed, run traceability/docs-reference checks. Run `git diff --check`. Report files changed, the role map delivered, boundary tests + commands/results, and any deferred work or ADR conflicts truthfully. Leave commits/push for explicit approval.

## Supporting reference

Read [REFERENCE.md](REFERENCE.md) for generic code shapes (declarative binding, calculation, shell, seam/adapters, entrypoint wiring), refactoring recipes, dependency categories, the deletion test, and distilled principles from `improve-codebase-architecture`. Read [HTML-REPORT.md](HTML-REPORT.md) for the self-contained HTML proposal format used at the approval gate.
