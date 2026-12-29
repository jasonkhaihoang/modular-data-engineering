# Shipping Mart

A modular shipping data mart across 15 world ports: testable transforms, SQL-first gold, ODCS contracts on sources and products.

## Language

**Module**:
Anything with an interface and an implementation: a function, class, package, or tier-spanning slice.
_Avoid_: component, service, unit

**Interface**:
Everything a caller must know to use a module correctly: type signature plus invariants, ordering constraints, error modes, required configuration, and performance characteristics.
_Avoid_: API, signature

**Seam**:
The interface at the I/O edge that shells depend on. Adapters implement it and perform the I/O. A seam is justified by real variation: at least two adapters (e.g. `DeltaStore` for real/temporary Delta and `MemoryStore` for the explicit seam test).
_Avoid_: boundary, gateway

**Adapter**:
A concrete implementation of a seam that performs the I/O (`DeltaStore`, `MemoryStore`, Unity Catalog and Trino adapters). Pure address resolution or metadata parsing is a calculation, not an adapter.
_Avoid_: driver, backend, helper

**Depth**:
Leverage at the interface: behaviour a caller can exercise per unit of interface learned. Deep is a small interface over rich behaviour.
_Avoid_: abstraction, encapsulation

**Leverage**:
What callers get from depth: one implementation paying back across N call sites and M tests.

**Locality**:
What maintainers get from depth: change, bugs, and verification concentrated in one place.

**Data**:
Inert facts and declarations with no behaviour, ordering or I/O: domain rules/tables, ODCS specs, `DomainBinding` values, resolved addresses.
_Avoid_: payload, config blob

**Calculation**:
Pure logic with explicit inputs and return values and no side effects; deterministic and unit-testable. A calculation can be a deep module composed of smaller calculations. Batch dbt SQL models are calculations.
_Avoid_: action, handler

**Shell**:
Imperative code that owns workflow, ordering and side effects; shells may call other shells. A shell collaborates through calculations and seams, never concrete adapters.
_Avoid_: action, wrapper

**Orchestrator**:
The top-level application shell that sequences the other shells. Entrypoints and test harnesses wire concrete adapters and invoke the orchestrator; they are not orchestrators.
_Avoid_: controller, service runner

**Entrypoint**:
An outer trigger shell for one execution context — CLI `main`, Airflow DAG task, streaming service `main`, or test harness. It is the composition root for that process/test: constructs concrete adapters, invokes the orchestrator or a shell, and owns delivery concerns such as schedules and exit codes.
_Avoid_: action, controller

**Behavior test**:
A test that exercises our application shells/jobs against real local dependencies using deterministic synthetic/seeded data (for example real Spark + real temporary Delta tables); includes shell, dbt, pipeline e2e and service-backed behavior tests. Unit and contract tests are separate; behavior tests are not called pipeline behavior tests.

**Synthetic data**:
Deterministic seeded fixtures and injected dirty rows used by unit and behavior tests. Synthetic data is test input, not a fake service; there are no fake services today.

**Shell behavior test**:
A behavior test exercising one imperative shell/job at a time (raw → bronze ingest, streaming bronze micro-batch, watermark ingest, verify, or one dbt pipeline) against real temporary Delta tables; no external service is needed unless the job crosses that boundary.

**Pipeline e2e behavior test**:
A behavior test composing multiple jobs (for example generate → bronze → dbt silver → dbt gold) against an explicit temporary Delta lake root; proves stage wiring, schema alignment, invariants, determinism and zero production-lake changes.

**Service-backed behavior test**:
A behavior test that runs our code against real pinned internal service images (Unity Catalog, Trino, Kafka, Apicurio, Postgres) in a controlled Compose world with controlled test data. The service implementation is real, not faked; its lifecycle and state are owned by the test world. Requires Docker/Compose; included in default `pytest` and skips when services are down (marked `service`).

**Live test**:
An opt-in test against real external services we do not control (third-party SaaS, production APIs). Requires credentials/network and is marked `live`; reserved for external-only checks. Open-source services we run ourselves are service-backed behavior tests, not live tests.

**ETL**:
Extract (seam/adapter) + Transform (calculation) + Load (seam/adapter), wrapped in a shell (orchestrator).

**Domain**:
Domain functionality: a business mart with its own sources, business rules, data products, requirements and acceptance criteria (shipping; trade finance), plus its semantic models, KPIs and dashboard content. Domain code lives under `src/<domain>/` and `dbt/<domain>/`; domain specs live under `docs/functional/domains/<domain>/README.md` with verification coverage in `coverage/`; domain business semantics live under `docs/design/domains/`. Domains do not import or reuse each other's models.
_Avoid_: vertical, business unit

**Platform**:
Platform/infrastructure functionality: the shared capabilities and wiring across domains — ingestion, transformation, orchestration, serving, semantic-layer runtime, contracts/Avro mechanics, behavior-test harness, CI and local service wiring. Platform code lives under `src/data_platform/`, shared dbt macros under `dbt/shared/`, and specs under `docs/functional/platform/<spec>/README.md` with verification coverage in `coverage/`. Platform holds no domain business logic and must not import domain packages.
_Avoid_: core, framework

**Semantic view**:
A named Cube view in the semantic layer that exposes domain dimensions and metrics over underlying datasets; queries compile to SQL pushed down to Trino. It is logical — no storage, cache or pre-aggregation — not a database `CREATE VIEW`.
_Avoid_: SQL view, materialized view

**Verification coverage**:
The plan in a functional spec's `coverage/` folder proving each `AC-N`: normative test cases (`TC-N`) plus other verification mechanisms such as smoke commands, snapshots, mutation proofs, artifact/state assertions and service or manual checks. Tests are one part of verification, not the whole of it.
_Avoid_: test plan, QA checklist

**Test case**:
A numbered scenario (`TC-N`) in a functional spec's `coverage/` folder that pins an edge case and the `AC-N` it defends; test cases are one part of verification coverage alongside smoke commands, snapshots, mutation proofs and other checks. Enforced by traceability tests.
_Avoid_: test, scenario
