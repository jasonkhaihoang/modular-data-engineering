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
A place where behaviour actually varies behind an interface, with at least two adapters. A single implementation behind an interface is structure, not a seam.
_Avoid_: boundary

**Adapter**:
A concrete implementation sitting at a real seam. `read_delta` against local Delta is a helper; it graduates to adapter when a second storage backend appears.
_Avoid_: driver, backend

**Depth**:
Leverage at the interface: behaviour a caller can exercise per unit of interface learned. Deep is a small interface over rich behaviour.
_Avoid_: abstraction, encapsulation

**Leverage**:
What callers get from depth: one implementation paying back across N call sites and M tests.

**Locality**:
What maintainers get from depth: change, bugs, and verification concentrated in one place.

**Functional core**:
Pure `DataFrame in → DataFrame out` transforms. No file I/O, no Spark session creation, trivially testable.

**Imperative shell**:
`pipeline.py` plus `io/`: moves DataFrames between stores and transforms. Computes nothing.

**Fake-world test**:
An umbrella term for deterministic tests that exercise our code against an isolated, controlled world rather than production dependencies: shell behavior tests (one ingestion/streaming/verify/dbt job) and pipeline e2e behavior tests (composed jobs). Uses real temporary Delta lake roots (`data/lake/` untouched) and fake-world services when an external dependency is needed. Do not test third-party internals; test our observable results and boundary contracts.
_Avoid_: mock test, integration test

**Shell behavior test**:
A fake-world test that exercises one imperative shell/job at a time (for example raw → bronze ingest, streaming bronze micro-batch, watermark ingest, verify, or one dbt pipeline) against real temporary Delta tables. May use a fake-world service when the job calls an external dependency.

**Pipeline e2e behavior test**:
A fake-world test that composes multiple jobs (for example generate → bronze → dbt silver → dbt gold) against an explicit temporary Delta lake root. It proves stage wiring, schema alignment, invariants, determinism, and zero production-lake changes.

**Fake-world service**:
An external dependency supplied by the isolated test world when a behavior test needs it:
- For open-source services available locally (Unity Catalog, Trino, Kafka, Apicurio, Postgres), run the **real service image** pulled from the registry and pin its version; do not replace its implementation — upgrade by changing the image tag.
- For unavailable/closed external services (for example Jira, Claude, MCP), run a stub/fake service whose **input and output data contracts match the real service**. Pin those contracts with contract tests/parity checks so the fake and real service do not diverge.
_Avoid_: mock server, dependency stub (without a contract)

**ETL**:
Extract (seam) + Transform (core) + Load (seam), wrapped in an imperative shell (orchestrator). The plain-language form of functional core + imperative shell.

**Domain**:
A business mart with its own sources, data products, requirements and acceptance criteria (shipping; trade finance). Domain specs live under `docs/functional/domains/`; domain business vocabulary and semantics live in its design doc under `docs/design/domains/`.
_Avoid_: vertical, business unit

**Platform**:
The capabilities shared across domains: ingestion, transformation, orchestration, serving, and the fake-world harness. Platform specs live under `docs/functional/platform/`.
_Avoid_: core, framework

**Test case**:
A numbered scenario (`TC-N`) in a functional spec that pins an edge case and the `AC-N` it defends; enforced by traceability tests.
_Avoid_: test, scenario
