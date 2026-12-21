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
A full `generate → bronze → silver → gold` run against an explicit temporary Delta lake root with zero production `data/lake/` files touched.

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
