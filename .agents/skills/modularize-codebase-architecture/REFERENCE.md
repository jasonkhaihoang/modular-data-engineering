# Modularize Codebase Architecture — Reference

Companion to [SKILL.md](SKILL.md). Apply this in any repository: adapt names, frameworks and test commands to the host repo's own language docs. Load the `codebase-design` skill for the deeper vocabulary of module, interface, depth, seam, adapter, leverage and locality. For the approval-gate HTML report format, see [HTML-REPORT.md](HTML-REPORT.md).

## Code shapes

### Data — declarative and inert

```python
@dataclass(frozen=True)
class DomainBinding:
    domain: str
    env: str
    contracts: Mapping[str, str]
    tables: tuple[str, ...]
    invariants: Mapping[str, tuple[Callable, ...]]

APP_BINDING = DomainBinding(domain="billing", env="dev", ...)
```

No methods with I/O or ordering; no environment reads inside calculation functions. A unit test validates the binding's required fields.

### Calculation — pure logic

```python
def select_pending_changes(raw, schema, validate, previous_cursor, existing_keys, *, now):
    valid, rejected = validate(raw, schema)
    pending = ...
    quarantine = ...
    next_cursor = ...
    return pending, quarantine, next_cursor
```

- Explicit inputs and return values; deterministic; no store, clock, env or file reads.
- Can be a deep module: a tiny public interface over internal helper calculations.
- Can call other calculations; never seams or adapters.
- Unit/contract tests are the default proof. Declarative SQL models are calculations in concept; engine mechanics still need engine-level behavior tests where the engine executes them.

### Shell and orchestrator — workflow and effects

```python
def ingest_batch(
    store: RecordStore, layout: AddressLayout, entity, read_fn, schema, validate,
    key_columns, *, now=None,
):
    raw = read_fn()
    previous = read_cursor(store, layout, entity)
    existing = read_existing_keys(store, layout, entity)
    pending, quarantine, next_cursor = select_pending_changes(...)
    store.write(f"bronze_{entity}", pending, mode="append")
    store.write(f"bronze_{entity}_quarantine", quarantine, mode="append")
    if next_cursor is not None:
        store.merge(f"cursor_{entity}", control_state, ["source"])
```

- Shells own ordering and side effects; they may call other shells.
- Shells receive seams, calculations, and explicit configuration; they never construct concrete adapters.
- **Orchestrator** = top-level application shell that sequences the other shells (workflow/job logic).
- **Entrypoint** = CLI `main`, scheduled DAG task, worker/service `main`, HTTP handler, or test harness: the composition root for its process/test. It wires concrete adapters, invokes the orchestrator/shell, and owns schedules/exit codes. It is not the orchestrator.
- One declarative binding per domain/context; a domain may expose **multiple orchestrator entrypoints** (DAGs/commands/jobs). Triggers and schedules live on entrypoints.

### Seam and adapter — separate modules

```python
# seams/record_store.py — interface only; no client imports
class RecordStore(Protocol):
    def read(self, logical: str) -> Frame: ...
    def write(self, logical: str, frame: Frame, *, mode: str = "overwrite") -> None: ...
    def merge(self, logical: str, frame: Frame, keys: list[str]) -> None: ...
    def exists(self, logical: str) -> bool: ...

# adapters/postgres_store.py — concrete I/O
class PostgresStore:
    def __init__(self, connection, layout: AddressLayout): ...
    def write(self, logical, frame, *, mode="overwrite"): ...

# adapters/in_memory_store.py — explicit test adapter
class InMemoryStore: ...
```

- **Seam** = interface protecting an intentional boundary or meaningful variation; **Adapter** = concrete implementation performing I/O.
- Pure address resolution and pure parsing are calculations, not seams/adapters.
- A seam must protect an intentional boundary (remote service, SDK, storage, framework detail) or isolate meaningful variation. Multiple implementations (e.g. production + injected test/local adapter) are strong evidence; a test double alone does not justify wrapping a trivial internal helper in a Protocol.
- Shells import seams and calculations only; entrypoints/test harnesses import adapters.

### Entrypoint / test harness — composition root

```python
# entrypoint: CLI / scheduled job / service main
def main():
    layout = AddressLayout(binding.domain, binding.env, root=...)
    store = PostgresStore(connection, layout)        # concrete adapter
    orchestration.run_sync(APP_BINDING, store=store, layout=layout)

# test harness: local/temp substitute
def test_rerun_is_idempotent(client, tmp_path):
    layout = AddressLayout("billing", "test", root=tmp_path)
    store = LocalTempStore(client, layout)
    ingest_batch(store, layout, ...)
```

Tests are not orchestrators: they wire test adapters and invoke the orchestrator/shell.

## Refactoring recipes

| Smell | Move |
|---|---|
| Calculation reads env/clock/file/global or writes a store | Pass explicit inputs/return values; move I/O to a shell or adapter |
| Shell constructs/imports a concrete adapter | Accept the seam interface; construct adapters in entrypoint/test harness |
| Seam interface and adapters live in the same module | Split `seams/<name>` (interface only) and `adapters/<name>` (I/O); shells import seams, entrypoints import adapters |
| Shared/platform code hardcodes a single domain/tenant/product or reads ambient global config/env/path state | Move config into the declarative binding/entrypoint; pass explicit values; no hidden defaults |
| Duplicated shell lifecycle across shells | One orchestrator/shared shell owns setup/cleanup/wiring; smaller shells own only their step |
| Same binding/config copied across entrypoints/tests | One declarative binding per domain/context consumed by multiple orchestrator entrypoints |
| Business rule/condition/threshold inside a shell | Extract to a pure calculation; shell only calls it and performs effects |
| Module only forwards one function | Apply the deletion test; fold into caller until it hides a real decision |
| Declarative model logic not unit-tested | Add static-input model tests where the framework supports them; keep engine mechanics at behavior altitude |
| Duplicate tests prove the same behavior at different altitudes | Keep the cheapest proof; delete redundant higher-altitude test |

## The deletion test

Imagine deleting the module and inlining its body into every caller:

- **Complexity vanishes** → it was a pass-through; delete it.
- **Complexity reappears duplicated** across callers → it hides a real decision/policy/coordination; keep it. If its interface is still as large as the implementation, deepen the interface (hide more) rather than leaking details to callers.
- **Complexity remains in one place but with no clear owner** → move related knowledge behind one cohesive deep module.

Apply the test to calculations, shells, seams and adapters alike.

## Dependency categories

| Category | What varies | Seam / test strategy |
|---|---|---|
| **In-process** | Pure calculation / in-memory data | No seam; unit-test the calculation directly |
| **Local-substitutable** | Local temp stand-in exists (temp DB/file/queue) | Seam adapter + local substitute; behavior tests |
| **Remote-owned** | Our own service over network | Port + production adapter + in-memory/test adapter |
| **True external** | Third-party service we don't control | Injected port + test/mock adapter; live tests isolate boundary |

## Service-boundary testing

- **Owned/open-source services we can run** (our Trino, Unity Catalog, Kafka, Postgres, queue, etc.): run the real pinned service locally in a container/temp fixture — **service-backed behavior**. Assert only our configuration and observable integration contract (tables, rows, denial, read-only behavior), never the service's internals; skip cleanly when services are unavailable, and remember a skipped check is not evidence.
- **Third-party/closed services we do not control**: put the dependency behind a port and use a **fake/stub service or adapter** for local behavior tests, pinned by an API/data-parity contract so the fake cannot silently diverge from the real service. Keep **live** tests opt-in against the real third-party/production service (credentials/network required).
- Do not use a fake service to pretend missing owned-service state exists; for service-backed tests, use seeded real test data or skip honestly.

## Locality — worked example (data engineering)

Requirement: publish a dataset only when its quality score meets the required threshold (95%; critical datasets 99%).

**Poor locality:** threshold config, threshold resolver, quality score computation, score comparison, publication decision and publication trigger are split across orchestrator, validation service, policy, helper, config and adapters. Understanding or changing the rule means collecting knowledge from many places; a critical-tier rule may require edits in several modules.

**Good locality:**

```text
dataset_publisher/
├── calculations/
│   └── publication_eligibility.py   # decide_publication(score, classification) -> Approved | Rejected
├── shells/
│   └── publish_dataset.py           # read score via seam → decide → publish via seam
├── seams/
│   ├── quality_reader.py
│   └── publisher.py
├── adapters/
│   ├── warehouse_quality_reader.py
│   └── warehouse_publisher.py
└── orchestrator.py
```

```python
# calculation: owns the complete business decision
def decide_publication(quality_score: float, dataset_classification: str) -> PublicationDecision:
    threshold = 99.0 if dataset_classification == "critical" else 95.0
    if quality_score >= threshold:
        return Approved()
    return Rejected(reason="Quality threshold not met", required=threshold, actual=quality_score)

# shell: coordinates only
def publish_dataset(dataset, quality_reader, publisher):
    score = quality_reader.get_score(dataset)
    decision = decide_publication(score, dataset.classification)
    if isinstance(decision, Approved):
        publisher.publish(dataset)
    return decision
```

The rule can be understood, changed and unit-tested in one calculation without understanding warehouse implementation, publication mechanics or lifecycle. File count is not the point: seven modules can have good locality when the rule lives in one calculation; three modules can have poor locality when the rule is scattered between orchestrator, helpers and config.

**Simplest mental model:** when a requirement changes, how much of the codebase must I understand and touch to make that change correctly?

## Seam discipline & testing

- **Seam justification:** a seam must protect an intentional boundary (remote service, SDK, storage, framework detail) or isolate meaningful variation. Multiple implementations (production + test/local adapter) are strong evidence of its value, but not an absolute requirement. A test double alone does not justify wrapping a trivial internal helper in a Protocol.
- **Internal vs external seams:** internal seams are private implementation helpers; don't expose them through the module interface just because tests use them.
- **The interface is the test surface:** tests assert observable behaviour through the interface and survive internal refactors.
- **Replace, don't layer:** delete tests for deleted shallow modules; keep tests at the new interface.

## Failure-mode ownership

| Failure | Owner |
|---|---|
| Invalid business input; business invariant violation | Calculation / domain policy |
| Network timeout; DB connection failure; SDK/transport error; low-level idempotent transport retry/backoff | Adapter (map to seam-defined error; do not leak SDK exceptions inward) |
| Application-level retry/recovery policy; mapping infrastructure failure to application outcome | Shell / orchestrator |

## Distilled principles from `improve-codebase-architecture`

- **Scope by hot paths (YAGNI):** user direction first; otherwise recent `git log` paths. Read spec/glossary/ADRs before designing.
- **Fresh-context exploration:** use a fresh explore sub-agent; note friction, shallow modules, leaks.
- **Deletion test** (above).
- **Seam discipline** (above).
- **Dependency categories** (above).
- **Design It Twice:** when an interface is unclear, spawn 3+ sub-agents with different constraints (minimal, flexible, common-case, ports & adapters); compare depth, locality, seam placement.
- **Before/after visual report + recommendation strength:** show candidates (Strong / Worth exploring / Speculative) and a top recommendation before broad work; keep review artifacts ephemeral unless promoted.
- **ADR discipline:** do not re-litigate accepted ADRs; surface real friction and propose an ADR.
- **Grilling loop:** after picking a candidate, walk constraints/dependencies/interface/tests with the user; record durable terms in the owning language doc and decisions in ADRs.
