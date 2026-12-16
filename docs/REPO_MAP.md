# Repo map — modular-data-engineering

Where things live and which doc to read first.

## Layout

```
src/shipping_mart/     pipeline code (ETL: transforms + TableStore seam + shells)
  generate/            synthetic sources + dirty-data injector (seeded)
  bronze/ingest.py     shared shell: read raw → enforce_source → append bronze + quarantine
  silver/stage.py      shared shell: clean → audit_silver → MERGE silver + append quarantine
  silver/clean.py      pure cores: dedupe, UTC-normalize, locode/TEU/time checks
  gold/runner.py       shared shell: views → spark.sql → assert_product → MERGE on keys
  gold/queries/*.sql   the real gold logic (3 products), reviewable as SQL
  contracts/           check.py (enforce/assert/audit gates) + specs/*.yaml (ODCS)
  io/                  TableStore seam: DeltaStore (real) + MemoryStore (fake)
  pipeline.py          orchestrator: seed/run_bronze/run_silver/run_gold/run_verify/run_fake/run_real
  quarantine.py        shared reject schema (reason_code, rejected_at, source_table)
dags/shipping_mart.py  Airflow DAG: generate → bronze → silver → gold → verify
tests/
  unit/                thin-interface + imperative-shell tests (MemoryStore)
  contract/            ODCS YAML validity
  pipeline/            fake-world e2e (run_fake) + determinism
data/lake/             Delta lake (raw/bronze/silver/gold) — written by make run only
data/reference/        vendored CPPI csv
```

## Which doc first

| Question | Read |
|---|---|
| What are the rules? | `AGENTS.md` (pointers, 30 lines) |
| What do words mean here? | `CONTEXT.md` (module, seam, core, shell, ETL) |
| How does the system fit together? | `docs/design/master/architecture.md` (standing truth) |
| How do we test? | `docs/design/standard/testing.md` (4 altitudes, fixtures) |
| How do we plan/land work? | `docs/design/standard/plans.md` (build plan, tickets, slices) |
| What should the system do? | `docs/functional/shipping-mart.md` (FR/AC) + `fake-world-harness.md` |

## Commands

- `.venv/bin/python -m pytest tests/` — full suite (needs `JAVA_HOME` → Java 17)
- `.venv/bin/python -m shipping_mart.pipeline --scale tiny` — real run (`make run`)
- `make run` / `make test` / `make clean` — same via Makefile

## Environment

- Python 3.11 (`requires-python = ">=3.11,<3.12"`), Spark 3.5 + Delta 3.2, local pip + Java 17
- Java: `/opt/homebrew/opt/openjdk@17` (`export JAVA_HOME=...`)
- Colima `fakeworld-pool-0` VM exists but has no Java/py3.11 — local run is the path
