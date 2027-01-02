# Repo map

Short router for agents working in this repo. Repo-wide rules: `AGENTS.md`; language pointers: `CONTEXT.md` (platform → `docs/design/master/`, domain → `docs/design/domains/`); system design: `docs/design/master/architecture.md`.

## Task routes

| Task | Start here |
|---|---|
| Change platform mechanics | `src/data_platform/`, `dbt/shared/`, `scripts/`, `docs/functional/platform/` |
| Change a domain rule, model, or product | `src/<domain>/`, `dbt/<domain>/`, `semantic/<domain>/`, `docs/design/domains/<domain>.md` |
| Add or change tests | `tests/`, `docs/design/standard/testing.md`, `test-map.json` |
| Change requirements or acceptance criteria | `docs/functional/<area>/<spec>/README.md` and sibling `coverage/` |
| Plan, ship, or review work | `docs/design/standard/plans.md`, `docs/design/standard/cicd.md`, `CODING_STANDARDS.md` |
| Run or query the local platform | `docs/runbooks/m4-semantic-stack.md`, `Makefile`, `scripts/start-platform.sh` |
| Understand decisions or boundaries | `docs/design/master/architecture.md`, `docs/design/domains/`, `docs/adr/` |
| Understand code architecture and vocabulary | `docs/design/master/architecture.md` §1.1, `docs/design/standard/testing.md`, `docs/design/domains/<domain>.md`, `CONTEXT.md` |

## Layout

```text
src/data_platform/   shared platform: seams, shells, CDC, streaming, semantic runtime
src/<domain>/        shipping and finance domain code
dbt/<domain>/        domain dbt projects; dbt/shared/ holds shared macros/materializations
semantic/<domain>/   Ossie models; dashboards/<domain>/ holds BI configs
tests/               unit/, contract/, behavior/, pipeline/, service/, live/
docs/                functional/, design/, adr/, runbooks/, roadmap/, verification/, plans/
cdc/ dags/ conf/ trino/   OLTP DDL and Debezium config, Airflow DAGs, runtime and catalog config
```

## Commands

- `make static-check` — static checks and ruff.
- `.venv/bin/python -m pytest tests/unit tests/contract -q` — fast suite.
- `make test` — default suite; `make test-service` — service-backed suite.
- `make platform-up` — start the local Compose platform; `make platform-down` — stop it.
- Full targets: `Makefile`; CI: `.github/workflows/ci.yml`; AI review: `.github/workflows/ai-review.yml`.

## Local services

- Stack startup, dashboards, and verification: `docs/runbooks/m4-semantic-stack.md`.
- Trino HTTP: `http://localhost:8081`; catalogs `shipping_dev` and `finance_dev`, schema `gold`.
- DBeaver: Trino JDBC `jdbc:trino://localhost:8081/shipping_dev/gold`, user `shipping-mart`, empty password.

## Find things

- Search with `rg`/`glob`; changed-path test routing is in `test-map.json`.
- Detailed testing layout and rules: `docs/design/standard/testing.md`.
- Child module rules win when a nested `AGENTS.md` exists.
