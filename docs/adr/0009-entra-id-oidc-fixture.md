# 0009 — Entra ID OIDC identity fixture (U2M + platform worker service identities), env-driven, no secrets

**Status:** accepted (amended for M5)

**Context:** The platform needs one identity provider for BI/users and non-interactive platform workers, with UC authorizing and vending credentials and no secrets in the repository.

**Decision:**
- `data_platform.auth.EntraOidcConfig` is the env-driven configuration seam (endpoints, UC server settings, Spark catalog auth, Trino auth helpers); it stores no secrets. `.env.example` lists variable names only.
- **M5 prioritizes U2M** for BI/user paths: user Entra token → Superset/Grafana → shared Cube security context → Trino JWT authenticator → UC authorization/vending. Role matrix/UC grants deny bronze/quarantine and other-domain access for analyst roles; no elevated shared principal for user queries.
- **Existing env-driven M2M service principals** are limited to non-interactive platform workers (Airflow, dbt/Spark Thrift Server, streaming). New M2M consumer/agent identities are deferred.
- Local dev remains auth-disabled unless a real tenant fixture is supplied. Live token validation/denial and MinIO vending are pending until user-supplied tenant/MinIO configuration exists; skipped/live items are never marked passed.
- OPA/UC authorization configuration is env-driven and secret-free; role matrix tests pin the policy contract.

**Consequences:** auth is environment-driven and off by default locally; U2M BI adapters and live tenant gates remain implementation/validation items. Config details and pending-tenant requirements are kept in `docs/functional/platform/serving/README.md` §2/§4 and `docs/runbooks/m5-operations.md`.
