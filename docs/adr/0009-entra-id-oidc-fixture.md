# 0009 — Entra ID OIDC fixture (U2M + M2M), env-driven, no secrets in the repo

**Status:** accepted

The master architecture makes Entra ID the identity provider for the platform: U2M tokens for humans/BI and M2M service principals for Airflow, dbt/Spark, streaming, Trino/Cube; Unity Catalog authorizes (OPA/Casbin) and vends storage credentials; Trino passes bearer tokens to UC (ADR 0007). M2a ships the fixture scaffolding (env-driven configuration, docs and config placeholders), not a real tenant.

**Decision:**
- One env-driven config module, `data_platform.auth.EntraOidcConfig` (`src/data_platform/auth.py`). It derives Entra endpoints from the tenant id and exposes UC server settings, Spark catalog auth properties and Trino OIDC placeholders. It stores no secrets; everything comes from the environment.
- **No secret is ever committed.** `.env.example` lists variable names only; `.env` is gitignored; secrets live in the shell/CI secret store (or a local `.env` that is never committed).
- Local dev stays **auth-disabled** (`server.authorization=disable` in the UC image): Spark sends an empty static token (`spark.sql.catalog.<catalog>.token=""`). Enabling auth locally requires a real tenant fixture; the unit tests use fake fixtures and no network.
- **U2M (humans / BI):** humans authenticate interactively (`bin/uc auth login` — auth-code/device login against the U2M app registration), and the resulting bearer token is passed as `UC_TOKEN` (`spark.sql.catalog.<catalog>.token` for Spark, `Authorization: Bearer` for REST/Trino). Bi/BI tool tokens are the same Entra user tokens.
- **M2M (service principals):** `ENTRA_M2M_CLIENT_ID` + `ENTRA_M2M_CLIENT_SECRET` (`client_credentials` grant) acquire a token for `ENTRA_UC_API_SCOPE`. Spark configures the UC OAuth provider (`auth.type=oauth`, `auth.oauth.uri`, `auth.oauth.clientId`, `auth.oauth.clientSecret`, `auth.oauth.scope`, `auth.exchangeForUcToken=true`, `auth.catalogUri=<catalog uri>`), which exchanges the Entra token for a UC token at `/api/1.0/unity-control/auth/tokens`. `fetch_client_credentials_token()` is the M2M helper for non-Spark clients (Airflow/dbt/streaming/Trino/Cube).

### Environment contract (names only)

| Variable | Flow | Meaning |
| --- | --- | --- |
| `ENTRA_TENANT_ID` | both | Directory/tenant GUID; activates the fixture (`EntraOidcConfig.load()` returns `None` without it) |
| `ENTRA_AUTHORITY_HOST` | both | Optional, default `https://login.microsoftonline.com` (sovereign clouds: `https://login.microsoftonline.us`) |
| `ENTRA_U2M_CLIENT_ID` | U2M | App registration for humans/BI (`bin/uc auth login`, Trino OIDC client) |
| `ENTRA_U2M_CLIENT_SECRET` | U2M | Only if the U2M app is a confidential client; env only |
| `ENTRA_M2M_CLIENT_ID` | M2M | Service-principal app registration (Airflow, dbt/Spark, streaming, Trino/Cube) |
| `ENTRA_M2M_CLIENT_SECRET` | M2M | Client secret for the service principal; env only |
| `ENTRA_UC_AUDIENCE` | both | Audience UC accepts (`aud`), typically `api://<uc-api-app-id>` |
| `ENTRA_UC_API_SCOPE` | M2M | Scope requested from Entra, typically `api://<uc-api-app-id>/.default` |
| `UC_TOKEN` | U2M | Static U2M bearer token for local/CLI/Spark runs (`bin/uc auth login`) |

Endpoints derived from the tenant id: issuer `https://login.microsoftonline.com/<tenant-id>/v2.0`, authorize `.../oauth2/v2.0/authorize`, token `.../oauth2/v2.0/token`, JWKS `.../discovery/v2.0/keys`.

### Unity Catalog (0.8) server settings

UC reads any `server.*` setting from `UC_<KEY>` env vars (empty values are ignored). `EntraOidcConfig.uc_server_env()` produces the non-secret set; `docker-compose.yml` carries commented placeholders:

```properties
server.authorization=enable                                   # UC_SERVER_AUTHORIZATION
server.authorization-url=https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/authorize
server.token-url=https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/token
server.client-id=<u2m-client-id>
server.allowed-issuers=https://login.microsoftonline.com/<tenant-id>/v2.0
server.audiences=<uc-api-app-id-or-uri>
# secret only from the environment:
# UC_SERVER_CLIENT_SECRET=<u2m-client-secret>
# OPA authorization (platform authorization plane, ADR 0008):
# server.authorization.provider=opa
# server.authorization.opa.decision-url=http://opa:8181/v1/data/uc/authz
```

### Trino (serving work, validated in M2c / AC-26)

Trino reads Entra as the OIDC IdP for users and passes bearer tokens to UC's Iceberg REST catalog; no static S3/MinIO keys live in Trino config. Placeholders (`EntraOidcConfig.trino_oidc_properties()`):

```properties
http-server.authentication.type=OAUTH2
http-server.authentication.oauth2.issuer=https://login.microsoftonline.com/<tenant-id>/v2.0
http-server.authentication.oauth2.client-id=<u2m-client-id>
http-server.authentication.oauth2.client-secret=<from env, never committed>
http-server.authentication.oauth2.scopes=openid
http-server.authentication.oauth2.audience=<uc-api-app-id-or-uri>
```

UC Iceberg REST catalog properties: `iceberg.rest-catalog.uri=http://unitycatalog:8080/api/2.1/unity-catalog/iceberg`, `iceberg.rest-catalog.security=OAUTH2`, `iceberg.rest-catalog.vended-credentials-enabled=true`, `iceberg.security=read_only`.

### What only the user can provide

No secrets or tenant-specific values exist in the repo. To activate a real Entra fixture, the user must supply (via shell env / secret store, never committed):

1. `ENTRA_TENANT_ID` (and `ENTRA_AUTHORITY_HOST` for non-commercial clouds).
2. A U2M app registration (`ENTRA_U2M_CLIENT_ID`, redirect URI matching UC's `server.redirect-port`, optional `ENTRA_U2M_CLIENT_SECRET`), with delegated consent for the UC API scope.
3. An M2M app registration / service principal (`ENTRA_M2M_CLIENT_ID`, `ENTRA_M2M_CLIENT_SECRET`) with an application permission/role assignment for the UC API scope (`ENTRA_UC_API_SCOPE`).
4. The UC API app registration's audience (`ENTRA_UC_AUDIENCE`, its Application ID URI or client id), and admin consent where the tenant requires it.
5. Optionally an OPA decision service endpoint (`UC_SERVER_AUTHORIZATION_PROVIDER=opa`, `UC_SERVER_AUTHORIZATION_OPA_DECISION_URL`) for UC authorization.

**Consequences:** auth stays disabled by default locally; enabling it is purely environment-driven; unit tests (`tests/unit/test_auth.py`) pin endpoint derivation, secret hygiene and the Spark/UC/Trino config shapes without needing a tenant; U2M interactive login, live token denial/propagation and UC authorization remain serving M5 validation items (ADR 0007/0008).

## M2c status

Finance serving (`finance_dev`) uses the same env-driven contract: Spark catalog auth comes from `EntraOidcConfig.spark_catalog_conf` (U2M static `UC_TOKEN` or M2M OAuth exchange), and the Trino `finance_dev` catalog passes bearer tokens to UC Iceberg REST (`security=OAUTH2`, read-only, no standing MinIO keys). Auth is still **not enabled** in local Compose because no tenant or secrets exist in the repo; live U2M/M2M token validation/token denial and MinIO credential vending remain M5/user-tenant validation items requiring the user-supplied tenant/app registrations in "What only the user can provide" above plus the M5 MinIO service. TC-65 covers the secret-free auth env config and read-only catalog config at unit altitude; no vending or live auth denial is faked in code or service tests.
