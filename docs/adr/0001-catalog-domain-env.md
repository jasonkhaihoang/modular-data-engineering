# 0001 — Catalog = domain × environment; schema = layer

**Status:** accepted

We run multiple domains (shipping, finance) on one shared platform practice, each with `dev`, `test`, and `prod` environments, and plan to split the repo into one repo per domain later. A single `unity` catalog with domain-prefixed schemas (`shipping_gold`) cannot cleanly separate environments per domain or match future repo ownership, while adding domain prefixes to every table would leak namespaces into the data model.

**Decision:** The Unity Catalog catalog name identifies domain × environment — `shipping_dev`, `shipping_test`, `shipping_prod`, `finance_dev`, `finance_test`, `finance_prod`. Schemas are the layers: `bronze`, `silver`, `gold`. Tables are the entity. `DATA_ENV` selects the environment suffix (default `dev`). Local lake paths mirror the domain: `data/lake/<domain>/<layer>/<entity>`. Trino has one catalog properties file per `<domain>_<env>`, and DBeaver connects per catalog/schema.

**Considered options:**
- Single `unity` catalog with `<domain>_<layer>` schemas — rejected: envs need separate catalogs, schema names get polluted, and it does not map to domain repos.
- One catalog per environment with domain schemas (`dev.shipping_gold`) — rejected: catalog should scope domain ownership as well as environment.
- One catalog per layer — rejected: layers are schemas, not ownership boundaries.

**Consequences:** Spark configures `spark.sql.catalog.<domain>_<env>` (the UC Spark client uses the Spark catalog name as the UC catalog name). Every new domain/environment adds a catalog plus a Trino properties file. Domain isolation (AC-20) is enforced through catalog and path naming. A future shipping/finance repo split hands each domain its own catalog set under the same naming rule.
