# 0002 — dbt owns batch silver and gold transformations

**Status:** accepted

Batch transformations need declarative SQL, lineage, tests and incremental processing across two domains that will later split into separate repos.

**Decision:** one dbt project per domain, using the `dbt-spark` adapter against a Spark Thrift Server configured with Delta extensions. Airflow triggers dbt per domain/layer; Spark executes the SQL. dbt owns the batch **silver and gold** models; bronze ingestion stays in Spark ingestion shells with contract gates and quarantine. Every scheduled incremental model reads **only** the Delta CDF change window of its upstream table (no full-table rescans), runs data tests, routes rejects to quarantine models, and MERGEs on natural keys; a control table records the last processed Delta version per model. dbt Mesh/Loom comes later for cross-domain work.

**Considered options:**
- Keep PySpark core functions + Spark SQL wrapper shells — rejected as the target architecture: less declarative, no dbt lineage/test ecosystem; the existing Python silver/gold pipeline is migrated.
- dbt owns gold only — rejected: leaves silver logic outside dbt and duplicates the transform surface.
- dbt for streaming — rejected: dbt has no native micro-batch streaming; streaming stays native Spark Structured Streaming.

**Consequences:** the local stack adds a Spark Thrift Server; dbt tests and model docs participate in AC/TC traceability; incremental correctness depends on CDF being enabled on upstream Delta tables and on the version control table.
