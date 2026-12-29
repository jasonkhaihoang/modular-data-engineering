# 0010 — Pipeline framework boundary: Spark-native core, dbt for SQL, defer dlt and SDP

**Status:** accepted

**Context:** The repository has two similarly named pipeline tools in the ecosystem:

- `dlt` is the open-source **data load tool** (Python EL library: cursor/state, schema contracts, destinations, Delta via `deltalake`/delta-rs).
- **Delta Live Tables (DLT)** on Databricks has evolved into **Spark Declarative Pipelines (SDP)** (open-source Spark 4.1+: flows, streaming tables, materialized views, Auto CDC).

The repo pins Spark 4.0.5 + Delta 4.4.1 + UC Spark connector 0.8 + `dbt-core>=1.10,<2` + `dbt-spark 1.11.1` (ADR 0008), `dbt` owns batch silver/gold SQL (ADR 0002), and bronze/silver/gold identity, ODCS contract gates plus reason-coded quarantine, and Unity Catalog governance are platform responsibilities. Adopting another ingestion/pipeline framework would add a second runtime, storage layout, catalog or state convention, and increase the testing/maintenance surface rather than reduce it.

**Decision:**

- Keep the Spark-native ingestion/transform core and `dbt` for batch silver/gold transformations.
- Do **not** adopt `dlt` for core bronze ingestion now: its delta-rs/filesystem writes, `_dlt_pipeline_state`/special folders, and schema-contract modes (`evolve`/`freeze`/`discard_row`/`discard_value`) do not replace our Spark/Delta/UC catalog-managed path or ODCS gate + reason-coded quarantine. A narrow extractor-only spike for future REST/API sources remains possible.
- Defer **Spark Declarative Pipelines (SDP)**. Its programming guide is available in Spark 4.1.1+ documentation (not Spark 4.0.5), and Auto CDC requires a catalog implementing DSv2 row-level operations with persistent metadata. Revisit only after Spark 4.1/4.2 + `dbt-spark` compatibility and a UC OSS + Delta + SDP gate pass; `dbt` remains the batch transform owner.
- Custom code keeps only domain semantics, ODCS contract/quarantine mechanics, and seams; generic mechanics should be delegated to a framework where the pinned stack fits.

**Adoption test for future libraries:**

1. Owns a standard mechanism we should not maintain.
2. Fits the pinned Spark/Delta/UC/dbt stack and existing ADRs.
3. Has a clean configuration seam; tests stay at our integration boundary.
4. Does not own a second storage layout, catalog or state convention.
5. Has a clear exit path.

**Revisit triggers:**

- Spark 4.1/4.2 + `dbt-spark` compatibility and an SDP + UC OSS + Delta row-level-operations gate pass.
- Three or more REST/API sources where `dlt` verified connectors beat our extractor, or a confirmed `dlt` proof-of-concept reduces maintenance without a second runtime.
- A concrete maintenance pain that a library removes without a second runtime.

**Considered options:** adopt `dlt` for all bronze loads (rejected: duplicate Spark/Delta/UC semantics and state); replace dbt silver/gold with SDP materialized views/streaming tables (rejected/deferred: Spark 4.1+ requirement, overlaps ADR 0002, custom CDF/SCD2 materializations and RT retract/UC Iceberg sink); keep custom code for all generic mechanics (rejected: delegate standard mechanisms where they fit).

**Consequences:** ingestion/transform code stays Spark-native and tested with existing temp-Delta behavior harnesses; `dbt` native `unit_tests:` may cover SQL model logic while custom materializations remain behavior—dbt; dlt/SDP decisions do not need re-litigation until a revisit trigger fires.
