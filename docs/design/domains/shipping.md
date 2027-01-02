# Shipping Domain Design

**Status:** draft · business-semantic domain design (ubiquitous language, semantic layer, business logic, data model). Engineering, coding and testing practice: [master architecture](../master/architecture.md). Requirements: [`docs/functional/domains/shipping/README.md`](../../functional/domains/shipping/README.md).

## 1. Ubiquitous Language

**Port**:
A world port in the 15-port shipping universe, identified by its UN/LOCODE.
_Avoid_: terminal, location, hub

**LOCODE**:
The five-character UN/LOCODE identifying a port (e.g. `SGSIN`, `NLRTM`).
_Avoid_: port code, site id

**CPPI**:
Container Port Performance Index — the World Bank ranking and score of a port for a year.
_Avoid_: port index, scorecard

**Vessel**:
A container ship with an IMO identifier and a TEU capacity.
_Avoid_: ship, carrier, asset

**Voyage**:
One sailing of a vessel from an origin port to a destination port, with planned and actual departure/arrival times.
_Avoid_: trip, leg, sailing

**Container event**:
A timestamped movement of a container at a port on a voyage — `LOAD`, `DISCHARGE`, `TRANSHIP`, `GATE_IN`, or `GATE_OUT` — with the TEU moved.
_Avoid_: scan, move, activity

**TEU**:
Twenty-foot Equivalent Unit — the container volume unit carried by a vessel or moved by an event.
_Avoid_: units, boxes

**Port call**:
The occurrence of a voyage at a port (derived from container events and the voyage schedule); counted as `vessel_calls`.
_Avoid_: visit, stop

**Port dwell**:
Hours between the first and last container event of the same voyage at the same port.
_Avoid_: waiting time, stay

**Journey dwell**:
Hours between a container's first and last recorded event across its journey.
_Avoid_: transit time, duration

**Transshipment**:
A container moving from one voyage to another at an intermediate port; counted per container as `transship_count`.
_Avoid_: relay, transfer

**On-time performance**:
Percentage of port-call voyages whose actual arrival is no later than planned arrival.
_Avoid_: punctuality score, SLA

**Lane**:
The origin→destination port pair of a voyage, written `ORIGIN->DEST`.
_Avoid_: route, corridor

**Voyage utilization**:
Loaded TEU on a voyage as a percentage of the vessel's TEU capacity.
_Avoid_: fill rate, load factor

**Delay**:
Hours by which actual arrival exceeds planned arrival (`delay_hrs`; zero or negative when on time or early).
_Avoid_: lateness, slippage

**Port performance**:
The `gold_port_performance` product — port × month view of vessel calls, TEU throughput, average port dwell, and on-time performance.
_Avoid_: port stats

**Voyage economics**:
The `gold_voyage_economics` product — voyage-level view of lane, delay, and utilization.
_Avoid_: voyage stats

**Container journey**:
The `gold_container_journeys` product — container-level view of origin, destination, transshipment count, and journey dwell.
_Avoid_: container path, trace

## 2. Semantic layer and KPIs

| Product | Grain | Dimensions | Measures and definitions |
|---------|-------|------------|--------------------------|
| `gold_port_performance` | port (locode) × month | locode | `vessel_calls` = distinct voyages with `LOAD`/`DISCHARGE` events at the port in the month; `total_teu` = sum of TEU on those events; `avg_dwell_hrs` = mean port dwell over voyage–port pairs in the month; `on_time_pct` = 100 × mean(`on_time`) where `on_time` = 1 if `arr_actual ≤ arr_planned` else 0 |
| `gold_voyage_economics` | voyage (`voyage_id`) | `vessel_id`, `lane` | `utilization_pct` = 100 × loaded TEU ÷ vessel capacity (null-safe when capacity = 0); `delay_hrs` = (`arr_actual − arr_planned`) ÷ 3600; `teu_proxy` = TEU on `LOAD` events |
| `gold_container_journeys` | container (`container_id`) | `origin`, `dest` | `transship_count` = distinct voyages − 1; `total_dwell_hrs` = (`last event − first event`) ÷ 3600 |

**Business invariants:** `avg_dwell_hrs ≥ 0`; `on_time_pct ∈ [0, 100]`; `total_teu > 0`; `utilization_pct ∈ (0, 100]`; `transship_count ≥ 0`; `total_dwell_hrs ≥ 0`; `delay_hrs` may be negative (early arrival).

## 3. Business logic and rules

- **Validity rules:** port references must be in the 15-port LOCODE universe; TEU and vessel capacity must be positive; voyage arrival must not precede departure; timestamps must be parseable; natural keys are required and unique.
- **Business exceptions (quarantine reason codes):** `null_key` (missing identity), `duplicate` (repeated natural key), `bad_timestamp` (unparseable time), `invalid_locode` (port missing or outside the universe), `bad_teu` (null or non-positive TEU/capacity), `arr_before_dep` (arrival before departure). Exceptional rows are quarantined with a reason, never silently dropped; processing continues.
- **Business agreements (contracts):** source agreements pin the accepted shapes for shipping operations (`vessels`, `voyages`, `container_events`) and the CPPI reference (`cppi`); product agreements guarantee the three gold products to consumers — required columns plus non-negative threshold guarantees.
- **Domain boundary:** shipping owns vessel, voyage, container and port semantics, including the 15-port universe. Finance does not reuse shipping entities; only the shared platform practice is common.

## 4. Data modeling

- **Conceptual model:** `Vessel` (natural key `vessel_id`, plus IMO) 1—* `Voyage` (natural key `voyage_id`, origin/dest LOCODEs, planned/actual times) 1—* `Container event` (natural key `event_id`, port LOCODE, event type, event time, TEU). `CPPI` is an independent reference keyed by (`locode`, `year`).
- **Dimensional view:** container events are the fact; dimensions are vessel, voyage, port, and month; CPPI is a port-year attribute dimension.
- **Product grains:** `gold_port_performance` is a monthly port snapshot keyed by (`locode`, `month`); `gold_voyage_economics` is keyed by `voyage_id`; `gold_container_journeys` is keyed by `container_id`.
- **Ownership:** the shipping domain owns these entities and products under its own domain namespace and catalog set (see [ADR 0001](../../adr/0001-catalog-domain-env.md)).

## 5. Medallion tables and views

Platform Medallion rules (write mode, contract gates, storage and catalog
serving) live in the master architecture §6; this section is the shipping
domain inventory.

| Layer | Shipping tables / views | Notes |
|---|---|---|
| Bronze | `vessels`, `voyages`, `container_events`, `cppi` | Delta append-only; grains `vessel_id`, `voyage_id`, `event_id`, (`locode`, `year`); `container_events` CDC stream + batch sources; `cppi` watermark reference ingestion; quarantine per source |
| Silver | `silver_vessels`, `silver_voyages`, `silver_container_events`, `silver_vessels_quarantine`, `silver_voyages_quarantine`, `silver_container_events_quarantine`, `silver_port_reference_history` | dbt merge-after-audit; keys `vessel_id`, `voyage_id`, `event_id`; quarantine reason codes for null/duplicate/bad TEU/locode/timestamp/arrival-order; SCD2 port reference history keyed by (`locode`, `year`) |
| Gold batch | `gold_port_performance`, `gold_voyage_economics`, `gold_container_journeys` | Delta UniForm; keys (`locode`, `month`), `voyage_id`, `container_id`; grains and KPIs in §2 |
| Gold RT | `gold_port_performance_rt` | Native Iceberg streaming-owned keyed by (`locode`, `month`); CDF window recomputes affected keys; late updates overwrite; replay idempotent |
| Cube semantic views | `shipping_port_performance`, `shipping_voyage_economics`, `shipping_container_journeys`, `shipping_port_performance_rt` | Domain-prefixed views over the shipping Ossie model; measures/dimensions from §2 |

## 6. M4 semantic-layer model

- **Ownership:** domain-owned Ossie input in `semantic/shipping/` is
  environment-agnostic; the platform generator resolves `<domain>_<env>` and
  emits domain-prefixed Cube cubes/views. One Ossie model per Cube view
  (`shipping_port_performance.ossie.yaml`,
  `shipping_voyage_economics.ossie.yaml`,
  `shipping_container_journeys.ossie.yaml`,
  `shipping_port_performance_rt.ossie.yaml`) owns the datasets, dimensions, KPI
  metrics and AI context; `semantic/shipping/contract.yaml` names the required
  views, gold datasets, dimensions and metrics the platform validates before
  generation. `python -m data_platform.semantic generate --domain shipping
  --env dev` resolves the catalog and writes the Cube model under the
  gitignored `build/cube/model/` directory (build/start artifact, never
  committed).
- **Datasets and semantic views:** Ossie datasets cover the batch gold products
  and the RT product; Cube views are listed in §5. Measures and dimensions follow
  §2.
- **Batch vs RT:** standard gold is batch Delta UniForm; `gold_port_performance_rt`
  is the streaming-owned native Iceberg near-real-time port view. Superset runs
  governed KPI dashboards over Cube SQL API; Grafana runs RT ops dashboards over
  `shipping_port_performance_rt` through Cube SQL API.
- **First BI prototype content:** `shipping_port_performance` (port performance
  KPI dashboard) for the Superset vs Metabase visual comparison.

## 7. Acceptance mapping

| AC | Domain element |
|----|----------------|
| AC-5 Gold non-empty | the three product definitions above produce non-empty results for the shipping dataset |
| AC-6 Gold sane | the business invariants in §2 hold for all product rows |
| AC-27 Canonical semantic models | the shipping Ossie model covers the shipping gold and RT datasets, dimensions and KPI metrics; shipping Cube views are domain-prefixed and derived from it. Evidence: `tests/contract/test_semantic_models.py::test_shipping_models_declare_required_dimensions_and_kpi_metrics`, `tests/unit/test_semantic_generation.py::test_every_generated_metric_maps_to_its_ossie_definition`, `tests/unit/test_semantic_generation.py::test_generation_is_byte_stable_across_processes` |
