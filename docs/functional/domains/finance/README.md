# Finance (Trade Finance) Domain — Functional Spec

**Status:** draft · **Audience:** builder + reviewer

Business context: [Vesper Maritime & Trade Group](../../../business/vesper-business-context.md).
Domain requirements for the trade-finance mart on the shared data mesh. Shared mechanics (ingestion, transformation, orchestration, serving, testing harness) live under [`../platform/`](../../platform/) and are identical in practice to the shipping domain.

## 1. Goal

Build a small, modular **trade-finance** data mart covering applicants, letters of credit (LCs), and document presentations: testable transforms, SQL-first gold, and ODCS contracts on source and products. It is the second domain on the same platform practice as shipping.

## 2. Scope

**In:**
- Synthetic source generator for `applicants`, `letters_of_credit`, `presentations` with deliberate dirty data.
- Bronze/silver in Python transforms, gold in SQL, 3 gold products, 4 ODCS contracts (1 source + 3 gold), unit test per transform, one-command local run, domain Airflow DAG.
- Storage: raw Parquet landing → Delta Lake for bronze/silver/gold under the `finance` domain namespace.

**Out:** cross-domain joins (separate domain), streaming, BI dashboards, PII, production deploy.

## 3. Sources

```mermaid
flowchart LR
    GEN[Synthetic trade-finance generator<br/>applicants, letters_of_credit, presentations] --> RAW[(raw/ parquet)]
    RAW --> BRONZE[bronze Delta]
```

- **S1 · Synthetic trade-finance events (generated):** corporate applicants, letters of credit, and document presentations with **deliberate dirty data**: null keys, duplicate events, invalid currency, unknown document type, non-positive/null amounts, expiry before issue, bad timestamps.
- Generator is seeded (`--seed`) so dirty rows are reproducible for tests and demos.

## 4. Entities

```mermaid
erDiagram
    APPLICANT ||--o{ LETTER_OF_CREDIT : opens
    LETTER_OF_CREDIT ||--o{ PRESENTATION : receives
    APPLICANT {
        string applicant_id PK
        string applicant_name
        string country
        string credit_rating
    }
    LETTER_OF_CREDIT {
        string lc_id PK
        string applicant_id FK
        string currency
        double amount
        timestamp issue_date
        timestamp expiry_date
    }
    PRESENTATION {
        string presentation_id PK
        string lc_id FK
        string doc_type
        double amount
        timestamp presented_date
        string discrepancy_code
    }
```

## 5. Data products (gold)

| Product | Grain | Key metrics |
|---------|-------|-------------|
| `gold_lc_exposure` | applicant × currency | LC count, total issued, total drawn, utilization % |
| `gold_portfolio_summary` | month × currency | LC count, issued amount, drawn amount, utilization % |
| `gold_document_discrepancies_and_causes` | presentation (`presentation_id`) | `presentation_id`, `presented_date`, `doc_type`, `discrepancy_code`, `discrepancy_reason`; month × doc_type counts/rate and cause slices via Cube semantic views |
| `gold_document_late_presentation_ops_rt` (streaming, native Iceberg) | presentation (`presentation_id`) | focused B/L late-presentation ops queue (`lc_id`, `doc_type`, `amount`, `presented_date`, `discrepancy_code`, `discrepancy_reason`) from Delta CDF; reason updates mutate the row, rows leaving the filter are retracted |

### M4 product changes (aligned business decisions)

- `presentations` adds nullable `discrepancy_reason`: `LATE_PRESENTATION` allows
  `SELLER_PROCESS`, `CARRIER_DELAY`, `PORT_DELAY`, `UNKNOWN`;
  `AMOUNT_MISMATCH` and `MISSING_DOCUMENT` allow `SELLER_PROCESS` or `UNKNOWN`;
  `NONE` has null reason.
- Batch gold becomes presentation-grain
  `gold_document_discrepancies_and_causes` (all presentations, including `NONE`
  rows with null reason) with Cube semantic views `finance_document_discrepancies`
  (month × doc_type) and `finance_discrepancy_causes` (month × doc_type ×
  discrepancy_code × discrepancy_reason).
- RT ops product: native Iceberg `gold_document_late_presentation_ops_rt`
  replaces the retired `gold_document_discrepancies_rt` month × doc_type
  aggregate. It contains only
  `doc_type = BILL_OF_LADING` + `discrepancy_code = LATE_PRESENTATION`, keyed by
  `presentation_id`, preserving `discrepancy_reason` and the relevant
  presentation fields, and is exposed as Cube view
  `finance_document_late_presentation_ops_rt`. A reason update mutates the
  existing row; a presentation leaving the filter (document type or discrepancy
  code update) is retracted; no-change windows, checkpoint restart and replay
  are idempotent. Every row requires buyer waiver by definition of the queue
  filter (no constant column or semantic flag is stored/exposed);
  `shipping_line_responsible` is derived from `discrepancy_reason` in the
  semantic view. Batch vs RT grain/feature differences are documented as a
  deliberate M4 decision.
- Acceptance criteria and test cases are updated with the M4 implementation
  tickets.

## 6. Functional requirements

- **FR-11 Generate (finance):** seeded generator emits source rows for `applicants`, `letters_of_credit`, `presentations` + a dirty-data manifest (raw Parquet for batch dev; OLTP Postgres seed for CDC streaming).
- **FR-12 Silver clean (finance rules, dbt SQL models):** dedupe by PK, UTC-normalize timestamps, validate `credit_rating`, `currency ∈ {USD, EUR, GBP, CNY}`, `amount > 0`, `expiry_date ≥ issue_date`, `doc_type ∈ {INVOICE, BILL_OF_LADING, INSURANCE, PACKING_LIST}`, `discrepancy_code` known, and `discrepancy_reason` per code (`NONE` null; `LATE_PRESENTATION` allows `SELLER_PROCESS`, `CARRIER_DELAY`, `PORT_DELAY`, `UNKNOWN`; `AMOUNT_MISMATCH`/`MISSING_DOCUMENT` allow `SELLER_PROCESS`, `UNKNOWN`). Rejects go to `<entity>_quarantine` with a reason code.
- **FR-13 Gold (finance products, dbt SQL models):** three SQL products in finance's dbt project, materialized as Delta with dbt tests and product contract checks.

## 7. Acceptance

- **AC-18 Finance gold non-empty:** all 3 finance gold tables are non-empty after the finance pipeline run.
- **AC-19 Finance gold sane:** spot-checks hold — issued/drawn amounts ≥ 0, utilization % ∈ [0, 100], discrepancy rate % ∈ [0, 100].
- **AC-20 Domain isolation:** the finance pipeline writes only under its own domain namespace (`data/lake/finance/`; catalog `finance_dev` schema `bronze|silver|gold`), leaving shipping artefacts untouched; the two domains' tables coexist without name collisions.
