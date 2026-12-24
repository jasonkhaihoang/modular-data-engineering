# Finance (Trade Finance) Domain Design

**Status:** draft · business-semantic domain design (ubiquitous language, semantic layer, business logic, data model). Engineering, coding and testing practice: [master architecture](../master/architecture.md). Requirements: [`docs/functional/domains/finance/README.md`](../../functional/domains/finance/README.md).

## 1. Ubiquitous Language

**Applicant**:
A corporate client that opens a letter of credit, identified by `applicant_id`, with a country and a credit rating.
_Avoid_: customer, buyer, client

**Letter of credit (LC)**:
A bank undertaking to pay a beneficiary on compliant presentation of documents, identified by `lc_id`, owned by an applicant, with a currency, amount, issue date, and expiry date.
_Avoid_: guarantee, trade loan, credit

**Presentation**:
A set of documents presented under an LC for payment, identified by `presentation_id`, with a document type, amount, presentation date, discrepancy code, and (for discrepancies) a root-cause reason.
_Avoid_: claim, document set, drawdown

**Document type**:
The kind of document in a presentation — `INVOICE`, `BILL_OF_LADING`, `INSURANCE`, or `PACKING_LIST`.
_Avoid_: doc category, paper

**Discrepancy**:
A compliance failure of a presentation against LC terms; `discrepancy_code` is `NONE`, `LATE_PRESENTATION`, `AMOUNT_MISMATCH`, or `MISSING_DOCUMENT`. `discrepancy_reason` records why it occurred: `LATE_PRESENTATION` allows `SELLER_PROCESS`, `CARRIER_DELAY`, `PORT_DELAY`, `UNKNOWN`; `AMOUNT_MISMATCH` and `MISSING_DOCUMENT` allow `SELLER_PROCESS` or `UNKNOWN`; `NONE` has no reason.
_Avoid_: error, breach

**Issued amount**:
The face value of an LC (`amount`).
_Avoid_: limit, face

**Drawn amount**:
The sum of presentation amounts under an LC.
_Avoid_: paid amount, usage

**Utilization**:
Drawn amount as a percentage of issued amount, in [0, 100].
_Avoid_: usage rate, drawdown rate

**Exposure**:
Outstanding trade-finance exposure per applicant and currency — the `gold_lc_exposure` product.
_Avoid_: book, position

**Portfolio summary**:
A month × currency view of issued and drawn LC amounts and utilization — the `gold_portfolio_summary` product.
_Avoid_: report, ledger

**Document discrepancy rate**:
The percentage of presentations in a month and document type that carry a discrepancy — measured on the `gold_document_discrepancies_and_causes` product via the `finance_document_discrepancies` semantic view.
_Avoid_: error rate, rejection rate

**Credit rating**:
An applicant credit-quality band — `A`, `B`, or `C`.
_Avoid_: grade, score

**Trade finance**:
The domain itself: financing international trade through letters of credit and document presentations.
_Avoid_: banking, lending

## 2. Semantic layer and KPIs

| Product | Grain | Dimensions | Measures and definitions |
|---------|-------|------------|--------------------------|
| `gold_lc_exposure` | applicant × currency | `applicant_id`, `country`, `credit_rating`, `currency` | `lc_count` = distinct LCs; `total_issued` = sum of LC amounts; `total_drawn` = sum of presentation amounts under those LCs; `utilization_pct` = 100 × `total_drawn` ÷ `total_issued` (0 when issued = 0) |
| `gold_portfolio_summary` | month (LC issue month) × currency | `month`, `currency` | `lc_count` = distinct LCs issued in the month; `issued_amount` = sum of issued amounts; `drawn_amount` = sum of presentation amounts under those LCs; `utilization_pct` as above |
| `gold_document_discrepancies_and_causes` | presentation (`presentation_id`); semantic views aggregate month × doc_type and by code/reason | `presented_date`, `doc_type`, `discrepancy_code`, `discrepancy_reason` | Batch fact includes all presentations (`NONE` with null reason). `finance_document_discrepancies`: `presentation_count` = all presentations, `discrepancy_count` = code ≠ `NONE`, `discrepancy_rate_pct` = 100 × discrepancy_count ÷ presentation_count. `finance_discrepancy_causes`: filter code ≠ `NONE`, slice month × doc_type × discrepancy_code × discrepancy_reason with the same cohort denominator. |

A presentation inherits its currency and applicant from its LC.

**Business invariants:** issued and drawn amounts ≥ 0; `utilization_pct ∈ [0, 100]`; `discrepancy_rate_pct ∈ [0, 100]`; counts ≥ 0; grain keys are unique.

## 3. Business logic and rules

- **Recognized values:** `currency ∈ {USD, EUR, GBP, CNY}`; `doc_type ∈ {INVOICE, BILL_OF_LADING, INSURANCE, PACKING_LIST}`; `credit_rating ∈ {A, B, C}`; `discrepancy_code ∈ {NONE, LATE_PRESENTATION, AMOUNT_MISMATCH, MISSING_DOCUMENT}`; `discrepancy_reason ∈ {SELLER_PROCESS, CARRIER_DELAY, PORT_DELAY, UNKNOWN}`, subject to the code-specific rules above.
- **Validity rules:** natural keys (`applicant_id`, `lc_id`, `presentation_id`) are required and unique; amounts must be strictly positive; expiry must not precede issue; dates and timestamps must be parseable; references to an LC must be present on presentations; `discrepancy_reason` is null for `NONE`, required for non-`NONE`, and must be allowed by `discrepancy_code`.
- **Business exceptions (quarantine reason codes):** `null_key` (missing identity), `duplicate` (repeated natural key), `invalid_currency`, `invalid_doc_type`, `invalid_discrepancy_code`, `invalid_discrepancy_reason` (missing/non-null or code/reason combination invalid), `invalid_rating`, `bad_amount` (null or non-positive amount), `bad_timestamp` (unparseable date/time), `expiry_before_issue`. Exceptional rows are quarantined with a reason, never silently dropped; processing continues.
- **Business agreements (contracts):** the source agreement (`source_trade_finance`) pins accepted shapes for `applicants`, `letters_of_credit`, and `presentations` (including nullable `discrepancy_reason` in M4); product agreements guarantee the finance gold products — required columns plus non-negative amount/rate guarantees. M4 replaces the physical `gold_document_discrepancies` aggregate with presentation-grain `gold_document_discrepancies_and_causes` while preserving month × doc_type/cause access through Cube views.
- **Domain boundary:** finance owns trade-finance entities, terminology and products. It does not import or reuse the shipping model; cross-domain analysis, if ever needed, is a separate initiative across domain boundaries.

## 4. Data modeling

- **Conceptual model:** `Applicant` (natural key `applicant_id`) 1—* `Letter of credit` (natural key `lc_id`, currency, amount, issue date, expiry date) 1—* `Presentation` (natural key `presentation_id`, document type, amount, presentation date, discrepancy code). No foreign keys cross into another domain.
- **Dimensional view:** presentations and LC amounts are the facts; dimensions are applicant (country, credit rating), currency, month, and document type. A presentation's currency is the currency of its LC.
- **Product grains:** `gold_lc_exposure` keyed by (`applicant_id`, `currency`); `gold_portfolio_summary` keyed by (`month`, `currency`); `gold_document_discrepancies_and_causes` keyed by `presentation_id` (presentation-grain fact; month × doc_type and cause slices aggregate via semantic views).
- **History (SCD2):** `silver_applicants_history` is the SCD2 snapshot of applicants (`valid_from`, `valid_to`, `is_current`), fed by the bronze Delta CDF; changed attributes close the old version and insert a new current version, unchanged rows add no version.
- **Ownership:** the finance domain owns these entities and products under its own domain namespace and catalog set (see [ADR 0001](../../adr/0001-catalog-domain-env.md)), ready to move to a separate finance repository following the same platform practice.

## 5. Medallion tables and views

Platform Medallion rules (write mode, contract gates, storage and catalog
serving) live in the master architecture §6; this section is the finance domain
inventory.

| Layer | Finance tables / views | Notes |
|---|---|---|
| Bronze | `applicants`, `letters_of_credit`, `presentations` | Delta append-only; grains `applicant_id`, `lc_id`, `presentation_id`; CDF/quarantine; `presentations` adds nullable `discrepancy_reason` in M4 |
| Silver | `silver_applicants`, `silver_letters_of_credit`, `silver_presentations`, `silver_applicants_quarantine`, `silver_letters_of_credit_quarantine`, `silver_presentations_quarantine`, `silver_applicants_history` | dbt merge-after-audit; keys `applicant_id`, `lc_id`, `presentation_id`; quarantine reason codes; SCD2 applicant history; `silver_presentations` carries `discrepancy_reason` with code-specific validation (`NONE` null; allowed-reason combinations) |
| Gold batch | `gold_lc_exposure`, `gold_portfolio_summary`, `gold_document_discrepancies_and_causes` | Delta UniForm; keys (`applicant_id`, `currency`), (`month`, `currency`), `presentation_id`; presentation-grain fact replaces physical `gold_document_discrepancies` aggregate (contract/serving churn in M4) |
| Gold RT | `gold_document_late_presentation_ops_rt` | Native Iceberg, key `presentation_id`; only `doc_type = BILL_OF_LADING` + `discrepancy_code = LATE_PRESENTATION`; replaces retired `gold_document_discrepancies_rt`; derived `shipping_line_responsible` from reason in semantic view |
| Cube semantic views | `finance_lc_exposure`, `finance_portfolio_summary`, `finance_document_discrepancies`, `finance_discrepancy_causes`, `finance_document_late_presentation_ops_rt` | Domain-prefixed views over the finance Ossie model |

## 6. M4 semantic-layer design

- **Batch gold:** `gold_document_discrepancies_and_causes` at presentation grain
  (`presentation_id`, `presented_date`, `doc_type`, `discrepancy_code`,
  `discrepancy_reason`), including all presentations (`NONE` rows with null
  reason). Cube semantic views aggregate it:
  - `finance_document_discrepancies` — month × doc_type overall discrepancy
    count/rate
  - `finance_discrepancy_causes` — month × doc_type × discrepancy_code ×
    discrepancy_reason
- **RT ops product:** retire `gold_document_discrepancies_rt`; replace with
  `gold_document_late_presentation_ops_rt` (native Iceberg, key
  `presentation_id`) containing only `doc_type = BILL_OF_LADING` and
  `discrepancy_code = LATE_PRESENTATION`, exposed as Cube view
  `finance_document_late_presentation_ops_rt`. Every row requires buyer waiver
  by definition of the queue filter (no constant column or semantic flag is
  stored/exposed); `shipping_line_responsible` is derived from
  `discrepancy_reason` in the semantic view. Streaming lifecycle: a reason
  update mutates the existing queue row; a presentation leaving the filter
  (document type or discrepancy code update) is retracted from the queue;
  no-change CDF windows and checkpoint replay leave the queue unchanged.
- **Batch vs RT:** batch is a presentation-grain fact with Cube semantic
  aggregates and cause slicing; RT is a focused operational B/L late-presentation
  queue. The difference is intentional; no month × doc_type RT aggregate remains.
- **Semantic ownership:** domain-owned Ossie input in `semantic/finance/`
  (environment-agnostic); platform generates domain-prefixed Cube views. The
  semantic view `finance_document_late_presentation_ops_rt` derives
  `shipping_line_responsible` from `discrepancy_reason` (`CARRIER_DELAY` /
  `PORT_DELAY` → true; `SELLER_PROCESS` / `UNKNOWN` → false).
- **First BI prototype content:** `finance_document_discrepancies` /
  `finance_discrepancy_causes` (document discrepancy KPI dashboard) for the
  Superset vs Metabase visual comparison.

## 7. Acceptance mapping

| AC | Domain element |
|----|----------------|
| AC-18 Finance gold non-empty | the three product definitions above produce non-empty results for the finance dataset |
| AC-19 Finance gold sane | the business invariants in §2 hold for all product rows |
| AC-20 Domain isolation | the finance domain owns a distinct data model and catalog/namespace set; no shipping entities or keys are shared |
| AC-27 Canonical semantic models | the finance Ossie model covers the finance gold and RT datasets, dimensions and KPI metrics; finance Cube views are domain-prefixed and derived from it |
