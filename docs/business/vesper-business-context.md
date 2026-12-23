# Vesper Maritime & Trade Group — business context

**Status:** canonical business context · upstream input to functional specs
**Audience:** builders, reviewers, analysts, and anyone new to the two domains.
**Purpose:** explain the company strategy and business picture behind the
shipping and trade-finance domains: what happens operationally, which events
and facts we record, how we slice them, and why the metrics matter. Functional
requirements live in `docs/functional/`; implementation design lives in
`docs/design/`; decisions live in `docs/adr/`.

Vesper Maritime & Trade Group is a fictional company. The data platform starts
with two of its domains — **shipping** and **finance** — because they form the
core value chain for the business and demonstrate how one platform serves
different domain models. More Vesper domains can be added later using the same
patterns.

## 1. The company

**Vesper Maritime & Trade Group** moves goods and finances the trade behind
them. It operates a container shipping line across 15 major world ports and an
in-house trade-finance bank that issues letters of credit and reviews the
documents customers present to draw against them.

```mermaid
flowchart LR
    SHIPPER[Shipper / importer] -->|books cargo| VESPER[Vesper shipping line]
    VESPER -->|carries containers| PORTS[15 world ports]
    SHIPPER -->|applies for credit| BANK[Vesper trade-finance bank]
    BANK -->|issues letter of credit| SHIPPER
    PORTS -->|loading/discharge events| OPS[(Shipping data)]
    BANK -->|LCs + document presentations| FIN[(Finance data)]
    OPS --> PLATFORM[Shared data platform]
    FIN --> PLATFORM
    PLATFORM --> TEAM[Operations · risk · finance teams]
```

Vesper's business has two sides of the same trade:

- **Shipping** answers: *where is the cargo, how fast and reliably does it move,
  and how well are vessels and ports used?*
- **Finance** answers: *how much credit is at risk, how much of each facility is
  actually drawn, and how often do trade documents fail to conform?*

The two domains use separate data models and catalogs. Shipping models vessels,
voyages, ports and container events. Finance models applicants, letters of
credit and document presentations. They meet at the business level — the same
customer's cargo and credit exposure — without sharing domain tables or keys.

## 2. Shipping domain: moving cargo

### 2.1 What happens — events and facts

A shipment moves through a chain of operational events. We record the facts at
the finest grain that supports both operations and downstream KPIs:

| Fact / event | Grain | What it records |
|---|---|---|
| `container_events` | one row per container event (`event_id`) | A container is **LOAD**ed on or **DISCHARGE**d from a voyage at a port at a timestamp, with TEU. Includes duplicates, invalid ports, bad timestamps and bad TEU that the platform quarantines rather than silently drops. |
| `voyages` | one row per voyage (`voyage_id`) | A vessel sails from an origin port to a destination port, with planned and actual departure/arrival times. Supports delay and on-time analysis. |
| `vessels` | one row per vessel (`vessel_id`) | Vessel identity, IMO and capacity in TEU. Capacity turns loaded TEU into utilization. |
| `cppi` | one row per port × year (`locode`, `year`) | World Bank container port performance reference ranking/score; a reference fact used as port context. |

The main operational fact is the **container event**. A voyage is a meaningful
operational fact in its own right because schedule adherence and asset
utilization are judged at voyage grain. Vessel and port are reference data;
CPPI is a port-year reference dimension/fact.

### 2.2 How we slice it — dimensions

| Dimension | Values / attributes | Used for |
|---|---|---|
| Port | `locode` (15-port Vesper universe), region | Throughput, dwell, port comparisons |
| Vessel | `vessel_id`, `imo`, `capacity_teu` | Capacity and utilization |
| Voyage | `voyage_id`, vessel, origin, destination, planned/actual times | Lanes, delay, on-time performance |
| Lane | origin → destination | Trade-lane analysis |
| Container | `container_id` | Journey duration, transshipment count |
| Time | month / event timestamp (UTC) | Trends, month-grain snapshots |
| Event type | `LOAD`, `DISCHARGE` | TEU throughput and port calls |

### 2.3 Gold products and KPI definitions

| Product | Grain | Dimensions | Metric definitions |
|---|---|---|---|
| `gold_port_performance` | port × month | `locode` | `vessel_calls` = distinct voyages with `LOAD`/`DISCHARGE` events at the port in the month; `total_teu` = sum of TEU on those events; `avg_dwell_hrs` = mean port dwell over voyage–port pairs in the month; `on_time_pct` = 100 × mean(`on_time`) where `on_time` = 1 if `arr_actual ≤ arr_planned` else 0 |
| `gold_voyage_economics` | voyage | `vessel_id`, `lane` | `utilization_pct` = 100 × loaded TEU ÷ vessel capacity (null-safe when capacity = 0); `delay_hrs` = (`arr_actual − arr_planned`) ÷ 3600; `teu_proxy` = TEU on `LOAD` events |
| `gold_container_journeys` | container | `origin`, `dest` | `transship_count` = distinct voyages − 1; `total_dwell_hrs` = (`last event − first event`) ÷ 3600 |

**Business invariants:** `avg_dwell_hrs ≥ 0`; `on_time_pct ∈ [0, 100]`;
`total_teu > 0`; `utilization_pct ∈ (0, 100]`; `transship_count ≥ 0`;
`total_dwell_hrs ≥ 0`; `delay_hrs` may be negative when a vessel arrives early.

**Near-real-time product:** `gold_port_performance_rt` mirrors the port × month
view from the streaming path so operations can see recent cargo movement
without waiting for the next batch cycle.

### 2.4 Why these shipping metrics matter

- **`vessel_calls` and `total_teu`** show port throughput and where cargo
  demand is concentrated. Vesper uses them for berth planning, crane and labour
  staffing, and commercial pricing.
- **`avg_dwell_hrs`** exposes congestion and handover friction. Longer dwell
  ties up containers, hurts customer service and increases working-capital
  costs.
- **`on_time_pct` and `delay_hrs`** measure schedule reliability. Poor reliability
  triggers customer penalties, re-planning and extra inventory cost; it also
  affects whether a customer's trade documents arrive within their validity
  windows.
- **`utilization_pct` and `teu_proxy`** show how productively the fleet is used.
  Under-used voyages waste capacity; over-utilization can create operational
  risk.
- **`transship_count` and `total_dwell_hrs`** reveal journey complexity and
  slower handoffs across multiple vessels.
- **The bank cares about the same signals.** Cargo movement is the underlying
  activity behind a trade-finance facility. Port delays and missed schedules can
  turn into late document presentations, inventory financing pressure and
  customer liquidity strain.

## 3. Finance domain: financing cargo

### 3.1 What happens — events and facts

Vesper's trade-finance bank funds imports and exports through letters of credit
(LCs). The business events are straightforward: an applicant applies for an LC,
the bank issues it, and the beneficiary presents documents to draw against it.
The bank checks those documents and records any discrepancy.

| Fact / event | Grain | What it records |
|---|---|---|
| `applicants` | one row per applicant (`applicant_id`) | Customer name, country and credit rating. A slowly changing dimension (`silver_applicants_history`) preserves rating changes over time. |
| `letters_of_credit` | one row per LC (`lc_id`) | Applicant, currency, issued amount, issue date and expiry date. Defines the bank's committed facility and credit exposure. |
| `presentations` | one row per document presentation (`presentation_id`) | LC reference, document type, presented amount, presentation date and discrepancy code. Defines draw activity and document quality. |

A presentation inherits its currency and applicant from its LC. Dirty source
rows — invalid currencies, bad ratings, impossible dates, duplicate keys — are
quarantined with a reason code so bad records never disappear silently.

### 3.2 How we slice it — dimensions

| Dimension | Values / attributes | Used for |
|---|---|---|
| Applicant | `applicant_id`, `applicant_name`, `country`, `credit_rating` | Customer exposure, concentration, risk grading |
| Letter of credit | `lc_id`, currency, amount, issue/expiry dates | Facility size, tenor, currency exposure |
| Presentation | `presentation_id`, `doc_type`, `amount`, `presented_date`, `discrepancy_code` | Draw and document-risk analysis |
| Currency | `USD`, `EUR`, `GBP`, `CNY` | Currency exposure and portfolio mix |
| Document type | `INVOICE`, `BILL_OF_LADING`, `INSURANCE`, `PACKING_LIST` | Which documents drive discrepancies |
| Time | issue month; presentation month (UTC) | Portfolio trend and vintage analysis |
| Discrepancy | `NONE`, `LATE_PRESENTATION`, `AMOUNT_MISMATCH`, `MISSING_DOCUMENT` | Operational quality and risk |

### 3.3 Gold products and KPI definitions

| Product | Grain | Dimensions | Metric definitions |
|---|---|---|---|
| `gold_lc_exposure` | applicant × currency | `applicant_id`, `country`, `credit_rating`, `currency` | `lc_count` = distinct LCs; `total_issued` = sum of LC amounts; `total_drawn` = sum of presentation amounts under those LCs; `utilization_pct` = 100 × `total_drawn` ÷ `total_issued` (0 when issued = 0) |
| `gold_portfolio_summary` | issue month × currency | `month`, `currency` | `lc_count` = distinct LCs issued in the month; `issued_amount` = sum of issued amounts; `drawn_amount` = sum of presentation amounts under those LCs; `utilization_pct` as above |
| `gold_document_discrepancies` | presentation month × document type | `month`, `doc_type` | `presentation_count` = presentations; `discrepancy_count` = presentations with `discrepancy_code ≠ NONE`; `discrepancy_rate_pct` = 100 × `discrepancy_count` ÷ `presentation_count` |

**Business invariants:** issued and drawn amounts ≥ 0; `utilization_pct ∈
[0, 100]`; `discrepancy_rate_pct ∈ [0, 100]`; counts ≥ 0; grain keys are
unique.

**Near-real-time product:** `gold_document_discrepancies_rt` gives the
operations team an early view of document discrepancies as presentations
arrive.

### 3.4 Why these finance metrics matter

- **`total_issued` and `total_drawn`** measure committed versus used credit.
  They feed capital allocation, liquidity planning and facility limits.
- **`utilization_pct`** shows how much of an approved facility customers
  actually draw. Very low utilization may signal over-committed limits or
  dormant relationships; very high utilization may signal concentration risk or
  a customer nearing its limit.
- **Exposure by applicant, country, credit rating and currency** prevents
  concentration in a single customer, geography or credit band. It lets the
  bank compare actual exposures against risk appetite and regulatory limits.
- **`presentation_count`, `discrepancy_count` and `discrepancy_rate_pct`**
  measure document quality. A high discrepancy rate slows payments, causes
  rework and can indicate process problems at a customer or document type.
  Operations can target document-review capacity where the rate is rising.
- **Issue month versus presentation month** separates new business from
  drawdown behaviour and shows how earlier facilities perform over time.
- **Applicant history** preserves credit-rating changes, so a present-day
  exposure view can be read in the context of the customer's rating at the time.

## 4. How the two domains connect

Shipping and finance describe two sides of the same global trade lifecycle. A
Vesper customer books cargo on a vessel; the bank issues a letter of credit for
that cargo; a container is loaded and discharged; documents are presented; the
bank pays the beneficiary if documents conform.

```mermaid
sequenceDiagram
    participant Customer
    participant Bank as Vesper trade-finance bank
    participant Shipping as Vesper shipping
    participant Ports

    Customer->>Bank: apply for letter of credit
    Bank->>Bank: record applicant + LC exposure
    Customer->>Shipping: book cargo
    Shipping->>Ports: LOAD container at origin
    Ports->>Shipping: container event recorded
    Shipping->>Ports: DISCHARGE container at destination
    Customer->>Bank: present trade documents
    Bank->>Bank: record presentation + discrepancy
```

Look at the operational and financial signals together:

- A port with falling `on_time_pct` and rising `avg_dwell_hrs` can explain a
  cluster of `LATE_PRESENTATION` discrepancies under a customer's LCs.
- A customer with growing `total_issued` exposure and a falling
  `discrepancy_rate_pct` may be a good candidate for a larger facility limit;
  the opposite pattern calls for review.
- A currency or lane concentration in shipping shows where the bank's trade
  exposure is physically moving.

The analytics platform surfaces both views through one governed semantic layer
(Ossie models → Cube → Superset and Grafana), but the domains keep separate
data models and catalogs. The bank questions and shipping questions stay
distinct; only the interpretation joins them.

## 5. From facts to decisions

```mermaid
flowchart LR
    EVENTS[Operational events] --> FACTS[Bronze / silver facts]
    FACTS --> GOLD[Gold products + invariants]
    GOLD --> SEMANTIC[Ossie semantic models<br/>metrics + dimensions]
    SEMANTIC --> CUBE[Cube pushdown to Trino]
    CUBE --> DASH[Superset KPI dashboards]
    CUBE --> GRAF[Grafana RT operations]
```

Each layer answers a different question:

- **Bronze**: what arrived from the source, including dirty rows and quarantine
  reasons.
- **Silver**: what is clean, deduplicated, time-normalized and contract-valid.
- **Gold**: what is true at business grain — the products and KPIs above.
- **Semantic layer**: what each metric means, which dimensions slice it and
  which lineage produces it.
- **Dashboards**: who needs the answer now — operations in Grafana for RT
  signals, finance and shipping leadership in Superset for governed KPIs.

## 6. Why these two domains first

Vesper could eventually model treasury, risk and compliance, customer service,
insurance and HR. We start with shipping and finance because:

1. They form a complete value chain: physical cargo movement plus the credit
   that funds it.
2. They exercise the platform in meaningfully different ways: event-heavy
   operational facts (shipping) versus slowly changing customer risk and
   document-driven transactions (finance).
3. They show domain isolation: separate catalogs, tables, contracts and
   teams, with a shared platform practice.

Every later domain follows the same pattern: define its events, facts and
dimensions; publish gold products with contracts and invariants; describe the
business metrics in an Ossie semantic model; and expose them through the shared
serving and BI stack.

## 7. Quick glossary

| Term | Meaning at Vesper |
|---|---|
| Container event | A `LOAD` or `DISCHARGE` of a container on a voyage at a port |
| Voyage | One sailing of a vessel from an origin port to a destination port |
| Lane | An origin → destination trade route |
| Dwell | Time a container spends at a port between events |
| TEU | Twenty-foot equivalent unit — container capacity and throughput measure |
| Letter of credit (LC) | A bank commitment to pay a beneficiary when conforming documents are presented |
| Presentation | Documents submitted to draw under an LC |
| Discrepancy | A document presentation that does not conform to the LC terms |
| Exposure | Issued LC amounts and drawn amounts owed or committed by the bank |
| Ossie | Vendor-neutral semantic model format; the canonical definition of Vesper's metrics |
| Cube | Semantic-layer execution engine that pushes metric queries down to Trino |
