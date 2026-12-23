"""Finance near-real-time product definitions (Delta CDF micro-batch SQL).

`gold_document_discrepancies_rt` aggregates presentation discrepancy counts
over the CDF change window of `silver_presentations` by month and doc_type and
is merged on its natural key `(month, doc_type)` into a native Iceberg table.
"""

from __future__ import annotations

from data_platform.streaming.rt import RtProduct

DOCUMENT_DISCREPANCIES_RT_SQL = """
with affected as (
    select distinct
        date_trunc('month', to_timestamp(presented_date)) as month,
        doc_type
    from rt_changes
    where presentation_id is not null
),
agg as (
    select
        date_trunc('month', to_timestamp(presented_date)) as month,
        doc_type,
        count(*) as presentation_count,
        sum(case when discrepancy_code <> 'NONE' then 1 else 0 end) as discrepancy_count
    from silver_presentations
    group by date_trunc('month', to_timestamp(presented_date)), doc_type
)
select
    g.month,
    g.doc_type,
    g.presentation_count,
    g.discrepancy_count,
    100.0 * g.discrepancy_count / g.presentation_count as discrepancy_rate_pct
from affected f
join agg g
    on g.month = f.month and g.doc_type = f.doc_type
"""

gold_document_discrepancies_rt = RtProduct(
    name="gold_document_discrepancies_rt",
    domain="finance",
    layer="gold",
    entity="document_discrepancies_rt",
    upstream="silver_presentations",
    keys=("month", "doc_type"),
    sql=DOCUMENT_DISCREPANCIES_RT_SQL,
    snapshots=("silver_presentations",),
    trigger_minutes=30,
    sink_format="iceberg",
    schema=(
        ("month", "timestamp"),
        ("doc_type", "string"),
        ("presentation_count", "bigint"),
        ("discrepancy_count", "bigint"),
        ("discrepancy_rate_pct", "double"),
    ),
)

PRODUCTS = {"gold_document_discrepancies_rt": gold_document_discrepancies_rt}
RT_TABLES = tuple(PRODUCTS)
