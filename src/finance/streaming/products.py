"""Finance near-real-time product definitions (Delta CDF micro-batch SQL).

`gold_document_late_presentation_ops_rt` is the focused operational queue over
`silver_presentations`: only `doc_type = BILL_OF_LADING` and
`discrepancy_code = LATE_PRESENTATION` presentations, keyed by
`presentation_id`, with `discrepancy_reason` preserved. A reason update mutates
the queue row; a presentation that leaves the filter (document type or
discrepancy code change) is retracted from the queue.
"""

from __future__ import annotations

from data_platform.streaming.rt import RtProduct

LATE_PRESENTATION_OPS_SQL = """
with changed as (
    select distinct presentation_id
    from rt_changes
    where presentation_id is not null
),
qualifying as (
    select
        presentation_id,
        lc_id,
        doc_type,
        amount,
        to_timestamp(presented_date) as presented_date,
        discrepancy_code,
        discrepancy_reason
    from silver_presentations
    where presentation_id is not null
      and doc_type = 'BILL_OF_LADING'
      and discrepancy_code = 'LATE_PRESENTATION'
)
select
    q.presentation_id,
    q.lc_id,
    q.doc_type,
    q.amount,
    q.presented_date,
    q.discrepancy_code,
    q.discrepancy_reason
from qualifying q
join changed c
    on c.presentation_id = q.presentation_id
"""

LATE_PRESENTATION_OPS_RETRACT_SQL = """
with changed as (
    select distinct presentation_id
    from rt_changes
    where presentation_id is not null
),
qualifying as (
    select presentation_id
    from silver_presentations
    where presentation_id is not null
      and doc_type = 'BILL_OF_LADING'
      and discrepancy_code = 'LATE_PRESENTATION'
)
select c.presentation_id
from changed c
left join qualifying q
    on q.presentation_id = c.presentation_id
where q.presentation_id is null
"""

gold_document_late_presentation_ops_rt = RtProduct(
    name="gold_document_late_presentation_ops_rt",
    domain="finance",
    layer="gold",
    entity="document_late_presentation_ops_rt",
    upstream="silver_presentations",
    keys=("presentation_id",),
    sql=LATE_PRESENTATION_OPS_SQL,
    retract_sql=LATE_PRESENTATION_OPS_RETRACT_SQL,
    snapshots=("silver_presentations",),
    trigger_minutes=30,
    sink_format="iceberg",
    schema=(
        ("presentation_id", "string"),
        ("lc_id", "string"),
        ("doc_type", "string"),
        ("amount", "double"),
        ("presented_date", "timestamp"),
        ("discrepancy_code", "string"),
        ("discrepancy_reason", "string"),
    ),
)

PRODUCTS = {"gold_document_late_presentation_ops_rt": gold_document_late_presentation_ops_rt}
RT_TABLES = tuple(PRODUCTS)
