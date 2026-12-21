-- depends_on: {{ ref('silver_presentations') }}
{{ config(
    materialized='delta_cdf_merge',
    alias='document_discrepancies',
    upstreams=['silver.presentations'],
    keys=['month', 'doc_type'],
    tags=['gold']
) }}

with affected as (
    select distinct
        date_trunc('month', presented_date) as month,
        doc_type
    from {{ cdf_changes('silver.presentations') }}
    where presentation_id is not null
),
agg as (
    select
        date_trunc('month', presented_date) as month,
        doc_type,
        count(*) as presentation_count,
        sum(case when discrepancy_code <> 'NONE' then 1 else 0 end) as discrepancy_count
    from silver.presentations
    group by date_trunc('month', presented_date), doc_type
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
