-- depends_on: {{ ref('silver_presentations') }}
{{ config(
    materialized='delta_cdf_merge',
    alias='document_discrepancies_and_causes',
    upstreams=['silver.presentations'],
    keys=['presentation_id'],
    tags=['gold']
) }}

with affected as (
    select distinct presentation_id
    from {{ cdf_changes('silver.presentations') }}
    where presentation_id is not null
),
presentations as (
    select
        presentation_id,
        presented_date,
        doc_type,
        discrepancy_code,
        discrepancy_reason
    from silver.presentations
    where presentation_id is not null
)
select
    p.presentation_id,
    p.presented_date,
    p.doc_type,
    p.discrepancy_code,
    p.discrepancy_reason
from presentations p
join affected f
    on f.presentation_id = p.presentation_id
