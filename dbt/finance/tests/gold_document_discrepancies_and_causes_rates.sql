{{ config(tags=['gold']) }}

with cohorts as (
    select
        date_trunc('month', presented_date) as month,
        doc_type,
        count(*) as presentation_count,
        sum(case when discrepancy_code <> 'NONE' then 1 else 0 end) as discrepancy_count
    from {{ ref('gold_document_discrepancies_and_causes') }}
    group by date_trunc('month', presented_date), doc_type
)
select *
from cohorts
where presentation_count <= 0
   or discrepancy_count < 0
   or discrepancy_count > presentation_count
   or 100.0 * discrepancy_count / presentation_count < 0
   or 100.0 * discrepancy_count / presentation_count > 100
