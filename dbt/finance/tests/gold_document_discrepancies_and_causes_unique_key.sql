{{ config(tags=['gold']) }}

select presentation_id, count(*) as n
from {{ ref('gold_document_discrepancies_and_causes') }}
group by presentation_id
having count(*) > 1
