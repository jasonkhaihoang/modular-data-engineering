{{ config(tags=['gold']) }}

select month, doc_type, count(*) as n
from {{ ref('gold_document_discrepancies') }}
group by month, doc_type
having count(*) > 1
