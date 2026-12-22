{{ config(tags=['gold']) }}

select *
from {{ ref('gold_document_discrepancies') }}
where presentation_count < 0
   or discrepancy_count < 0
   or discrepancy_count > presentation_count
   or discrepancy_rate_pct < 0
   or discrepancy_rate_pct > 100
