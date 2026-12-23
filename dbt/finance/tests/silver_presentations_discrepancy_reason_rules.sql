{{ config(tags=['silver']) }}

select presentation_id, discrepancy_code, discrepancy_reason
from {{ ref('silver_presentations') }}
where (discrepancy_code = 'NONE' and discrepancy_reason is not null)
   or (
       discrepancy_code = 'LATE_PRESENTATION'
       and (
           discrepancy_reason is null
           or discrepancy_reason not in ('SELLER_PROCESS', 'CARRIER_DELAY', 'PORT_DELAY', 'UNKNOWN')
       )
   )
   or (
       discrepancy_code in ('AMOUNT_MISMATCH', 'MISSING_DOCUMENT')
       and (
           discrepancy_reason is null
           or discrepancy_reason not in ('SELLER_PROCESS', 'UNKNOWN')
       )
   )
