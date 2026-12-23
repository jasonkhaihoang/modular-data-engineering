{{ config(tags=['gold']) }}

select *
from {{ ref('gold_document_discrepancies_and_causes') }}
where presentation_id is null
   or presented_date is null
   or doc_type not in ('INVOICE', 'BILL_OF_LADING', 'INSURANCE', 'PACKING_LIST')
   or discrepancy_code not in ('NONE', 'LATE_PRESENTATION', 'AMOUNT_MISMATCH', 'MISSING_DOCUMENT')
   or (discrepancy_code = 'NONE' and discrepancy_reason is not null)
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
