{{ config(
    materialized='delta_cdf_merge',
    alias='presentations',
    upstream='bronze.presentations',
    keys=['presentation_id'],
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.presentations') }}
),
candidates as (
    select
        presentation_id,
        lc_id,
        doc_type,
        amount,
        try_to_timestamp(presented_date) as presented_date,
        discrepancy_code,
        discrepancy_reason,
        _commit_version,
        _commit_timestamp
    from src
    where presentation_id is not null
      and lc_id is not null
      and doc_type in {{ doc_type_list() }}
      and discrepancy_code in {{ discrepancy_code_list() }}
      and (
          (discrepancy_code = 'NONE' and discrepancy_reason is null)
          or (
              discrepancy_code = 'LATE_PRESENTATION'
              and discrepancy_reason in {{ discrepancy_reason_list() }}
          )
          or (
              discrepancy_code in ('AMOUNT_MISMATCH', 'MISSING_DOCUMENT')
              and discrepancy_reason in {{ general_discrepancy_reason_list() }}
          )
      )
      and amount is not null
      and amount > 0
      and try_to_timestamp(presented_date) is not null
),
deduped as (
    select
        *,
        row_number() over (
            partition by presentation_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from candidates
)
select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, discrepancy_reason
from deduped
where _rn = 1
