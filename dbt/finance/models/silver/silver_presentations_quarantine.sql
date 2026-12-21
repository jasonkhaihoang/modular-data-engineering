{{ config(
    materialized='delta_cdf_merge',
    alias='presentations_quarantine',
    upstream='bronze.presentations',
    append=true,
    quarantine=true,
    quarantine_source='silver_presentations',
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.presentations') }}
),
nulls as (
    select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, 'null_key' as reason_code
    from src
    where presentation_id is null or lc_id is null
),
present_keys as (
    select * from src where presentation_id is not null and lc_id is not null
),
bad_doc_type as (
    select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, 'invalid_doc_type' as reason_code
    from present_keys
    where doc_type is null or doc_type not in {{ doc_type_list() }}
),
valid_doc_type as (
    select * from present_keys where doc_type in {{ doc_type_list() }}
),
bad_discrepancy as (
    select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, 'invalid_discrepancy_code' as reason_code
    from valid_doc_type
    where discrepancy_code is null or discrepancy_code not in {{ discrepancy_code_list() }}
),
valid_discrepancy as (
    select * from valid_doc_type where discrepancy_code in {{ discrepancy_code_list() }}
),
bad_amount as (
    select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, 'bad_amount' as reason_code
    from valid_discrepancy
    where amount is null or amount <= 0
),
positive_amount as (
    select * from valid_discrepancy where amount is not null and amount > 0
),
bad_timestamp as (
    select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, 'bad_timestamp' as reason_code
    from positive_amount
    where try_to_timestamp(presented_date) is null
),
parseable as (
    select * from positive_amount where try_to_timestamp(presented_date) is not null
),
ranked as (
    select
        presentation_id,
        lc_id,
        doc_type,
        amount,
        presented_date,
        discrepancy_code,
        row_number() over (
            partition by presentation_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from parseable
),
dupes as (
    select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, 'duplicate' as reason_code
    from ranked
    where _rn > 1
)
select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, reason_code from nulls
union all
select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, reason_code from bad_doc_type
union all
select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, reason_code from bad_discrepancy
union all
select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, reason_code from bad_amount
union all
select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, reason_code from bad_timestamp
union all
select presentation_id, lc_id, doc_type, amount, presented_date, discrepancy_code, reason_code from dupes
