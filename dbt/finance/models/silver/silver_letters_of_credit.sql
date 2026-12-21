{{ config(
    materialized='delta_cdf_merge',
    alias='letters_of_credit',
    upstream='bronze.letters_of_credit',
    keys=['lc_id'],
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.letters_of_credit') }}
),
candidates as (
    select
        lc_id,
        applicant_id,
        currency,
        amount,
        try_to_timestamp(issue_date) as issue_date,
        try_to_timestamp(expiry_date) as expiry_date,
        _commit_version,
        _commit_timestamp
    from src
    where lc_id is not null
      and applicant_id is not null
      and currency in {{ currency_list() }}
      and amount is not null
      and amount > 0
      and try_to_timestamp(issue_date) is not null
      and try_to_timestamp(expiry_date) is not null
      and try_to_timestamp(expiry_date) >= try_to_timestamp(issue_date)
),
deduped as (
    select
        *,
        row_number() over (
            partition by lc_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from candidates
)
select lc_id, applicant_id, currency, amount, issue_date, expiry_date
from deduped
where _rn = 1
