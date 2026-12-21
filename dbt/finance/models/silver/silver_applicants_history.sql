{{ config(
    materialized='delta_scd2',
    alias='applicants_history',
    upstream='bronze.applicants',
    keys=['applicant_id'],
    attributes=['applicant_name', 'country', 'credit_rating'],
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.applicants') }}
),
candidates as (
    select
        applicant_id,
        applicant_name,
        country,
        credit_rating,
        _commit_version,
        _commit_timestamp
    from src
    where applicant_id is not null
      and credit_rating in {{ credit_rating_list() }}
),
deduped as (
    select
        *,
        row_number() over (
            partition by applicant_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from candidates
)
select applicant_id, applicant_name, country, credit_rating
from deduped
where _rn = 1
