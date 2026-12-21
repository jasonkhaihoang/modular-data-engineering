{{ config(
    materialized='delta_cdf_merge',
    alias='applicants_quarantine',
    upstream='bronze.applicants',
    append=true,
    quarantine=true,
    quarantine_source='silver_applicants',
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.applicants') }}
),
nulls as (
    select applicant_id, applicant_name, country, credit_rating, 'null_key' as reason_code
    from src
    where applicant_id is null
),
bad_rating as (
    select applicant_id, applicant_name, country, credit_rating, 'invalid_rating' as reason_code
    from src
    where applicant_id is not null
      and (credit_rating is null or credit_rating not in {{ credit_rating_list() }})
),
ranked as (
    select
        applicant_id,
        applicant_name,
        country,
        credit_rating,
        row_number() over (
            partition by applicant_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from src
    where applicant_id is not null
      and credit_rating in {{ credit_rating_list() }}
),
dupes as (
    select applicant_id, applicant_name, country, credit_rating, 'duplicate' as reason_code
    from ranked
    where _rn > 1
)
select applicant_id, applicant_name, country, credit_rating, reason_code from nulls
union all
select applicant_id, applicant_name, country, credit_rating, reason_code from bad_rating
union all
select applicant_id, applicant_name, country, credit_rating, reason_code from dupes
