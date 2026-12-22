{{ config(
    materialized='delta_cdf_merge',
    alias='letters_of_credit_quarantine',
    upstream='bronze.letters_of_credit',
    append=true,
    quarantine=true,
    quarantine_source='silver_letters_of_credit',
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.letters_of_credit') }}
),
nulls as (
    select lc_id, applicant_id, currency, amount, issue_date, expiry_date, 'null_key' as reason_code
    from src
    where lc_id is null or applicant_id is null
),
present_keys as (
    select * from src where lc_id is not null and applicant_id is not null
),
bad_currency as (
    select lc_id, applicant_id, currency, amount, issue_date, expiry_date, 'invalid_currency' as reason_code
    from present_keys
    where currency is null or currency not in {{ currency_list() }}
),
valid_currency as (
    select * from present_keys where currency in {{ currency_list() }}
),
bad_amount as (
    select lc_id, applicant_id, currency, amount, issue_date, expiry_date, 'bad_amount' as reason_code
    from valid_currency
    where amount is null or amount <= 0
),
positive_amount as (
    select * from valid_currency where amount is not null and amount > 0
),
bad_timestamp as (
    select lc_id, applicant_id, currency, amount, issue_date, expiry_date, 'bad_timestamp' as reason_code
    from positive_amount
    where try_to_timestamp(issue_date) is null or try_to_timestamp(expiry_date) is null
),
parseable as (
    select * from positive_amount
    where try_to_timestamp(issue_date) is not null and try_to_timestamp(expiry_date) is not null
),
expiry_before_issue as (
    select lc_id, applicant_id, currency, amount, issue_date, expiry_date, 'expiry_before_issue' as reason_code
    from parseable
    where try_to_timestamp(expiry_date) < try_to_timestamp(issue_date)
),
ordered_dates as (
    select * from parseable where try_to_timestamp(expiry_date) >= try_to_timestamp(issue_date)
),
ranked as (
    select
        lc_id,
        applicant_id,
        currency,
        amount,
        issue_date,
        expiry_date,
        row_number() over (
            partition by lc_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from ordered_dates
),
dupes as (
    select lc_id, applicant_id, currency, amount, issue_date, expiry_date, 'duplicate' as reason_code
    from ranked
    where _rn > 1
)
select lc_id, applicant_id, currency, amount, issue_date, expiry_date, reason_code from nulls
union all
select lc_id, applicant_id, currency, amount, issue_date, expiry_date, reason_code from bad_currency
union all
select lc_id, applicant_id, currency, amount, issue_date, expiry_date, reason_code from bad_amount
union all
select lc_id, applicant_id, currency, amount, issue_date, expiry_date, reason_code from bad_timestamp
union all
select lc_id, applicant_id, currency, amount, issue_date, expiry_date, reason_code from expiry_before_issue
union all
select lc_id, applicant_id, currency, amount, issue_date, expiry_date, reason_code from dupes
