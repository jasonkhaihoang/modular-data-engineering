-- depends_on: {{ ref('silver_letters_of_credit') }}
-- depends_on: {{ ref('silver_presentations') }}
-- depends_on: {{ ref('silver_applicants') }}
{{ config(
    materialized='delta_cdf_merge',
    alias='lc_exposure',
    upstreams=['silver.letters_of_credit', 'silver.presentations', 'silver.applicants'],
    keys=['applicant_id', 'currency'],
    tags=['gold']
) }}

with changed_lcs as (
    select applicant_id, currency
    from {{ cdf_changes('silver.letters_of_credit') }}
    where applicant_id is not null
),
changed_presentations as (
    select lc_id
    from {{ cdf_changes('silver.presentations') }}
    where lc_id is not null
),
changed_applicants as (
    select applicant_id
    from {{ cdf_changes('silver.applicants') }}
    where applicant_id is not null
),
affected_from_presentations as (
    select distinct l.applicant_id, l.currency
    from silver.letters_of_credit l
    join changed_presentations cp on cp.lc_id = l.lc_id
),
affected_from_applicants as (
    select distinct l.applicant_id, l.currency
    from silver.letters_of_credit l
    join changed_applicants ca on ca.applicant_id = l.applicant_id
),
affected as (
    select applicant_id, currency from changed_lcs
    union
    select applicant_id, currency from affected_from_presentations
    union
    select applicant_id, currency from affected_from_applicants
),
drawn as (
    select lc_id, sum(amount) as drawn_amount
    from silver.presentations
    group by lc_id
),
agg as (
    select
        l.applicant_id,
        a.country,
        a.credit_rating,
        l.currency,
        count(distinct l.lc_id) as lc_count,
        sum(l.amount) as total_issued,
        sum(coalesce(d.drawn_amount, 0)) as total_drawn
    from silver.letters_of_credit l
    join silver.applicants a on a.applicant_id = l.applicant_id
    left join drawn d on d.lc_id = l.lc_id
    group by l.applicant_id, a.country, a.credit_rating, l.currency
)
select
    g.applicant_id,
    g.country,
    g.credit_rating,
    g.currency,
    g.lc_count,
    g.total_issued,
    g.total_drawn,
    case
        when g.total_issued > 0
            then least(100.0, greatest(0.0, 100.0 * g.total_drawn / g.total_issued))
        else 0.0
    end as utilization_pct
from affected f
join agg g
    on g.applicant_id = f.applicant_id and g.currency = f.currency
