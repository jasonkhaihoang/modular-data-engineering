-- depends_on: {{ ref('silver_letters_of_credit') }}
-- depends_on: {{ ref('silver_presentations') }}
{{ config(
    materialized='delta_cdf_merge',
    alias='portfolio_summary',
    upstreams=['silver.letters_of_credit', 'silver.presentations'],
    keys=['month', 'currency'],
    tags=['gold']
) }}

with changed_lcs as (
    select date_trunc('month', issue_date) as month, currency
    from {{ cdf_changes('silver.letters_of_credit') }}
),
changed_presentations as (
    select lc_id
    from {{ cdf_changes('silver.presentations') }}
    where lc_id is not null
),
affected_from_presentations as (
    select distinct date_trunc('month', l.issue_date) as month, l.currency
    from silver.letters_of_credit l
    join changed_presentations cp on cp.lc_id = l.lc_id
),
affected as (
    select month, currency from changed_lcs
    union
    select month, currency from affected_from_presentations
),
drawn as (
    select lc_id, sum(amount) as drawn_amount
    from silver.presentations
    group by lc_id
),
agg as (
    select
        date_trunc('month', l.issue_date) as month,
        l.currency,
        count(distinct l.lc_id) as lc_count,
        sum(l.amount) as issued_amount,
        sum(coalesce(d.drawn_amount, 0)) as drawn_amount
    from silver.letters_of_credit l
    left join drawn d on d.lc_id = l.lc_id
    group by date_trunc('month', l.issue_date), l.currency
)
select
    g.month,
    g.currency,
    g.lc_count,
    g.issued_amount,
    g.drawn_amount,
    case
        when g.issued_amount > 0
            then least(100.0, greatest(0.0, 100.0 * g.drawn_amount / g.issued_amount))
        else 0.0
    end as utilization_pct
from affected f
join agg g
    on g.month = f.month and g.currency = f.currency
