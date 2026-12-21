{{ config(tags=['gold']) }}

select month, currency, count(*) as n
from {{ ref('gold_portfolio_summary') }}
group by month, currency
having count(*) > 1
