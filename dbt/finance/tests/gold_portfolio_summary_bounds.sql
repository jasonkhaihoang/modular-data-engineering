{{ config(tags=['gold']) }}

select *
from {{ ref('gold_portfolio_summary') }}
where lc_count < 0
   or issued_amount < 0
   or drawn_amount < 0
   or utilization_pct < 0
   or utilization_pct > 100
