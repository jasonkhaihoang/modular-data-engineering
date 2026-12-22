{{ config(tags=['gold']) }}

select *
from {{ ref('gold_voyage_economics') }}
where utilization_pct < 0
   or utilization_pct > 100
   or teu_proxy < 0
