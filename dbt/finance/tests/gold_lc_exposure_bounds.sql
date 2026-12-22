{{ config(tags=['gold']) }}

select *
from {{ ref('gold_lc_exposure') }}
where lc_count < 0
   or total_issued < 0
   or total_drawn < 0
   or utilization_pct < 0
   or utilization_pct > 100
