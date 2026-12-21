{{ config(tags=['gold']) }}

select *
from {{ ref('gold_port_performance') }}
where total_teu <= 0
   or avg_dwell_hrs < 0
   or on_time_pct < 0
   or on_time_pct > 100
