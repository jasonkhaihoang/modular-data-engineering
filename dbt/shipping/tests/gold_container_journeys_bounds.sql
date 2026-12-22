{{ config(tags=['gold']) }}

select *
from {{ ref('gold_container_journeys') }}
where total_dwell_hrs < 0
   or transship_count < 0
