{{ config(tags=['gold']) }}

select locode, month, count(*) as n
from {{ ref('gold_port_performance') }}
group by locode, month
having count(*) > 1
