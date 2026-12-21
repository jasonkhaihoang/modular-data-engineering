{{ config(tags=['gold']) }}

select applicant_id, currency, count(*) as n
from {{ ref('gold_lc_exposure') }}
group by applicant_id, currency
having count(*) > 1
