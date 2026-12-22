{{ config(
    materialized='delta_cdf_merge',
    alias='vessels',
    upstream='bronze.vessels',
    keys=['vessel_id'],
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.vessels') }}
),
candidates as (
    select
        vessel_id,
        imo,
        capacity_teu,
        _commit_version,
        _commit_timestamp
    from src
    where vessel_id is not null
      and capacity_teu is not null
      and capacity_teu > 0
),
deduped as (
    select
        *,
        row_number() over (
            partition by vessel_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from candidates
)
select vessel_id, imo, capacity_teu
from deduped
where _rn = 1
