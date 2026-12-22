{{ config(
    materialized='delta_cdf_merge',
    alias='container_events',
    upstream='bronze.container_events',
    keys=['event_id'],
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.container_events') }}
),
candidates as (
    select
        event_id,
        container_id,
        voyage_id,
        port,
        event_type,
        event_time,
        teu,
        _commit_version,
        _commit_timestamp
    from src
    where event_id is not null
      and voyage_id is not null
      and try_to_timestamp(event_time) is not null
      and port in {{ locode_list() }}
      and teu is not null
      and teu > 0
),
deduped as (
    select
        *,
        row_number() over (
            partition by event_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from candidates
)
select
    event_id,
    container_id,
    voyage_id,
    port,
    event_type,
    event_time,
    teu
from deduped
where _rn = 1
