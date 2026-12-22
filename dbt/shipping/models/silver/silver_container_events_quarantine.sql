{{ config(
    materialized='delta_cdf_merge',
    alias='container_events_quarantine',
    upstream='bronze.container_events',
    append=true,
    quarantine=true,
    quarantine_source='silver_container_events',
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.container_events') }}
),
source_columns as (
    select event_id, container_id, voyage_id, port, event_type, event_time, teu,
           _commit_version, _commit_timestamp
    from src
),
nulls as (
    select event_id, container_id, voyage_id, port, event_type, event_time, teu,
           'null_key' as reason_code
    from source_columns
    where event_id is null or voyage_id is null
),
bad_ts as (
    select event_id, container_id, voyage_id, port, event_type, event_time, teu,
           'bad_timestamp' as reason_code
    from source_columns
    where event_id is not null
      and voyage_id is not null
      and try_to_timestamp(event_time) is null
),
bad_loc as (
    select event_id, container_id, voyage_id, port, event_type, event_time, teu,
           'invalid_locode' as reason_code
    from source_columns
    where event_id is not null
      and voyage_id is not null
      and try_to_timestamp(event_time) is not null
      and (port is null or port not in {{ locode_list() }})
),
bad_teu as (
    select event_id, container_id, voyage_id, port, event_type, event_time, teu,
           'bad_teu' as reason_code
    from source_columns
    where event_id is not null
      and voyage_id is not null
      and try_to_timestamp(event_time) is not null
      and port in {{ locode_list() }}
      and (teu is null or teu <= 0)
),
ranked as (
    select
        event_id, container_id, voyage_id, port, event_type, event_time, teu,
        row_number() over (
            partition by event_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from source_columns
    where event_id is not null
      and voyage_id is not null
      and try_to_timestamp(event_time) is not null
      and port in {{ locode_list() }}
      and teu is not null
      and teu > 0
),
dupes as (
    select event_id, container_id, voyage_id, port, event_type, event_time, teu,
           'duplicate' as reason_code
    from ranked
    where _rn > 1
),
rejected as (
    select * from nulls
    union all
    select * from bad_ts
    union all
    select * from bad_loc
    union all
    select * from bad_teu
    union all
    select * from dupes
)
select event_id, container_id, voyage_id, port, event_type, event_time, teu, reason_code
from rejected
