-- depends_on: {{ ref('silver_container_events') }}
{{ config(
    materialized='delta_cdf_merge',
    alias='container_journeys',
    upstreams=['silver.container_events'],
    keys=['container_id'],
    tags=['gold']
) }}

with changed as (
    select distinct container_id
    from {{ cdf_changes('silver.container_events') }}
    where container_id is not null
),
ordered as (
    select
        container_id,
        voyage_id,
        port,
        event_time,
        row_number() over (partition by container_id order by event_time) as seq,
        count(*) over (partition by container_id) as n_events
    from silver.container_events
    where container_id in (select container_id from changed)
),
first_last as (
    select
        container_id,
        max(case when seq = 1 then port end) as origin,
        max(case when seq = n_events then port end) as dest,
        count(distinct voyage_id) - 1 as transship_count,
        (unix_timestamp(to_timestamp(max(event_time))) - unix_timestamp(to_timestamp(min(event_time)))) / 3600.0 as total_dwell_hrs
    from ordered
    group by container_id
)
select container_id, origin, dest, transship_count, total_dwell_hrs
from first_last
