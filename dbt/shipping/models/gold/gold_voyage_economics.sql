-- depends_on: {{ ref('silver_container_events') }}
-- depends_on: {{ ref('silver_voyages') }}
-- depends_on: {{ ref('silver_vessels') }}
{{ config(
    materialized='delta_cdf_merge',
    alias='voyage_economics',
    upstreams=['silver.container_events', 'silver.voyages', 'silver.vessels'],
    keys=['voyage_id'],
    tags=['gold']
) }}

with changed_events as (
    select voyage_id
    from {{ cdf_changes('silver.container_events') }}
    where voyage_id is not null
),
changed_voyages as (
    select voyage_id
    from {{ cdf_changes('silver.voyages') }}
    where voyage_id is not null
),
changed_vessels as (
    select vessel_id
    from {{ cdf_changes('silver.vessels') }}
    where vessel_id is not null
),
affected_from_vessels as (
    select distinct v.voyage_id
    from silver.voyages v
    join changed_vessels cv on cv.vessel_id = v.vessel_id
),
affected as (
    select distinct voyage_id from changed_events
    union
    select distinct voyage_id from changed_voyages
    union
    select voyage_id from affected_from_vessels
),
voyage_teu as (
    select voyage_id, sum(teu) as loaded_teu
    from silver.container_events
    where event_type = 'LOAD'
    group by voyage_id
)
select
    v.voyage_id,
    v.vessel_id,
    concat(v.origin, '->', v.dest) as lane,
    100.0 * coalesce(t.loaded_teu, 0) / nullif(ves.capacity_teu, 0) as utilization_pct,
    (unix_timestamp(to_timestamp(v.arr_actual)) - unix_timestamp(to_timestamp(v.arr_planned))) / 3600.0 as delay_hrs,
    coalesce(t.loaded_teu, 0) as teu_proxy
from silver.voyages v
left join voyage_teu t on t.voyage_id = v.voyage_id
left join silver.vessels ves on ves.vessel_id = v.vessel_id
where v.voyage_id in (select voyage_id from affected)
