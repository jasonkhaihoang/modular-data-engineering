-- depends_on: {{ ref('silver_container_events') }}
-- depends_on: {{ ref('silver_voyages') }}
{{ config(
    materialized='delta_cdf_merge',
    alias='port_performance',
    upstreams=['silver.container_events', 'silver.voyages'],
    keys=['locode', 'month'],
    tags=['gold']
) }}

with changed_events as (
    select voyage_id, port, event_type, event_time
    from {{ cdf_changes('silver.container_events') }}
),
changed_voyages as (
    select voyage_id
    from {{ cdf_changes('silver.voyages') }}
),
affected_voyage_port as (
    select distinct voyage_id, port
    from changed_events
    where voyage_id is not null
),
affected_from_events as (
    select distinct
        ce.port as locode,
        date_trunc('month', to_timestamp(ce.event_time)) as month
    from silver.container_events ce
    join affected_voyage_port avp
        on ce.voyage_id = avp.voyage_id and ce.port = avp.port
    where ce.event_type in ('LOAD', 'DISCHARGE')
),
affected_from_voyages as (
    select distinct
        ce.port as locode,
        date_trunc('month', to_timestamp(ce.event_time)) as month
    from silver.container_events ce
    join changed_voyages cv on ce.voyage_id = cv.voyage_id
    where ce.event_type in ('LOAD', 'DISCHARGE')
),
affected as (
    select * from affected_from_events
    union
    select * from affected_from_voyages
),
valid_voyages as (
    select voyage_id from silver.voyages
),
calls as (
    select
        ce.port as locode,
        date_trunc('month', to_timestamp(ce.event_time)) as month,
        ce.voyage_id,
        ce.teu
    from silver.container_events ce
    join valid_voyages v on v.voyage_id = ce.voyage_id
    where ce.event_type in ('LOAD', 'DISCHARGE')
),
dwell as (
    select
        ce.voyage_id,
        ce.port as locode,
        (unix_timestamp(to_timestamp(max(ce.event_time))) - unix_timestamp(to_timestamp(min(ce.event_time)))) / 3600.0 as dwell_hrs
    from silver.container_events ce
    join valid_voyages v on v.voyage_id = ce.voyage_id
    group by ce.voyage_id, ce.port
),
ontime as (
    select
        voyage_id,
        case when to_timestamp(arr_actual) <= to_timestamp(arr_planned) then 1.0 else 0.0 end as on_time
    from silver.voyages
),
agg as (
    select
        c.locode,
        c.month,
        count(distinct c.voyage_id) as vessel_calls,
        sum(c.teu) as total_teu,
        avg(d.dwell_hrs) as avg_dwell_hrs,
        100.0 * avg(o.on_time) as on_time_pct
    from calls c
    left join dwell d
        on d.voyage_id = c.voyage_id and d.locode = c.locode
    left join ontime o
        on o.voyage_id = c.voyage_id
    group by c.locode, c.month
)
select
    a.locode,
    a.month,
    g.vessel_calls,
    g.total_teu,
    g.avg_dwell_hrs,
    g.on_time_pct
from affected a
join agg g
    on g.locode = a.locode and g.month = a.month
