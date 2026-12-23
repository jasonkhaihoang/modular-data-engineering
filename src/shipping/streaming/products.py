"""Shipping near-real-time product definitions (Delta CDF micro-batch SQL).

`gold_port_performance_rt` mirrors the batch `gold_port_performance` rules
(dwell ≥ 0, on-time %, TEU > 0) over the CDF change window of
`silver_container_events` plus the current `silver_voyages` snapshot, and is
merged on its natural key `(locode, month)` into a native Iceberg table.
"""

from __future__ import annotations

from data_platform.streaming.rt import RtProduct

PORT_PERFORMANCE_RT_SQL = """
with changed as (
    select voyage_id, port, event_type, event_time
    from rt_changes
),
deduped_events as (
    select distinct
        event_id,
        container_id,
        voyage_id,
        port,
        event_type,
        event_time,
        teu
    from silver_container_events
    where event_id is not null
),
affected_voyage_port as (
    select distinct voyage_id, port
    from changed
    where voyage_id is not null
),
affected as (
    select distinct
        ce.port as locode,
        date_trunc('month', to_timestamp(ce.event_time)) as month
    from deduped_events ce
    join affected_voyage_port avp
        on ce.voyage_id = avp.voyage_id and ce.port = avp.port
    where ce.event_type in ('LOAD', 'DISCHARGE')
),
valid_voyages as (
    select voyage_id from silver_voyages
),
calls as (
    select
        ce.port as locode,
        date_trunc('month', to_timestamp(ce.event_time)) as month,
        ce.voyage_id,
        ce.teu
    from deduped_events ce
    join valid_voyages v on v.voyage_id = ce.voyage_id
    where ce.event_type in ('LOAD', 'DISCHARGE')
),
dwell as (
    select
        ce.voyage_id,
        ce.port as locode,
        (unix_timestamp(to_timestamp(max(ce.event_time)))
            - unix_timestamp(to_timestamp(min(ce.event_time)))) / 3600.0 as dwell_hrs
    from deduped_events ce
    join valid_voyages v on v.voyage_id = ce.voyage_id
    group by ce.voyage_id, ce.port
),
ontime as (
    select
        voyage_id,
        case when to_timestamp(arr_actual) <= to_timestamp(arr_planned) then 1.0 else 0.0 end as on_time
    from silver_voyages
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
"""

gold_port_performance_rt = RtProduct(
    name="gold_port_performance_rt",
    domain="shipping",
    layer="gold",
    entity="port_performance_rt",
    upstream="silver_container_events",
    keys=("locode", "month"),
    sql=PORT_PERFORMANCE_RT_SQL,
    snapshots=("silver_container_events", "silver_voyages"),
    trigger_minutes=30,
    sink_format="iceberg",
    schema=(
        ("locode", "string"),
        ("month", "timestamp"),
        ("vessel_calls", "bigint"),
        ("total_teu", "bigint"),
        ("avg_dwell_hrs", "double"),
        ("on_time_pct", "double"),
    ),
)

PRODUCTS = {"gold_port_performance_rt": gold_port_performance_rt}
RT_TABLES = tuple(PRODUCTS)
