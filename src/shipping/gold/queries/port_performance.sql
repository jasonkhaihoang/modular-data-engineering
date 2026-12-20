WITH calls AS (
    SELECT
        port AS locode,
        date_trunc('month', to_timestamp(event_time)) AS month,
        voyage_id,
        teu
    FROM container_events
    WHERE event_type IN ('LOAD', 'DISCHARGE')
),
dwell AS (
    SELECT
        voyage_id,
        port AS locode,
        (unix_timestamp(to_timestamp(MAX(event_time))) - unix_timestamp(to_timestamp(MIN(event_time)))) / 3600.0 AS dwell_hrs
    FROM container_events
    GROUP BY voyage_id, port
),
ontime AS (
    SELECT
        voyage_id,
        CASE WHEN to_timestamp(arr_actual) <= to_timestamp(arr_planned) THEN 1.0 ELSE 0.0 END AS on_time
    FROM voyages
)
SELECT
    c.locode,
    c.month,
    COUNT(DISTINCT c.voyage_id) AS vessel_calls,
    SUM(c.teu) AS total_teu,
    AVG(d.dwell_hrs) AS avg_dwell_hrs,
    100.0 * AVG(o.on_time) AS on_time_pct
FROM calls c
LEFT JOIN dwell d
    ON d.voyage_id = c.voyage_id AND d.locode = c.locode
LEFT JOIN ontime o
    ON o.voyage_id = c.voyage_id
GROUP BY c.locode, c.month
