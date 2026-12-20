WITH voyage_teu AS (
    SELECT
        voyage_id,
        SUM(teu) AS loaded_teu
    FROM container_events
    WHERE event_type = 'LOAD'
    GROUP BY voyage_id
)
SELECT
    v.voyage_id,
    v.vessel_id,
    CONCAT(v.origin, '->', v.dest) AS lane,
    100.0 * COALESCE(t.loaded_teu, 0) / NULLIF(ves.capacity_teu, 0) AS utilization_pct,
    (unix_timestamp(to_timestamp(v.arr_actual)) - unix_timestamp(to_timestamp(v.arr_planned))) / 3600.0 AS delay_hrs,
    COALESCE(t.loaded_teu, 0) AS teu_proxy
FROM voyages v
LEFT JOIN voyage_teu t ON t.voyage_id = v.voyage_id
LEFT JOIN vessels ves ON ves.vessel_id = v.vessel_id
