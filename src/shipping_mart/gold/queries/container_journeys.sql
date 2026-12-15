WITH ordered AS (
    SELECT
        container_id,
        voyage_id,
        port,
        event_time,
        ROW_NUMBER() OVER (PARTITION BY container_id ORDER BY event_time) AS seq,
        COUNT(*) OVER (PARTITION BY container_id) AS n_events
    FROM container_events
),
first_last AS (
    SELECT
        container_id,
        MAX(CASE WHEN seq = 1 THEN port END) AS origin,
        MAX(CASE WHEN seq = n_events THEN port END) AS dest,
        MAX(CASE WHEN seq = 1 THEN voyage_id END) AS first_voyage,
        COUNT(DISTINCT voyage_id) - 1 AS transship_count,
        (unix_timestamp(to_timestamp(MAX(event_time))) - unix_timestamp(to_timestamp(MIN(event_time)))) / 3600.0 AS total_dwell_hrs
    FROM ordered
    GROUP BY container_id
)
SELECT
    container_id,
    origin,
    dest,
    transship_count,
    total_dwell_hrs
FROM first_last
