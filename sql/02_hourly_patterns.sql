-- =============================================================
-- 02_hourly_patterns.sql
-- Trip volume and efficiency by hour, split weekday vs weekend.
--
-- Techniques: aggregation · CASE · NTILE() window function
--
-- Business question:
--   Which hours are peak demand on weekdays vs weekends, and
--   how do fare efficiency and passenger count vary by slot?
-- =============================================================

WITH hourly_stats AS (
    SELECT
        hour_of_day,
        is_weekend,
        COUNT(*)                                                AS trip_count,
        ROUND(AVG(trip_distance), 2)                           AS avg_distance_miles,
        ROUND(AVG(trip_duration_minutes), 1)                   AS avg_duration_min,
        ROUND(AVG(fare_per_mile), 2)                           AS avg_fare_per_mile,
        ROUND(AVG(passenger_count), 2)                         AS avg_passengers,
        ROUND(
            AVG(tip_amount / NULLIF(fare_amount, 0)) * 100, 2
        )                                                       AS avg_tip_pct
    FROM trips
    WHERE trip_duration_minutes BETWEEN 1 AND 120
    GROUP BY
        hour_of_day,
        is_weekend
),

tiered AS (
    SELECT
        *,
        NTILE(4) OVER (
            PARTITION BY is_weekend
            ORDER BY trip_count
        ) AS demand_quartile
    FROM hourly_stats
)

SELECT
    hour_of_day,
    CASE WHEN is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    trip_count,
    avg_distance_miles,
    avg_duration_min,
    avg_fare_per_mile,
    avg_passengers,
    avg_tip_pct,
    CASE demand_quartile
        WHEN 4 THEN 'Peak'
        WHEN 3 THEN 'High'
        WHEN 2 THEN 'Moderate'
        ELSE 'Off-Peak'
    END                                                         AS demand_tier
FROM tiered
ORDER BY
    is_weekend,
    hour_of_day
