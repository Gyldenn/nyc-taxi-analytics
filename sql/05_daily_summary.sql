-- =============================================================
-- 05_daily_summary.sql
-- Day-level trip and revenue metrics with week-over-week change.
--
-- Techniques: date aggregation · date_format() · LAG() window
--             · derived percentage metrics
--
-- Business question:
--   How did daily trip volume and revenue evolve across January
--   2024, and which days showed the strongest week-over-week
--   improvement or decline?
-- =============================================================

WITH daily_metrics AS (
    SELECT
        pickup_date,
        date_format(pickup_date, 'EEEE')               AS day_name,
        COUNT(*)                                       AS total_trips,
        ROUND(SUM(total_amount), 2)                   AS total_revenue,
        ROUND(AVG(trip_distance), 2)                  AS avg_distance_miles,
        ROUND(AVG(trip_duration_minutes), 1)          AS avg_duration_min,
        ROUND(
            AVG(tip_amount / NULLIF(fare_amount, 0)) * 100, 2
        )                                              AS avg_tip_pct,
        COUNT(DISTINCT PULocationID)                  AS active_pu_zones
    FROM trips
    GROUP BY
        pickup_date,
        date_format(pickup_date, 'EEEE')
),

with_lag AS (
    SELECT
        *,
        LAG(total_trips,   7) OVER (ORDER BY pickup_date) AS trips_prev_week,
        LAG(total_revenue, 7) OVER (ORDER BY pickup_date) AS revenue_prev_week
    FROM daily_metrics
)

SELECT
    pickup_date,
    day_name,
    total_trips,
    total_revenue,
    avg_distance_miles,
    avg_duration_min,
    avg_tip_pct,
    active_pu_zones,
    trips_prev_week,
    ROUND(
        (total_trips - trips_prev_week) / NULLIF(trips_prev_week, 0) * 100, 1
    )                                                      AS trips_wow_pct,
    ROUND(
        (total_revenue - revenue_prev_week) / NULLIF(revenue_prev_week, 0) * 100, 1
    )                                                      AS revenue_wow_pct
FROM   with_lag
ORDER  BY pickup_date
