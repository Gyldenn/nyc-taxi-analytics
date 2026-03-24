-- =============================================================
-- 04_route_analysis.sql
-- Most-traveled pickup → dropoff corridors, ranked by volume,
-- revenue, and tip rate.
--
-- Techniques: self-aliased JOIN (same lookup table twice)
--             · aggregation · HAVING · multi-column RANK()
--
-- Business question:
--   What are the highest-volume and highest-revenue origin–
--   destination corridors, and which corridors tip the most?
-- =============================================================

WITH route_metrics AS (
    SELECT
        t.PULocationID,
        t.DOLocationID,
        pu.Borough                                              AS pickup_borough,
        pu.Zone                                                 AS pickup_zone,
        do.Borough                                              AS dropoff_borough,
        do.Zone                                                 AS dropoff_zone,
        COUNT(*)                                               AS trip_count,
        ROUND(AVG(t.trip_distance), 2)                        AS avg_distance_miles,
        ROUND(AVG(t.trip_duration_minutes), 1)                AS avg_duration_min,
        ROUND(AVG(t.fare_amount), 2)                          AS avg_fare,
        ROUND(
            AVG(t.tip_amount / NULLIF(t.fare_amount, 0)) * 100, 2
        )                                                       AS avg_tip_pct,
        ROUND(SUM(t.total_amount), 2)                         AS total_revenue
    FROM trips t
    JOIN zones pu ON t.PULocationID = pu.LocationID
    JOIN zones do ON t.DOLocationID = do.LocationID
    WHERE t.PULocationID != t.DOLocationID
    GROUP BY
        t.PULocationID,
        t.DOLocationID,
        pu.Borough,
        pu.Zone,
        do.Borough,
        do.Zone
    HAVING trip_count >= 50
),

ranked AS (
    SELECT
        *,
        RANK() OVER (ORDER BY trip_count    DESC) AS popularity_rank,
        RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank,
        RANK() OVER (ORDER BY avg_tip_pct   DESC) AS tip_rank
    FROM route_metrics
)

SELECT *
FROM   ranked
ORDER  BY popularity_rank
LIMIT  50
