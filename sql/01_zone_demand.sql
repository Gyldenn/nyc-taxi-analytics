-- =============================================================
-- 01_zone_demand.sql
-- Top pickup zones with intra-borough demand ranking.
--
-- Techniques: CTE · aggregation · RANK() window function · JOIN
--
-- Business question:
--   Which zones consistently receive the most pickups, and how
--   does each zone rank within its borough?
-- =============================================================

WITH zone_demand AS (
    SELECT
        t.PULocationID                                              AS location_id,
        z.Borough                                                   AS borough,
        z.Zone                                                      AS zone,
        z.service_zone,
        COUNT(*)                                                    AS trip_count,
        ROUND(AVG(t.fare_amount), 2)                               AS avg_fare,
        ROUND(AVG(t.tip_amount), 2)                                AS avg_tip,
        ROUND(AVG(t.trip_distance), 2)                             AS avg_distance_miles,
        ROUND(AVG(t.trip_duration_minutes), 1)                     AS avg_duration_min,
        ROUND(
            AVG(t.tip_amount / NULLIF(t.fare_amount, 0)) * 100, 2
        )                                                           AS avg_tip_pct
    FROM trips t
    JOIN zones z
      ON t.PULocationID = z.LocationID
    GROUP BY
        t.PULocationID,
        z.Borough,
        z.Zone,
        z.service_zone
),

ranked AS (
    SELECT
        *,
        RANK() OVER (ORDER BY trip_count DESC)
            AS overall_rank,
        RANK() OVER (PARTITION BY borough ORDER BY trip_count DESC)
            AS borough_rank
    FROM zone_demand
)

SELECT *
FROM   ranked
WHERE  borough_rank <= 10
ORDER  BY borough, borough_rank
