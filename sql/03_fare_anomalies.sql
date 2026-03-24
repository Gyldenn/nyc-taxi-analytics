-- =============================================================
-- 03_fare_anomalies.sql
-- Zones with anomalously high or low fare-per-mile ratios,
-- detected via the IQR fencing method.
--
-- Techniques: multi-step CTE · PERCENTILE_APPROX · STDDEV
--             · conditional flagging · HAVING filter
--
-- Business question:
--   Which pickup zones systematically produce trips where
--   the fare-per-mile is an outlier compared to the same zone's
--   historical distribution?
-- =============================================================

WITH zone_fare_stats AS (
    -- Compute per-zone fare-per-mile distribution parameters
    SELECT
        PULocationID,
        PERCENTILE_APPROX(fare_per_mile, 0.25) AS p25,
        PERCENTILE_APPROX(fare_per_mile, 0.75) AS p75,
        ROUND(AVG(fare_per_mile), 4)            AS mean_fpm,
        ROUND(STDDEV(fare_per_mile), 4)         AS std_fpm
    FROM trips
    WHERE fare_per_mile IS NOT NULL
      AND fare_per_mile > 0
    GROUP BY PULocationID
),

flagged AS (
    -- Label each trip as Normal / High Outlier / Low Outlier
    SELECT
        t.PULocationID,
        z.Borough,
        z.Zone,
        t.trip_distance,
        t.fare_amount,
        t.total_amount,
        t.fare_per_mile,
        s.p25,
        s.p75,
        s.mean_fpm,
        s.std_fpm,
        ROUND(s.p75 - s.p25, 4)                AS iqr,
        CASE
            WHEN t.fare_per_mile > s.p75 + 1.5 * (s.p75 - s.p25)  THEN 'High Outlier'
            WHEN t.fare_per_mile < s.p25 - 1.5 * (s.p75 - s.p25)
             AND t.fare_per_mile > 0                                 THEN 'Low Outlier'
            ELSE 'Normal'
        END                                     AS anomaly_flag
    FROM trips t
    JOIN zone_fare_stats s ON t.PULocationID = s.PULocationID
    JOIN zones z           ON t.PULocationID = z.LocationID
    WHERE t.fare_per_mile IS NOT NULL
)

SELECT
    borough,
    zone,
    anomaly_flag,
    COUNT(*)                               AS trip_count,
    ROUND(AVG(fare_per_mile), 2)          AS avg_fare_per_mile,
    ROUND(AVG(total_amount),  2)          AS avg_total_amount,
    ROUND(AVG(trip_distance), 2)          AS avg_distance_miles,
    ROUND(MIN(fare_per_mile), 2)          AS min_fare_per_mile,
    ROUND(MAX(fare_per_mile), 2)          AS max_fare_per_mile
FROM   flagged
WHERE  anomaly_flag != 'Normal'
GROUP  BY borough, zone, anomaly_flag
HAVING trip_count >= 5
ORDER  BY trip_count DESC
LIMIT  50
