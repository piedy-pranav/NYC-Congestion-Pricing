-- ============================================================
-- NYC MOBILITY ANALYTICS — DATA QUALITY HEALTH CHECK
-- Run these queries after every pipeline completion to verify
-- data integrity before presenting results.
-- Expected values documented in each query comment.
-- ============================================================

USE DATABASE nyc_mobility;
USE SCHEMA analytics;

-- ============================================================
-- 1. ROW COUNTS PER TABLE
-- Expected: fact=4692159, hvfhv=4692159, mta=1764699, noaa=11544, dim=265
-- ============================================================
SELECT 'fact_hourly_mobility' AS table_name, COUNT(*) AS row_count FROM nyc_mobility.analytics.fact_hourly_mobility
UNION ALL SELECT 'hvfhv_agg_full',  COUNT(*) FROM nyc_mobility.analytics.hvfhv_agg_full
UNION ALL SELECT 'mta_agg_full',    COUNT(*) FROM nyc_mobility.analytics.mta_agg_full
UNION ALL SELECT 'noaa_clean',      COUNT(*) FROM nyc_mobility.analytics.noaa_clean
UNION ALL SELECT 'dim_zone',        COUNT(*) FROM nyc_mobility.analytics.dim_zone;

-- ============================================================
-- 2. DATE RANGE AND PRE/POST SPLIT
-- Expected: pre covers Jan-Aug 2024, post covers Jan-Aug 2025
-- ============================================================
SELECT
    pre_post_flag,
    MIN(date)            AS min_date,
    MAX(date)            AS max_date,
    COUNT(DISTINCT date) AS distinct_dates,
    COUNT(*)             AS row_count
FROM nyc_mobility.analytics.fact_hourly_mobility
GROUP BY pre_post_flag
ORDER BY pre_post_flag;

-- ============================================================
-- 3. YEAR/MONTH COVERAGE
-- Expected: ONLY months 1-8 for BOTH 2024 and 2025
-- No September-December rows should appear for either year
-- ============================================================
SELECT year, month, pre_post_flag, COUNT(*) AS row_count
FROM nyc_mobility.analytics.fact_hourly_mobility
GROUP BY year, month, pre_post_flag
ORDER BY year, month;

-- ============================================================
-- 4. CRZ FLAG DISTRIBUTION
-- Expected: avg_cbd_congestion_fee near 0 for pre, near 1.50 for post+CRZ
-- ============================================================
SELECT
    in_crz,
    pre_post_flag,
    COUNT(*)                    AS row_count,
    SUM(trip_count)             AS total_trips,
    AVG(avg_fare)               AS avg_fare,
    AVG(avg_driver_pay)         AS avg_driver_pay,
    AVG(avg_cbd_congestion_fee) AS avg_fee
FROM nyc_mobility.analytics.fact_hourly_mobility
GROUP BY in_crz, pre_post_flag
ORDER BY in_crz, pre_post_flag;

-- ============================================================
-- 5. RUSH HOUR FLAG SANITY
-- Expected: is_rush_hour = FALSE for day_of_week 1 (Sun) and 7 (Sat)
-- If any row has day_of_week IN (1,7) AND is_rush_hour = TRUE, the fix failed
-- ============================================================
SELECT
    day_of_week,
    is_rush_hour,
    COUNT(*) AS row_count
FROM nyc_mobility.analytics.fact_hourly_mobility
GROUP BY day_of_week, is_rush_hour
ORDER BY day_of_week, is_rush_hour;

-- ============================================================
-- 6. UBER/LYFT SANITY CHECK
-- Expected: Uber (HV0003) should be ~73-75% market share
-- If Lyft shows higher share, the license number mapping is swapped
-- ============================================================
SELECT
    pre_post_flag,
    in_crz,
    SUM(uber_trips) AS total_uber,
    SUM(lyft_trips) AS total_lyft,
    ROUND(SUM(uber_trips) * 100.0 / NULLIF(SUM(uber_trips) + SUM(lyft_trips), 0), 2) AS uber_share_pct
FROM nyc_mobility.analytics.fact_hourly_mobility
GROUP BY pre_post_flag, in_crz
ORDER BY in_crz, pre_post_flag;

-- ============================================================
-- 7. CBD CONGESTION FEE VALUES
-- Expected: pre-period ~0 (tiny non-zero values are acceptable)
--           post+CRZ: avg ~$0.97 (some trips exempt, partial hours)
--           post+non-CRZ: small non-zero due to in_crz pickup+dropoff definition
-- ============================================================
SELECT
    pre_post_flag,
    in_crz,
    AVG(avg_cbd_congestion_fee)  AS avg_fee,
    MIN(avg_cbd_congestion_fee)  AS min_fee,
    MAX(avg_cbd_congestion_fee)  AS max_fee,
    COUNT(CASE WHEN avg_cbd_congestion_fee > 0 THEN 1 END) AS row_count_with_fee
FROM nyc_mobility.analytics.fact_hourly_mobility
GROUP BY pre_post_flag, in_crz
ORDER BY in_crz, pre_post_flag;

-- ============================================================
-- 8. NULL CHECK ON ALL CRITICAL COLUMNS
-- Expected: zero nulls on date, hour, flag, in_crz, location, trips, fare, pay, miles, uber, lyft
-- Acceptable nulls: subway (~1.85M), temp/precip (~945K), msi (~1.85M) — see README
-- ============================================================
SELECT
    COUNT(CASE WHEN date IS NULL THEN 1 END)                AS null_date,
    COUNT(CASE WHEN hour IS NULL THEN 1 END)                AS null_hour,
    COUNT(CASE WHEN pre_post_flag IS NULL THEN 1 END)       AS null_flag,
    COUNT(CASE WHEN in_crz IS NULL THEN 1 END)              AS null_in_crz,
    COUNT(CASE WHEN PULocationID IS NULL THEN 1 END)        AS null_location,
    COUNT(CASE WHEN trip_count IS NULL THEN 1 END)          AS null_trips,
    COUNT(CASE WHEN avg_fare IS NULL THEN 1 END)            AS null_fare,
    COUNT(CASE WHEN avg_driver_pay IS NULL THEN 1 END)      AS null_driver_pay,
    COUNT(CASE WHEN avg_trip_miles IS NULL THEN 1 END)      AS null_trip_miles,
    COUNT(CASE WHEN uber_trips IS NULL THEN 1 END)          AS null_uber,
    COUNT(CASE WHEN lyft_trips IS NULL THEN 1 END)          AS null_lyft,
    COUNT(CASE WHEN subway_ridership IS NULL THEN 1 END)    AS null_subway,
    COUNT(CASE WHEN temp_f IS NULL THEN 1 END)              AS null_temp,
    COUNT(CASE WHEN precip_in IS NULL THEN 1 END)           AS null_precip,
    COUNT(CASE WHEN modal_shift_index IS NULL THEN 1 END)   AS null_msi
FROM nyc_mobility.analytics.fact_hourly_mobility;

-- ============================================================
-- 9. DIM ZONE JOIN INTEGRITY
-- Expected: 0 unmatched locations
-- If non-zero, some PULocationIDs in fact table have no entry in dim_zone
-- ============================================================
SELECT COUNT(*) AS unmatched_locations
FROM nyc_mobility.analytics.fact_hourly_mobility f
LEFT JOIN nyc_mobility.analytics.dim_zone d ON f.PULocationID = d.LocationID
WHERE d.LocationID IS NULL;

-- ============================================================
-- 10. HOUR DISTRIBUTION
-- Expected: min=0, max=23, distinct=24
-- ============================================================
SELECT
    MIN(hour)            AS min_hour,
    MAX(hour)            AS max_hour,
    COUNT(DISTINCT hour) AS distinct_hours
FROM nyc_mobility.analytics.fact_hourly_mobility;

-- ============================================================
-- 11. TRIP COUNT SANITY
-- Expected: zero_or_neg_trips = 0, min_trips >= 1
-- ============================================================
SELECT
    COUNT(CASE WHEN trip_count <= 0 THEN 1 END) AS zero_or_neg_trips,
    MIN(trip_count)                             AS min_trips,
    MAX(trip_count)                             AS max_trips,
    AVG(trip_count)                             AS avg_trips
FROM nyc_mobility.analytics.fact_hourly_mobility;

-- ============================================================
-- 12. FARE SANITY
-- Expected: fare_less_than_pay ~26k (known TLC data quality issue)
--           zero_fare ~same — these are the same rows with negative fares
--           All fare analysis views exclude avg_fare <= 0
-- ============================================================
SELECT
    COUNT(CASE WHEN avg_fare < avg_driver_pay THEN 1 END) AS fare_less_than_pay,
    COUNT(CASE WHEN avg_fare <= 0 THEN 1 END)             AS zero_or_neg_fare,
    MIN(avg_fare)                                         AS min_fare,
    MAX(avg_fare)                                         AS max_fare
FROM nyc_mobility.analytics.fact_hourly_mobility;

-- ============================================================
-- 13. MODAL SHIFT INDEX SANITY
-- Expected: no negative values, reasonable range (0-200)
-- Very high values indicate zones with many subway riders but few rides
-- ============================================================
SELECT
    COUNT(CASE WHEN modal_shift_index < 0 THEN 1 END) AS negative_msi,
    MIN(modal_shift_index)                            AS min_msi,
    MAX(modal_shift_index)                            AS max_msi,
    AVG(modal_shift_index)                            AS avg_msi
FROM nyc_mobility.analytics.fact_hourly_mobility
WHERE modal_shift_index IS NOT NULL;

-- ============================================================
-- 14. LAST LOAD TIMESTAMP CHECK
-- Run after pipeline to confirm tables were updated at expected time
-- Compare LAST_ALTERED_PACIFIC to when you triggered the DAG
-- ============================================================
SELECT
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    ROW_COUNT,
    CONVERT_TIMEZONE('America/Los_Angeles', LAST_ALTERED) AS LAST_ALTERED_PACIFIC
FROM NYC_MOBILITY.INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA != 'INFORMATION_SCHEMA'
ORDER BY LAST_ALTERED DESC;