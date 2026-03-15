USE DATABASE nyc_mobility;
USE SCHEMA analytics;

-- ============================================================
-- NYC MOBILITY ANALYTICS — TABLEAU-FACING VIEWS
-- All views pre-aggregate data so Tableau interactions are instant.
-- Jacinta connects Tableau to these views, not the base tables.
-- ============================================================

-- ============================================================
-- 1. CITY-WIDE TRIP VOLUME PRE VS POST
-- Used for: trip volume trend line chart
-- ============================================================
CREATE OR REPLACE VIEW analytics.vw_trip_volume AS
SELECT
    date,
    hour,
    pre_post_flag,
    in_crz,
    SUM(trip_count) AS total_trips
FROM analytics.fact_hourly_mobility
GROUP BY date, hour, pre_post_flag, in_crz;

-- ============================================================
-- 2. BOROUGH-LEVEL BREAKDOWN
-- Used for: borough map, drill-down from city to zone level
-- Includes in_crz so Tableau can filter CRZ vs non-CRZ per borough
-- ============================================================
CREATE OR REPLACE VIEW analytics.vw_borough_summary AS
SELECT
    f.date,
    f.hour,
    f.pre_post_flag,
    f.in_crz,
    d.Borough,
    SUM(f.trip_count)        AS total_trips,
    AVG(f.avg_fare)          AS avg_fare,
    AVG(f.modal_shift_index) AS avg_msi
FROM analytics.fact_hourly_mobility f
JOIN analytics.dim_zone d ON f.PULocationID = d.LocationID
GROUP BY f.date, f.hour, f.pre_post_flag, f.in_crz, d.Borough;

-- ============================================================
-- 3. PLATFORM COMPETITION — UBER VS LYFT
-- Uses raw count ratio (SUM/SUM) not average of ratios (AVG)
-- This is the statistically correct way to compute market share
-- uber_share_pct + lyft_share_pct = 100%
-- ============================================================
CREATE OR REPLACE VIEW analytics.vw_platform_share AS
SELECT
    date,
    pre_post_flag,
    in_crz,
    SUM(uber_trips)                                                                   AS total_uber,
    SUM(lyft_trips)                                                                   AS total_lyft,
    ROUND(SUM(uber_trips) * 100.0 / NULLIF(SUM(uber_trips) + SUM(lyft_trips), 0), 2) AS uber_share_pct,
    ROUND(SUM(lyft_trips) * 100.0 / NULLIF(SUM(uber_trips) + SUM(lyft_trips), 0), 2) AS lyft_share_pct
FROM analytics.fact_hourly_mobility
GROUP BY date, pre_post_flag, in_crz;

-- ============================================================
-- 4. FARE PASSTHROUGH ANALYSIS
-- Excludes negative fares (avg_fare > 0) — ~26k TLC data quality rows
-- avg_base_fare_excl_fee = what rider paid excluding the congestion fee
-- Controls for trip distance and hour to enable apples-to-apples comparison
-- ============================================================
CREATE OR REPLACE VIEW analytics.vw_fare_analysis AS
SELECT
    pre_post_flag,
    in_crz,
    hour,
    ROUND(avg_trip_miles, 0)                              AS trip_miles_bucket,
    AVG(avg_fare)                                         AS avg_total_fare,
    AVG(avg_fare - COALESCE(avg_cbd_congestion_fee, 0))   AS avg_base_fare_excl_fee,
    AVG(avg_cbd_congestion_fee)                           AS avg_fee_collected,
    AVG(avg_driver_pay)                                   AS avg_driver_pay,
    AVG(platform_take_rate)                               AS avg_platform_take_rate,
    COUNT(*)                                              AS row_count
FROM analytics.fact_hourly_mobility
WHERE avg_fare > 0
GROUP BY pre_post_flag, in_crz, hour, ROUND(avg_trip_miles, 0);

-- ============================================================
-- 5. HOURLY HEATMAP
-- Used for: hour × day_of_week demand heatmap
-- day_of_week: 1=Sunday, 2=Monday, ... 7=Saturday (Spark dayofweek convention)
-- is_rush_hour: weekdays 7-9am and 5-7pm only (weekends excluded)
-- ============================================================
CREATE OR REPLACE VIEW analytics.vw_hourly_heatmap AS
SELECT
    hour,
    day_of_week,
    pre_post_flag,
    in_crz,
    AVG(trip_count)        AS avg_trips,
    AVG(modal_shift_index) AS avg_msi
FROM analytics.fact_hourly_mobility
GROUP BY hour, day_of_week, pre_post_flag, in_crz;

-- ============================================================
-- 6. ZONE-LEVEL SPATIAL DETAIL
-- Used for: spatial spillover map, zone drill-down
-- Joins dim_zone to get human-readable Borough, Zone, service_zone
-- ============================================================
CREATE OR REPLACE VIEW analytics.vw_zone_detail AS
SELECT
    f.PULocationID,
    d.Borough,
    d.Zone,
    d.service_zone,
    f.pre_post_flag,
    f.in_crz,
    SUM(f.trip_count)        AS total_trips,
    AVG(f.avg_fare)          AS avg_fare,
    AVG(f.modal_shift_index) AS avg_msi
FROM analytics.fact_hourly_mobility f
JOIN analytics.dim_zone d ON f.PULocationID = d.LocationID
GROUP BY f.PULocationID, d.Borough, d.Zone, d.service_zone, f.pre_post_flag, f.in_crz;

-- ============================================================
-- 7. PASSTHROUGH CROSS-SECTIONAL ANALYSIS
-- Post period only — uses non-CRZ as inflation control
-- avg_base_fare_excl_fee: fare minus the recorded fee amount
-- Compare CRZ vs non-CRZ in the same hour/distance bucket:
--   if CRZ base fare < non-CRZ base fare → platforms compressed CRZ margin
--   gap = estimated platform absorption amount
-- ============================================================
CREATE OR REPLACE VIEW analytics.vw_passthrough_analysis AS
SELECT
    in_crz,
    hour,
    ROUND(avg_trip_miles, 0)                              AS trip_miles_bucket,
    AVG(avg_fare - COALESCE(avg_cbd_congestion_fee, 0))   AS avg_base_fare_excl_fee,
    AVG(avg_cbd_congestion_fee)                           AS avg_fee_collected,
    AVG(avg_driver_pay)                                   AS avg_driver_pay,
    COUNT(*)                                              AS row_count
FROM analytics.fact_hourly_mobility
WHERE pre_post_flag = 'post'
AND avg_fare > 0
GROUP BY in_crz, hour, ROUND(avg_trip_miles, 0);

-- ============================================================
-- GRANTS
-- To grant access to teammates without giving them full write access to the base tables, we grant SELECT on the views but not the underlying tables.
-- This way, they can connect Tableau to the views and explore the data without risking accidental modifications to the raw data.
-- ============================================================
GRANT SELECT ON ALL VIEWS IN SCHEMA nyc_mobility.analytics TO USER forum_sanjanwala;
GRANT SELECT ON ALL VIEWS IN SCHEMA nyc_mobility.analytics TO USER shreyans_satpathy;