-- ============================================================
-- NYC Mobility Analytics - Tableau Views
-- Database: nyc_mobility | Schema: analytics
-- ============================================================

USE DATABASE nyc_mobility;
USE SCHEMA analytics;

-- 1. City-wide trip volume pre vs post
CREATE OR REPLACE VIEW vw_trip_volume AS
SELECT
    date,
    hour,
    pre_post_flag,
    in_crz,
    SUM(trip_count) AS total_trips
FROM fact_hourly_mobility
GROUP BY date, hour, pre_post_flag, in_crz;

-- 2. Borough-level summary
CREATE OR REPLACE VIEW vw_borough_summary AS
SELECT
    f.date,
    f.hour,
    f.pre_post_flag,
    f.in_crz,
    d.Borough,
    SUM(f.trip_count)        AS total_trips,
    AVG(f.avg_fare)          AS avg_fare,
    AVG(f.modal_shift_index) AS avg_msi
FROM fact_hourly_mobility f
JOIN dim_zone d ON f.PULocationID = d.LocationID
GROUP BY f.date, f.hour, f.pre_post_flag, f.in_crz, d.Borough;

-- 3. Platform competition (Uber vs Lyft)
CREATE OR REPLACE VIEW vw_platform_share AS
SELECT
    date,
    pre_post_flag,
    in_crz,
    SUM(uber_trips)  AS total_uber,
    SUM(lyft_trips)  AS total_lyft,
    AVG(uber_trips * 1.0 / NULLIF(uber_trips + lyft_trips, 0)) AS avg_uber_share
FROM fact_hourly_mobility
GROUP BY date, pre_post_flag, in_crz;

-- 4. Fare and passthrough analysis
CREATE OR REPLACE VIEW vw_fare_analysis AS
SELECT
    pre_post_flag,
    in_crz,
    AVG(avg_fare)              AS avg_fare,
    AVG(avg_driver_pay)        AS avg_driver_pay,
    AVG(avg_cbd_congestion_fee) AS avg_congestion_fee,
    AVG(platform_take_rate)    AS avg_platform_take_rate
FROM fact_hourly_mobility
GROUP BY pre_post_flag, in_crz;

-- 5. Hourly heatmap
CREATE OR REPLACE VIEW vw_hourly_heatmap AS
SELECT
    hour,
    day_of_week,
    pre_post_flag,
    in_crz,
    AVG(trip_count)        AS avg_trips,
    AVG(modal_shift_index) AS avg_msi
FROM fact_hourly_mobility
GROUP BY hour, day_of_week, pre_post_flag, in_crz;

-- 6. Zone-level spatial detail
CREATE OR REPLACE VIEW vw_zone_detail AS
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
FROM fact_hourly_mobility f
JOIN dim_zone d ON f.PULocationID = d.LocationID
GROUP BY f.PULocationID, d.Borough, d.Zone, d.service_zone, f.pre_post_flag, f.in_crz;
