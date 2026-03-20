-- ============================================================
-- NYC Mobility Analytics - Snowflake Schema
-- Database: nyc_mobility | Schema: analytics
-- ============================================================

USE DATABASE nyc_mobility;
USE SCHEMA analytics;

-- ============================================================
-- FILE FORMAT
-- ============================================================
CREATE OR REPLACE FILE FORMAT parquet_format
  TYPE = PARQUET
  SNAPPY_COMPRESSION = TRUE;

-- ============================================================
-- STAGES
-- ============================================================
CREATE OR REPLACE STAGE gcs_stage
  URL = 'gcs://msba405-nyc-mobility-data/processed/'
  STORAGE_INTEGRATION = gcs_int
  FILE_FORMAT = parquet_format;

CREATE OR REPLACE STAGE gcs_stage_lookup
  URL = 'gcs://msba405-nyc-mobility-data/raw/lookup/'
  STORAGE_INTEGRATION = gcs_int
  FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1);

-- ============================================================
-- DIMENSION TABLE
-- ============================================================
CREATE OR REPLACE TABLE dim_zone (
  LocationID    INTEGER,
  Borough       VARCHAR,
  Zone          VARCHAR,
  service_zone  VARCHAR
);

COPY INTO dim_zone
  FROM @gcs_stage_lookup/taxi_zone_lookup.csv
  FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1)
  PURGE = FALSE;

-- ============================================================
-- FACT TABLE
-- ============================================================
CREATE OR REPLACE TABLE fact_hourly_mobility (
  date                     DATE,
  hour                     INTEGER,
  month                    INTEGER,
  year                     INTEGER,
  day_of_week              INTEGER,
  is_rush_hour             BOOLEAN,
  pre_post_flag            STRING,
  in_crz                   BOOLEAN,
  PULocationID             INTEGER,
  trip_count               BIGINT,
  avg_fare                 DOUBLE,
  avg_driver_pay           DOUBLE,
  avg_trip_miles           DOUBLE,
  avg_trip_time_sec        DOUBLE,
  avg_congestion_surcharge DOUBLE,
  avg_cbd_congestion_fee   DOUBLE,
  uber_trips               BIGINT,
  lyft_trips               BIGINT,
  mta_zone                 STRING,
  mta_borough              STRING,
  subway_ridership         DOUBLE,
  subway_transfers         DOUBLE,
  station_count            BIGINT,
  precip_in                DOUBLE,
  temp_f                   DOUBLE,
  wind_speed_mph           DOUBLE,
  is_rainy                 BOOLEAN,
  is_snowy                 BOOLEAN,
  is_hot                   BOOLEAN,
  modal_shift_index        DOUBLE,
  mobility_gap_flag        BOOLEAN,
  platform_take_rate       DOUBLE,
  demand_elasticity        DOUBLE
);

COPY INTO fact_hourly_mobility
  FROM @gcs_stage_local/fact_hourly_mobility/
  FILE_FORMAT = parquet_format
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*\.snappy\.parquet'
  PURGE = FALSE;

-- ============================================================
-- SUPPORTING TABLES
-- ============================================================
CREATE OR REPLACE TABLE hvfhv_agg_full (
  date                     DATE,
  hour                     INTEGER,
  month                    INTEGER,
  year                     INTEGER,
  day_of_week              INTEGER,
  is_rush_hour             BOOLEAN,
  pre_post_flag            STRING,
  in_crz                   BOOLEAN,
  PULocationID             INTEGER,
  trip_count               BIGINT,
  avg_fare                 DOUBLE,
  avg_driver_pay           DOUBLE,
  avg_trip_miles           DOUBLE,
  avg_trip_time_sec        DOUBLE,
  avg_congestion_surcharge DOUBLE,
  avg_cbd_congestion_fee   DOUBLE,
  uber_trips               BIGINT,
  lyft_trips               BIGINT
);

COPY INTO hvfhv_agg_full
  FROM @gcs_stage_local/hvfhv_agg_full/
  FILE_FORMAT = parquet_format
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*\.snappy\.parquet'
  PURGE = FALSE;

CREATE OR REPLACE TABLE mta_agg_full (
  date             DATE,
  hour             INTEGER,
  month            INTEGER,
  year             INTEGER,
  LocationID       BIGINT,
  mta_zone         STRING,
  mta_borough      STRING,
  subway_ridership DOUBLE,
  subway_transfers DOUBLE,
  station_count    BIGINT
);

COPY INTO mta_agg_full
  FROM @gcs_stage_local/mta_agg_full/
  FILE_FORMAT = parquet_format
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*\.snappy\.parquet'
  PURGE = FALSE;

CREATE OR REPLACE TABLE noaa_clean (
  noaa_date      TIMESTAMP,
  noaa_hour      BIGINT,
  precip_in      DOUBLE,
  temp_f         DOUBLE,
  wind_speed_mph DOUBLE,
  is_rainy       BOOLEAN,
  is_snowy       BOOLEAN,
  is_hot         BOOLEAN
);

COPY INTO noaa_clean
  FROM @gcs_stage_local/noaa_clean/
  FILE_FORMAT = parquet_format
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*\.snappy\.parquet'
  PURGE = FALSE;

-- ============================================================
-- VERIFY ROW COUNTS
-- ============================================================
SELECT 'fact_hourly_mobility' AS table_name, COUNT(*) AS row_count FROM fact_hourly_mobility
UNION ALL SELECT 'hvfhv_agg_full',           COUNT(*) FROM hvfhv_agg_full
UNION ALL SELECT 'mta_agg_full',             COUNT(*) FROM mta_agg_full
UNION ALL SELECT 'noaa_clean',               COUNT(*) FROM noaa_clean
UNION ALL SELECT 'dim_zone',                 COUNT(*) FROM dim_zone;
