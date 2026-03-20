-- ============================================================
-- NYC Mobility Analytics - Snowflake One-Time Setup
-- Run these statements once in your Snowflake account
-- before executing the pipeline.
-- ============================================================

-- ============================================================
-- 1. CREATE DATABASE AND SCHEMA
-- ============================================================
CREATE DATABASE IF NOT EXISTS nyc_mobility;
USE DATABASE nyc_mobility;
CREATE SCHEMA IF NOT EXISTS analytics;
USE SCHEMA analytics;

-- ============================================================
-- 2. CREATE WAREHOUSE
-- ============================================================
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;

-- ============================================================
-- 3. CREATE STORAGE INTEGRATION (GCS)
-- After running this, retrieve the service account email:
-- DESC INTEGRATION gcs_int;
-- Grant that service account Storage Object Admin on your GCS bucket.
-- ============================================================
CREATE STORAGE INTEGRATION IF NOT EXISTS gcs_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'GCS'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('gcs://msba405-nyc-mobility-data/');

-- Retrieve service account to grant GCS access:
DESC INTEGRATION gcs_int;

-- ============================================================
-- 4. CREATE READ-ONLY USER (optional)
-- ============================================================
CREATE USER IF NOT EXISTS forum_sanjanwala
  PASSWORD = 'ChangeMe123!'
  DEFAULT_ROLE = PUBLIC
  MUST_CHANGE_PASSWORD = FALSE;

CREATE OR REPLACE STAGE gcs_stage_local
  URL = 'gcs://msba405-nyc-mobility-data/processed_local/'
  STORAGE_INTEGRATION = gcs_int
  FILE_FORMAT = parquet_format;

GRANT SELECT ON ALL TABLES IN SCHEMA nyc_mobility.analytics TO USER forum_sanjanwala;
GRANT SELECT ON ALL VIEWS  IN SCHEMA nyc_mobility.analytics TO USER forum_sanjanwala;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO USER forum_sanjanwala;
GRANT USAGE ON DATABASE nyc_mobility TO USER forum_sanjanwala;
GRANT USAGE ON SCHEMA nyc_mobility.analytics TO USER forum_sanjanwala;
