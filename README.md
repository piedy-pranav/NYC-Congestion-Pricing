# MSBA 405 Final Project — Team 11
## NYC Congestion Pricing: Impact on Ride-Hail Demand

**Course:** MSBA 405 — Database Management | **UCLA Anderson School of Management**

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Key Findings](#key-findings)
3. [Pipeline Architecture](#pipeline-architecture)
4. **[How to Run the Pipeline](#how-to-run-the-pipeline)** 📌
6. [File Descriptions](#file-descriptions)
7. [Airflow Orchestration — Deep Dive](#airflow-orchestration--deep-dive)
8. [Spark Transformations — Deep Dive](#spark-transformations--deep-dive)
9. [Snowflake Schema](#snowflake-schema)
10. **[Tableau Dashboard](#tableau-dashboard)** 📌
11. **[Data Sources](#data-sources)** 📌
12. [Known Limitations](#known-limitations)
13. [Future Scope](#future-scope)

---

## Project Overview

On January 5, 2025, New York City implemented a $1.50 congestion surcharge on all Uber and Lyft (HVFHV) trips entering or leaving the Central Revenue Zone (CRZ) — the area south of 60th Street in Manhattan. The policy goal was to reduce vehicle congestion and fund MTA subway improvements by making ride-hail trips more expensive, thereby shifting riders to public transit.

This project builds a full end-to-end data engineering pipeline to process ~18GB of raw NYC trip data and answer five concrete policy questions:

1. Did the fee reduce ride-hail demand in the CRZ?
2. Who absorbed the cost — riders or platforms?
3. Did riders switch to the subway?
4. Did trips displace to areas just outside the CRZ boundary?
5. Did Uber and Lyft respond differently to the fee?

The pipeline ingests TLC HVFHV trip records, MTA subway ridership, and NOAA weather data; processes them using Apache Spark on GCP Dataproc; loads the results into Snowflake; and serves interactive visualizations via Tableau.

[🔝](#table-of-contents)

---

## Key Findings

| Analysis | Finding |
|---|---|
| **Demand Impact (DiD)** | -50.2% reduction in CRZ ride-hail demand (p<0.001, weighted WLS, zone FE, clustered SE). Conservative specification: -4.24% (p=0.64). True effect lies between these bounds. |
| **Fare Passthrough** | Platforms absorbed the majority of the $1.50 fee. Across 407 of 472 hour/distance buckets, CRZ riders bore zero additional base fare burden relative to non-CRZ riders in the same period. |
| **Modal Shift** | Modal Shift Index (subway riders per ride-hail trip) rose post-pricing in CRZ zones, peaking in April-May 2025 before declining — suggesting short-term behavioral shift that faded by summer. |
| **Spatial Spillover** | Trip volume increased +5.5% in zones 500m-1km outside the CRZ boundary — trips displaced rather than eliminated. |
| **Platform Competition** | Lyft gained approximately 3-4 percentage points of market share from Uber post-pricing in CRZ zones. |
| **Weather Interaction** | Weather was not a significant moderator of the pricing effect (p=0.439). |

**Interpretation:** The $1.50 fee did not produce a clean reduction in CRZ demand. Platforms absorbed the fee to protect demand, trips displaced spatially rather than disappearing, and any modal shift to transit was short-lived. The policy generated MTA revenue but did not achieve its congestion reduction goal at the $1.50 price point.

[🔝](#table-of-contents)

---

## Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        RAW DATA (GCS)                           │
│  gs://msba405-nyc-mobility-data/raw/                            │
│  ├── hvfhv/     ~18GB TLC parquet files (16 months)             │
│  ├── mta/       MTA subway hourly ridership CSV                 │
│  ├── noaa/      Weather CSV (JFK, LGA, Central Park)            │
│  └── lookup/    NYC taxi zone shapefile + CSV                   │
└──────────────────────────┬──────────────────────────────────────┘
                           │ Airflow DAG triggers
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│              STEP 1: ETL — test_dataproc.py                     │
│  Dataproc Spark job                                             │
│  • Builds MTA station→zone crosswalk via GeoPandas spatial join │
│  • Processes 16 HVFHV parquet files month by month              │
│  • Aggregates 200M+ trip rows to hourly zone summaries          │
│  • Assigns pre_post_flag, in_crz, is_rush_hour flags            │
│  • Processes MTA ridership and links to taxi zones              │
│  • Cleans and averages NOAA weather across 3 stations           │
│  Output: hvfhv_agg_full, mta_agg_full, noaa_clean (GCS)         │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│           STEP 2: FACT TABLE — build_fact.py                    │
│  Dataproc Spark job                                             │
│  • Joins hvfhv_agg_full + mta_agg_full on zone+date+hour        │
│  • Joins NOAA weather on date+hour                              │
│  • Derives modal_shift_index, mobility_gap_flag,                │
│    platform_take_rate, demand_elasticity                        │
│  Output: fact_hourly_mobility (GCS) — 4,692,159 rows            │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│        STEP 3: DESCRIPTIVE VIZ — viz_dataproc.py                │
│  Dataproc Spark job                                             │
│  • 8 exploratory plots: trip volume, modal shift,               │
│    zone-level changes, fare, ridership, rush hour, gaps         │
│  Output: PNG plots in gs://.../output/plots/                    │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│      STEP 4: EXTENDED ANALYSIS — test2_dataproc.py              │
│  Dataproc Spark job                                             │
│  • DiD regression (WLS, zone FE, clustered SE)                  │
│  • Platform asymmetry (Uber vs Lyft)                            │
│  • Fare passthrough analysis                                    │
│  • Spatial spillover by distance band from CRZ                  │
│  • Weather interaction regression                               │
│  • Modal shift persistence / adoption curve                     │
│  Output: CSV result tables + plots in GCS                       │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│          STEP 5: EXTENDED VIZ — viz2_dataproc.py                │
│  Dataproc Spark job                                             │
│  • Fixed scatter, small multiples, diverging bar charts         │
│  Output: PNG plots in gs://.../output/plots/                    │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│         STEP 6: SNOWFLAKE LOAD — load_snowflake task            │
│  Airflow PythonOperator (runs on airflow-vm)                    │
│  • Truncates all 4 Snowflake tables                             │
│  • COPY INTO from GCS stage via Parquet file format             │
│  • Loads: fact_hourly_mobility, hvfhv_agg_full,                 │
│           mta_agg_full, noaa_clean                              │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│              SNOWFLAKE — Serving Layer                          │
│  Database: nyc_mobility | Schema: analytics                     │
│  • 4 base tables + 7 analytical views                           │
│  • GCS storage integration for direct parquet loading           │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│              TABLEAU PUBLIC — Client Layer                      │
│  Interactive dashboard with filters, drill-down, pivots         │
│  Connected via Snowflake extract (not live connection)          │
└─────────────────────────────────────────────────────────────────┘
```

During development, we explored building a custom React frontend and a Streamlit dashboard as alternative client layers. Both approaches were deprioritized in favor of Tableau due to: (1) Tableau's native Snowflake connector eliminating custom data fetch code, (2) built-in slice/dice and drill-down capabilities matching the course requirements without additional development, and (3) Tableau Public providing a shareable hosted URL without requiring a running server. The Streamlit and React prototypes are not included in this repository as they were not taken to production.

**Infrastructure:**
- **Orchestration:** Apache Airflow 2.8.1 on GCE VM `airflow-vm` (e2-small, us-west1-b)
- **Compute:** GCP Dataproc cluster `nyc-mobility-cluster` (e2-standard-2 × 3 nodes, us-west1-a)
- **Storage:** GCS bucket `gs://msba405-nyc-mobility-data`
- **Serving:** Snowflake (account: MTB23973, database: nyc_mobility, schema: analytics)
- **Visualization:** Tableau Public

[🔝](#table-of-contents)

---

## How to Run the Pipeline

### Single Command (run this from any machine with gcloud CLI)

```bash
gcloud compute ssh kartikeya_mandhar511@airflow-vm \
  --zone=us-west1-b \
  --project=msba405-nyc-mobility \
  --command="source ~/airflow_env/bin/activate && airflow webserver -D && airflow scheduler -D && sleep 10 && airflow dags trigger nyc_mobility_pipeline"
```

This command:
1. SSH's into the Airflow VM on GCP
2. Activates the Python virtual environment
3. Starts the Airflow webserver (port 8080) as a daemon
4. Starts the Airflow scheduler as a daemon
5. Waits 10 seconds for the scheduler to initialize
6. Triggers the full pipeline DAG

**Expected runtime:** ~25-30 minutes end to end.

### Monitor Progress

**Airflow UI** (shows task status, logs, DAG graph):
```
http://8.229.177.202:8080
Login: admin / admin123
```

**GCP Logs Explorer** (shows Dataproc job output):
```
https://console.cloud.google.com/logs/query?project=msba405-nyc-mobility
```

### What Happens Automatically

Once triggered, the pipeline runs all 6 steps without any manual intervention. If any step fails, the rollback task automatically fires and:
- Deletes all processed parquets from `gs://msba405-nyc-mobility-data/processed/`
- Deletes all output plots/tables from `gs://msba405-nyc-mobility-data/output/`
- Truncates all 4 Snowflake tables back to empty

This guarantees atomicity — the pipeline either completes fully or leaves the system in a clean empty state. There is no partial state possible.

### Infrastructure Status

The following infrastructure is live and will remain up through the grading period:
- GCE VM `airflow-vm` (static IP: 8.229.177.202)
- GCS bucket with all raw data pre-loaded
- Dataproc cluster `nyc-mobility-cluster`
- Snowflake account with all tables and views

**You do not need to provision anything.** Just run the command above.

[🔝](#table-of-contents)

---

## File Descriptions

### [`dags/nyc_mobility_pipeline.py`](dags/nyc_mobility_pipeline.py) — Airflow DAG

The orchestration file that defines the full pipeline as a directed acyclic graph. Contains:
- `make_pyspark_job(script_path)` — helper that constructs the Dataproc job specification for each PySpark script
- `rollback()` — Python function that deletes GCS processed data and truncates Snowflake tables on any failure
- `load_snowflake()` — Python function that connects to Snowflake via snowsql and runs COPY INTO for all 4 tables
- Task dependency chain: `etl >> build_fact >> viz >> extended >> viz2 >> snowflake`
- Rollback task with `TriggerRule.ONE_FAILED` — fires if any upstream task fails

---

### [`scripts/test_dataproc.py`](scripts/test_dataproc.py) — ETL Pipeline (Steps 1-4 of data processing)

The heaviest script in the pipeline. Runs on Dataproc and processes all raw data into clean aggregated parquets.

**Step 1 — MTA Station-to-Zone Crosswalk:**
Downloads the NYC taxi zone shapefile from GCS to the cluster's local `/tmp`. Reads the full MTA CSV and deduplicates to get unique station coordinates. Uses GeoPandas `sjoin` with `predicate="within"` to spatially match each subway station (lat/lng point) to the taxi zone polygon it falls inside. This crosswalk table maps `station_complex_id` to `LocationID` — enabling subway ridership to be joined to ride-hail data by zone.

**Step 2 — HVFHV Processing (month by month):**
Processes 16 monthly TLC parquet files (Jan-Aug 2024, Jan-Aug 2025 — capped at August both years for seasonal comparability). For each month:
- Adds `cbd_congestion_fee = null` for 2024 files (column didn't exist before pricing)
- Selects only the 10 needed columns (reduces shuffle overhead)
- Derives temporal columns: `date`, `hour`, `month`, `year`, `day_of_week`
- Assigns `pre_post_flag`: `post` if pickup >= Jan 5 2025, `pre` otherwise
- Assigns `is_rush_hour`: hours 7-9 and 17-19 on weekdays only (day_of_week not 1=Sun or 7=Sat)
- Assigns `in_crz`: `True` if pickup OR dropoff location is in the 68-zone CRZ list
- Aggregates from individual trip rows to hourly zone summaries: trip count, avg fare, avg driver pay, avg trip miles, avg trip time, avg congestion surcharge, avg CBD fee, uber trip count (HV0003), lyft trip count (HV0005)
- Writes each month's result to a separate GCS parquet, then unions all 16 into `hvfhv_agg_full`

**Step 3 — MTA Processing:**
Reads MTA subway hourly ridership CSVs for 2024 and 2025. Filters to subway mode only. Caps 2024 at August for seasonal comparability. Joins to the crosswalk from Step 1 to assign a `LocationID` to each station. Aggregates to hourly zone totals: `subway_ridership`, `subway_transfers`, `station_count`. Writes `mta_agg_full`.

**Step 4 — NOAA Weather Processing:**
Downloads 6 weather CSV files (JFK, LGA, Central Park × 2 years) from GCS. Caps both years at August. Parses precipitation (treating trace "T" as 0.001 inches), temperature, and wind speed. Averages across all three stations per hour to produce a single NYC-wide hourly weather signal. Derives boolean flags: `is_rainy` (precip > 0.1"), `is_snowy` (temp < 32°F), `is_hot` (temp > 85°F). Renames date/hour columns to `noaa_date`/`noaa_hour` before writing to avoid join key collision downstream. Writes `noaa_clean`.

**Known limitations documented in code:**
- `in_crz` uses pickup OR dropoff — a trip starting in Brooklyn but ending in CRZ is classified as `in_crz=True` even though pickup is outside. This may inflate CRZ trip counts relative to a pickup-only definition.
- MTA crosswalk is built from the full 2024 MTA file — all unique stations are captured but coverage is limited to zones with subway stations (primarily Manhattan).

---

### [`scripts/build_fact.py`](scripts/build_fact.py) — Fact Table Builder

Reads the three processed parquets and joins them into the central analytical table.

**Join 1 — HVFHV to MTA:**
Left join on `PULocationID = mta_LocationID AND date = mta_date AND hour = mta_hour AND year = mta_year AND month = mta_month`. Uses explicit column references to avoid ambiguity. MTA columns are pre-renamed with `mta_` prefix before joining. After join, drops the MTA key columns. Result: ~4.7M rows with ride-hail and subway data merged per zone-hour.

**Join 2 — Result to NOAA:**
Left join on `date = noaa_date AND hour = noaa_hour`. All zones and hours get the same city-wide weather reading for that hour. Drops `noaa_date` and `noaa_hour` after join.

**Derived metrics computed after joins:**
- `modal_shift_index` = `subway_ridership / trip_count` (only where both > 0). Measures subway riders per ride-hail trip per zone-hour.
- `mobility_gap_flag` = `True` where `in_crz=True AND trip_count IS NOT NULL AND subway_ridership IS NULL`. Flags CRZ zones with ride-hail activity but no subway coverage.
- `platform_take_rate` = `(avg_fare - avg_driver_pay) / avg_fare * 100`. Platform revenue share as a percentage of total fare.
- `demand_elasticity` = `trip_count / avg_cbd_congestion_fee`. Only computed post-pricing where fee > 0.

**Why left joins:** Using inner joins would drop all non-Manhattan zones (no subway) and all hours with no NOAA reading (~20%). Left joins preserve all ride-hail records while leaving subway and weather columns null where data is unavailable.

**Output:** `fact_hourly_mobility` — 4,692,159 rows, 33 columns. Written to GCS as Snappy-compressed Parquet.

---

### [`scripts/viz_dataproc.py`](scripts/viz_dataproc.py) — Descriptive Visualizations (8 plots)

Reads `fact_hourly_mobility` from GCS and produces 8 exploratory plots saved back to GCS output folder. Uses matplotlib with a consistent style palette. All plots use GCS paths for both reading and writing via `gsutil cp`.

- **Plot 01:** Monthly trip volume — CRZ vs non-CRZ line chart with Jan 5 reference line
- **Plot 02:** CRZ zone % change — horizontal bar chart, each zone showing trip change pre vs post
- **Plot 03:** Modal shift index over time — line chart showing subway/ride-hail ratio monthly
- **Plot 04:** Weather effect — bar chart comparing dry vs rainy days, pre vs post
- **Plot 05:** Avg fare pre vs post by borough — grouped bar chart
- **Plot 06:** Subway ridership in CRZ zones — monthly line chart
- **Plot 07:** Rush hour vs off-peak — grouped bar comparing both periods
- **Plot 08:** Mobility gap — lollipop chart of top 20 zones with highest gap score

---

### [`scripts/test2_dataproc.py`](scripts/test2_dataproc.py) — Extended Statistical Analysis (6 analyses)

Reads `fact_hourly_mobility` and `hvfhv_agg_full` from GCS. Runs six statistical analyses using pandas + statsmodels on `.toPandas()` aggregations.

**Analysis 1 — Difference-in-Differences:**
Groups fact table to zone-month level. Adds `post` (year=2025), `treated` (in_crz), `log_trips` (log1p transform for percentage interpretation), `month_fe` and `zone_fe` fixed effects. Runs weighted WLS regression: `log_trips ~ post + post:treated + C(month_fe) + C(zone_fe)`, weighted by trip count, with clustered standard errors at the zone level. The `post:treated` interaction term is the DiD estimator — the differential change in CRZ zones relative to non-CRZ zones after pricing. Uses `np.expm1(coef) * 100` to convert log-scale coefficient to percentage effect.

**Analysis 2 — Platform Asymmetry:**
Aggregates `hvfhv_agg_full` by month and pre_post_flag for CRZ zones. Computes Uber and Lyft market shares from raw trip counts. Plots monthly share trends with Jan 5 reference line and pre/post take rate comparison.

**Analysis 3 — Fare Passthrough:**
Computes pre vs post average fares for CRZ zones. Calculates passthrough rate as `(post_fare - pre_fare) / 1.50 * 100`. Note: this is a naive estimate — a more rigorous cross-sectional estimate is in `snowflake/passthrough_analysis.sql`. The pie chart panel has been replaced with a methodology note explaining this limitation.

**Analysis 4 — Spatial Spillover:**
Downloads taxi zone shapefile to cluster. Reprojects to EPSG:32618 (meters). Computes distance from each non-CRZ zone centroid to the CRZ boundary polygon. Bins zones into distance bands: 0-500m, 500m-1km, 1-2km, 2-5km, >5km. Joins distance bands to fact table and computes average trip count change by band. The 500m-1km band showing the highest positive change is the displacement effect.

**Analysis 5 — Weather Interaction:**
Filters to CRZ zones with non-null precipitation. Runs OLS: `log_trips ~ post + rainy + post:rainy + rush + temp`. The `post:rainy` interaction tests whether rainy days amplified or dampened the pricing effect. HC3 robust standard errors.

**Analysis 6 — Persistence / Modal Shift Adoption:**
Fits logarithmic and square-root curves to the post-pricing monthly MSI values. Extrapolates forward 18 months. Identifies the plateau month where marginal MSI gain per month falls below 0.01.

---

### [`scripts/viz2_dataproc.py`](scripts/viz2_dataproc.py) — Extended Analysis Visualizations (fixed plots 3, 4, 5)

Produces corrected versions of scatter, small multiples, and diverging bar charts that were updated after the initial viz run to fix outlier handling, normalization, and panel layout.

- **Plot 03 fixed:** Scatter of ride-hail % change vs subway % change per CRZ zone, bubble size = pre-pricing trip volume. Quadrant labels show modal shift vs mobility desert zones.
- **Plot 04 fixed:** 4-panel small multiples — overall hourly profile, rush vs off-peak, weekday vs weekend, hourly difference curve (post − pre).
- **Plot 05 fixed:** Diverging bar with outlier capping at +20% and footnote explaining capped zones.

---

### [`scripts/build_fact.py`](scripts/build_fact.py) — (also documented above, standalone version)

This is also the standalone fact table builder used when running `build_fact.py` as a separate Dataproc job in the Airflow DAG. It reads the three processed parquets from GCS (not local) and writes `fact_hourly_mobility` back to GCS.

---

### [`scripts/verify.py`](scripts/verify.py) — Snowflake Health Check Runner

Utility script for running data quality checks against Snowflake after pipeline completion. Connects using snowsql and runs the 13 verification queries from `snowflake/health_check.sql`.

---

### [`scripts/install_deps.sh`](scripts/install_deps.sh) — Dataproc Initialization Script

Bash script run on every Dataproc cluster node at startup. Installs Python dependencies not available in the default Dataproc image: geopandas, shapely, pyproj, statsmodels, scipy, seaborn. Uses `pip install --break-system-packages` because Dataproc uses a system Python.

---

### [`snowflake/setup.sql`](snowflake/setup.sql) — One-Time Snowflake Account Setup

Run once to initialize the Snowflake environment:
- Creates database `nyc_mobility` and schema `analytics`
- Creates warehouse `COMPUTE_WH` (X-Small, auto-suspend 60s, auto-resume)
- Creates GCS storage integration `gcs_int` — after running, retrieve the service account email via `DESC INTEGRATION gcs_int` and grant it Storage Object Admin on the GCS bucket in GCP IAM
- Creates users `forum_sanjanwala` and `shreyans_satpathy` with SELECT on all tables/views
- Grants usage on warehouse, database, schema

---

### [`snowflake/schema.sql`](snowflake/schema.sql) — Table Definitions and Data Loading

Defines all 5 Snowflake tables and loads data from GCS:
- File format: `parquet_format` (Snappy compressed)
- Stage: `gcs_stage` pointing to `gs://msba405-nyc-mobility-data/processed/`
- Stage: `gcs_stage_lookup` pointing to `gs://msba405-nyc-mobility-data/raw/lookup/`
- Tables: `fact_hourly_mobility` (4,692,159 rows), `hvfhv_agg_full` (4,692,159 rows), `mta_agg_full` (1,764,699 rows), `noaa_clean` (11,544 rows), `dim_zone` (265 rows)
- `COPY INTO` statements with `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` and Snappy pattern matching

---

### [`snowflake/views.sql`](snowflake/views.sql) — Tableau-Facing Analytical Views

7 pre-aggregated views that Tableau connects to directly. All heavy computation is done at view definition time so dashboard interactions are instant.

| View | Purpose | Key columns |
|---|---|---|
| `vw_trip_volume` | City-wide trip volume pre vs post | date, hour, pre_post_flag, in_crz, total_trips |
| `vw_borough_summary` | Borough-level breakdown | date, hour, pre_post_flag, in_crz, Borough, total_trips, avg_fare, avg_msi |
| `vw_platform_share` | Uber vs Lyft market share | date, pre_post_flag, in_crz, total_uber, total_lyft, uber_share_pct |
| `vw_fare_analysis` | Fare breakdown by hour and distance | pre_post_flag, in_crz, hour, trip_miles_bucket, avg_fare, avg_base_fare_excl_fee, avg_fee |
| `vw_hourly_heatmap` | Hour × day demand heatmap | hour, day_of_week, pre_post_flag, in_crz, avg_trips, avg_msi |
| `vw_zone_detail` | Zone-level spatial detail | PULocationID, Borough, Zone, pre_post_flag, in_crz, total_trips, avg_msi |
| `vw_passthrough_analysis` | Cross-sectional fare passthrough | in_crz, hour, trip_miles_bucket, avg_base_fare_excl_fee, avg_fee_collected |

All fare views exclude rows where `avg_fare <= 0` (~26k rows with negative fares from TLC data quality issues). `vw_platform_share` uses `SUM(uber_trips) / NULLIF(SUM(uber_trips) + SUM(lyft_trips), 0)` — raw count ratio, not average of ratios.

---

### [`snowflake/health_check.sql`](snowflake/health_check.sql) — Data Quality Verification

13 queries to verify data integrity after every pipeline run. Checks: row counts, date range, year/month coverage (Jan-Aug only), CRZ flag distribution, rush hour flag correctness, Uber/Lyft share sanity, CBD fee values, null counts on all columns, dim_zone join integrity, hour range, trip count sanity, fare sanity, modal shift index sanity.

---

### [`snowflake/passthrough_analysis.sql`](snowflake/passthrough_analysis.sql) — Fare Passthrough Deep Dive

3 progressively rigorous queries for analyzing who absorbed the $1.50 fee:
- **Query 14:** Simple pre vs post base fare comparison by hour and distance
- **Query 15:** DiD-style passthrough — CRZ vs non-CRZ base fare differential post-pricing, controlling for inflation via non-CRZ as control group. Key metric: `differential_base_fare_change = crz_base_fare_change - noncrz_base_fare_change`
- **Query 16:** Consolidated single figure — weighted average passthrough rate, platform absorption distribution across 472 hour/distance buckets

---

### [`setup/gcp_setup.sh`](setup/gcp_setup.sh) — GCP Infrastructure Setup

Documents all infrastructure setup commands including GCS bucket creation, Dataproc cluster creation, Airflow VM provisioning, static IP assignment, and firewall rules. Credentials are redacted — contact team for Snowflake account details.

---

### [`data/sources.md`](data/sources.md) — Dataset Download Links

Direct links to all four raw datasets with download instructions, GCS folder structure, and file naming conventions.

---

### [`requirements.txt`](requirements.txt) — Python Dependencies

All Python packages required to run the PySpark scripts locally or on Dataproc.

---

### [`local_analyses/`](local_analyses/) — Development and Debugging Files

These files were used during local development and debugging before deploying to Dataproc. They use local file paths (`data/raw/`, `data/processed/`) instead of GCS paths, and represent earlier versions of the pipeline before all production fixes were applied. They are included per course requirements to show all code written.

- [`test.py`](local_analyses/test.py) — Original local pipeline (pre-fixes: HV0005=uber label was swapped, PRE_MONTHS=12, pickup-only in_crz, includes Step 5 fact build inline)
- [`test2.py`](local_analyses/test2.py) — Local extended analysis with local file paths
- [`viz.py`](local_analyses/viz.py) — Local descriptive visualization with local paths
- [`viz2.py`](local_analyses/viz2.py) — Local fixed visualization plots with local paths

**These files are not used in production.** The production versions are in [`scripts/`](scripts/).

[🔝](#table-of-contents)

---

## Airflow Orchestration — Deep Dive

### DAG Structure

```
etl_pipeline
     │
     ▼
build_fact_table
     │
     ▼
descriptive_viz
     │
     ▼
extended_analysis
     │
     ▼
extended_viz
     │
     ▼
load_snowflake
     │
     (any task fails)
     ▼
rollback  ←─── triggered by TriggerRule.ONE_FAILED
```

### How the Scheduler Works

The DAG has `schedule=None` — it never runs automatically. It only runs when manually triggered via `airflow dags trigger nyc_mobility_pipeline`. This means no backfill, no catch-up runs, no unexpected executions. Each trigger creates exactly one DAG run that executes all 6 tasks in sequence.

The Airflow scheduler (running as a daemon on the VM) monitors task states and submits each task to the SequentialExecutor once its upstream dependencies are complete. Since we use SequentialExecutor with SQLite (the default for single-node Airflow), tasks run one at a time — which is fine because each task is a remote Dataproc job, not a local process.

### Dataproc Task Execution

Tasks `etl_pipeline`, `build_fact_table`, `descriptive_viz`, `extended_analysis`, `extended_viz` all use `DataprocSubmitJobOperator`. Each operator:
1. Submits a PySpark job to the Dataproc cluster via the GCP API
2. Polls the Dataproc job status every 30 seconds
3. Streams logs to Airflow
4. Marks the task as SUCCESS or FAILED based on the Dataproc job exit code

The Airflow VM itself does not run the Spark code — it only submits and monitors. All computation happens on the Dataproc cluster nodes.

### Snowflake Load Task

The `load_snowflake` task uses `PythonOperator` — it runs a Python function directly on the Airflow VM. The function calls `snowsql` (installed at `~/bin/snowsql`) via `subprocess.run()` with the `-c nyc_mobility` connection profile (configured in `~/.snowsql/config`). It runs a single SQL string that truncates all 4 tables and then runs COPY INTO for each one sequentially. If snowsql returns a non-zero exit code, the function raises an exception and Airflow marks the task as FAILED.

### Atomicity and Rollback

The `rollback` task has `TriggerRule.ONE_FAILED` — it fires whenever any task in the DAG fails, regardless of the states of other tasks. When it fires:

1. `gsutil -m rm -rf gs://msba405-nyc-mobility-data/processed/` — deletes all processed parquets
2. `gsutil -m rm -rf gs://msba405-nyc-mobility-data/output/` — deletes all plots and CSVs
3. Runs TRUNCATE on all 4 Snowflake tables via snowsql

This guarantees that a failed pipeline run leaves the system in a clean empty state. The next trigger starts fresh with no stale data.

**What rollback does NOT touch:**
- `gs://msba405-nyc-mobility-data/raw/` — raw data is immutable, never modified
- Snowflake views, table schemas, and storage integration — structural objects are not affected

[🔝](#table-of-contents)

---

## Spark Transformations — Deep Dive

### CRZ Zone Definition

The CRZ (Central Revenue Zone) is defined as a hardcoded list of 68 taxi zone LocationIDs corresponding to Manhattan south of 60th Street, matching TLC's official published zone-to-CRZ mapping. A trip is flagged `in_crz=True` if its `PULocationID` OR `DOLocationID` appears in this list. This captures trips entering or exiting the CRZ from either end.

**Known limitation:** A trip starting in Brooklyn (pickup outside CRZ) with a dropoff in Midtown (inside CRZ) is classified `in_crz=True` even though the pickup is outside. This is consistent with how the fee is operationally applied — the fee triggers on CRZ entry/exit regardless of trip origin.

### Pre/Post Flag Assignment

```python
F.when(F.col("pickup_datetime") >= F.lit("2025-01-05"), "post").otherwise("pre")
```

Jan 5, 2025 is the exact policy start date. All trips from that datetime forward are `post`. Note: January 1-4, 2025 are classified as `pre` — these 4 days are included in the pre-period correctly.

### Rush Hour Definition

```python
F.col("hour").isin([7,8,9,17,18,19]) & ~F.col("day_of_week").isin([1, 7])
```

Rush hours are 7-9am and 5-7pm on weekdays only. `dayofweek()` in Spark returns 1=Sunday, 7=Saturday, so we exclude those. This corrects the naive hour-only definition that would incorrectly flag Saturday and Sunday morning as rush hour.

### Seasonality Control

Only January through August is processed for both 2024 and 2025:
```python
HVFHV_MONTHS = [(2024, m) for m in range(1, 9)] + [(2025, m) for m in range(1, 9)]
```

This ensures the pre and post comparison periods are calendrically identical — both cover the same 8 months of the year, eliminating seasonal confounding (e.g., holiday season December traffic would inflate the pre-period if 2024 ran through December).

### Uber/Lyft Identification

TLC HVFHV data identifies platforms via `hvfhs_license_num`:
- `HV0003` = Uber
- `HV0005` = Lyft

```python
F.sum((F.col("hvfhs_license_num") == "HV0003").cast(IntegerType())).alias("uber_trips"),
F.sum((F.col("hvfhs_license_num") == "HV0005").cast(IntegerType())).alias("lyft_trips")
```

This counts trips per platform by casting the boolean match to integer (0/1) and summing.

### Fact Table Join Strategy

The MTA join is the most complex:
```python
fact = hvfhv_f.join(mta_f, on=[
    hvfhv_f["PULocationID"] == mta_f["mta_LocationID"],
    hvfhv_f["date"]  == mta_f["mta_date"],
    hvfhv_f["hour"]  == mta_f["mta_hour"],
    hvfhv_f["year"]  == mta_f["mta_year"],
    hvfhv_f["month"] == mta_f["mta_month"],
], how="left")
```

Explicit column references are used throughout to prevent Spark's AnalysisException on ambiguous column names. MTA columns are pre-renamed with `mta_` prefix before joining. After the join, only the MTA-prefixed duplicates are dropped — the HVFHV versions of date/hour/year/month are preserved.

[🔝](#table-of-contents)

---

## Snowflake Schema

### Star Schema

```
fact_hourly_mobility (4,692,159 rows)
    ├── PULocationID → dim_zone.LocationID
    ├── date, hour, month, year, day_of_week
    ├── pre_post_flag ('pre' | 'post')
    ├── in_crz (BOOLEAN)
    ├── is_rush_hour (BOOLEAN)
    ├── trip_count, avg_fare, avg_driver_pay
    ├── avg_trip_miles, avg_trip_time_sec
    ├── avg_congestion_surcharge, avg_cbd_congestion_fee
    ├── uber_trips, lyft_trips
    ├── mta_zone, mta_borough, subway_ridership, subway_transfers, station_count
    ├── precip_in, temp_f, wind_speed_mph, is_rainy, is_snowy, is_hot
    ├── modal_shift_index, mobility_gap_flag
    ├── platform_take_rate, demand_elasticity
    └── [nulls: subway_ridership ~1.85M, temp_f/precip_in ~945K — expected, see limitations]

dim_zone (265 rows)
    ├── LocationID (PK)
    ├── Borough
    ├── Zone
    └── service_zone

Supporting tables (audit/reproducibility, not used in Tableau):
    hvfhv_agg_full  (4,692,159 rows) — ride-hail aggregation pre-join
    mta_agg_full    (1,764,699 rows) — subway ridership pre-join
    noaa_clean      (11,544 rows)    — hourly weather pre-join
```

### Null Explanation

- `subway_ridership` null (~1.85M rows): Only zones with MTA subway stations have ridership data. Non-Manhattan zones have no stations in the crosswalk — their subway fields are null by design.
- `temp_f` / `precip_in` null (~945K rows): NOAA data has gaps — approximately 20% of hours have no reading from any of the three weather stations.
- Both are expected and documented. All other columns have zero nulls.

[🔝](#table-of-contents)

---

## Tableau Dashboard

**Dashboard Link:** [PLACEHOLDER — link to be added upon Tableau Public publish]

Three dashboards:
1. **Demand Impact** — City-wide trip volume pre vs post, modal shift index over time
2. **Economic Impact** — Fare pass-through, Uber vs Lyft share, platform take rate
3. **Spatial Analysis** — Borough map, zone-level spillover

All dashboards use Snowflake extract (not live connection) for instant rendering.

[🔝](#table-of-contents)

---

## Data Sources

| Dataset | Source | Format | Date Range | Size |
|---|---|---|---|---|
| TLC HVFHV Trip Records | NYC TLC / AWS Open Data | Parquet | Jan 2024 – Aug 2025 | ~18GB |
| MTA Hourly Ridership | MTA Open Data Portal | CSV | Jan 2024 – Aug 2025 | ~500MB |
| NOAA Weather | NOAA ISD | CSV | Jan 2024 – Aug 2025 | ~50MB |
| NYC Taxi Zone Lookup | NYC TLC | CSV + Shapefile | Static | <5MB |

**Download links:** See [`data/sources.md`](data/sources.md)

[🔝](#table-of-contents)

---

## Known Limitations

1. **in_crz definition:** Using pickup OR dropoff may inflate CRZ trip counts. A pickup-only definition is more conservative but misses trips entering the CRZ from outside. The DiD result is sensitive to this choice (-50.2% vs -4.24%).

2. **Passthrough calculation:** The naive pre/post fare comparison in `test2_dataproc.py` picks up inflation and trip mix changes as passthrough. The rigorous cross-sectional estimate in `snowflake/passthrough_analysis.sql` uses non-CRZ zones as an inflation control group.

3. **Parallel trends assumption:** The DiD assumes CRZ and non-CRZ zones would have trended identically absent the policy. Unobserved factors (remote work concentration in Midtown, tourism shifts) could bias the estimate.

4. **MTA station coverage:** Only zones with subway stations have `subway_ridership` and `modal_shift_index` populated. Non-Manhattan zones have these fields null, limiting modal shift analysis to Manhattan-heavy results.

5. **Negative fares:** ~26,000 rows have `avg_fare < 0` from TLC data quality issues (refunds, cancellations). Excluded from all fare analysis views.

6. **Control group:** Non-CRZ zones include outer borough zones (Staten Island, Far Rockaway) that may be poor counterfactuals for Midtown Manhattan. Border zones would be a more defensible control group.

[🔝](#table-of-contents)

---

## Future Scope

1. **Pickup-only in_crz** — rerun with `PULocationID.isin(CRZ_ZONES)` only to produce a conservative DiD estimate
2. **Formal pre-trend test** — placebo DiD on 2024 data only with fake cutoff at May 2024
3. **Border zone control group** — restrict DiD control to zones adjacent to CRZ boundary
4. **Trip-level regression** — analyze raw trip-level data for passthrough, controlling for trip distance and time
5. **Staggered adoption design** — Callaway-Sant'Anna estimator if TLC releases zone-level fee start dates
6. **Prefect orchestration** — replace Airflow/SQLite with Prefect for more reliable scheduling
7. **Incremental pipeline** — monthly updates as new TLC data is released rather than full reprocessing

[🔝](#table-of-contents)
