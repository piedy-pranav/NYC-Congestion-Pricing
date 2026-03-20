# MSBA 405 Final Project — Team 11
## NYC Congestion Pricing: Impact on Ride-Hail Demand

**Course:** MSBA 405 — Database Management | **UCLA Anderson School of Management**
**Team:** Kartikeya Mandhar · Pranav Piedy · Forum Sanjanwala · Jacinta Escaffi · Shreyans Satpathy

> For deep technical dives into pipeline design decisions, statistical methodology, and Spark transformation logic, see [TECHNICAL_NOTES.md](TECHNICAL_NOTES.md).

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Key Findings](#key-findings)
3. [Pipeline Architecture](#pipeline-architecture)
4. [How to Run the Pipeline](#how-to-run-the-pipeline)
   - [Prerequisites](#prerequisites)
   - [Option 1: SSH Trigger (Recommended)](#option-1-ssh-trigger-recommended)
   - [Option 2: Spark-Submit from Local Machine](#option-2-spark-submit-from-local-machine)
   - [Option 3: Full Local Run](#option-3-full-local-run)
5. [Repository Structure](#repository-structure)
6. [File Descriptions](#file-descriptions)
7. [Snowflake Schema](#snowflake-schema)
8. [Tableau Dashboard](#tableau-dashboard)
9. [Data Sources](#data-sources)
10. [Known Limitations](#known-limitations)
11. [Future Scope](#future-scope)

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

---

## Key Findings

| Analysis | Finding |
|---|---|
| **Demand Impact (DiD)** | -50.2% reduction in CRZ ride-hail demand (p<0.001, weighted WLS, zone FE, clustered SE). Conservative specification: -4.24% (p=0.64). True effect lies between these bounds. |
| **Fare Passthrough** | Platforms absorbed the majority of the $1.50 fee. Across 407 of 472 hour/distance buckets, CRZ riders bore zero additional base fare burden relative to non-CRZ riders. |
| **Modal Shift** | Modal Shift Index rose post-pricing in CRZ zones, peaking April–May 2025 before declining — short-term behavioral shift that faded by summer. |
| **Spatial Spillover** | Trip volume increased +5.5% in zones 500m–1km outside the CRZ boundary — trips displaced rather than eliminated. |
| **Platform Competition** | Lyft gained ~3–4 percentage points of market share from Uber post-pricing in CRZ zones. |
| **Weather Interaction** | Weather was not a significant moderator of the pricing effect (p=0.439). |

**Interpretation:** The $1.50 fee did not produce a clean reduction in CRZ demand. Platforms absorbed the fee to protect demand, trips displaced spatially rather than disappearing, and any modal shift to transit was short-lived. The policy generated MTA revenue but did not achieve its congestion reduction goal at the $1.50 price point.

---

## Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        RAW DATA (GCS)                           │
│  gs://msba405-nyc-mobility-data/raw/                            │
│  ├── hvfhv/     ~18GB TLC parquet files (16 months)             │
│  ├── mta/       MTA subway hourly ridership CSV                  │
│  ├── noaa/      Weather CSV (JFK, LGA, Central Park)            │
│  └── lookup/    NYC taxi zone shapefile + CSV                    │
└──────────────────────────┬──────────────────────────────────────┘
                           │ Airflow DAG triggers
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│              STEP 1: ETL — test_dataproc.py                     │
│  • MTA station→zone crosswalk (GeoPandas spatial join)          │
│  • 16 HVFHV parquet files → hourly zone aggregations           │
│  • MTA ridership → zone-hour aggregations                       │
│  • NOAA weather → hourly city-wide signal                       │
│  Output: hvfhv_agg_full, mta_agg_full, noaa_clean              │
└──────────────────────────┬──────────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│           STEP 2: FACT TABLE — build_fact.py                    │
│  • Joins 3 parquets into fact_hourly_mobility                   │
│  • Derives modal_shift_index, mobility_gap_flag,                │
│    platform_take_rate, demand_elasticity                        │
│  Output: fact_hourly_mobility — 4,692,159 rows                  │
└──────────────────────────┬──────────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│        STEP 3: DESCRIPTIVE VIZ — viz_dataproc.py               │
│  • 8 exploratory plots → GCS output folder                     │
└──────────────────────────┬──────────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│      STEP 4: EXTENDED ANALYSIS — test2_dataproc.py             │
│  • DiD, platform asymmetry, fare passthrough,                  │
│    spatial spillover, weather interaction, persistence          │
│  Output: CSV tables + 6 plots → GCS                            │
└──────────────────────────┬──────────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│          STEP 5: EXTENDED VIZ — viz2_dataproc.py               │
│  • Fixed scatter, small multiples, diverging bar                │
└──────────────────────────┬──────────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│         STEP 6: SNOWFLAKE LOAD — load_snowflake task           │
│  • TRUNCATE + COPY INTO all 4 tables from GCS stage            │
└──────────────────────────┬──────────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│              SNOWFLAKE — nyc_mobility.analytics                 │
│  4 base tables + 7 analytical views                            │
└──────────────────────────┬──────────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│              TABLEAU PUBLIC — Interactive Dashboard             │
└─────────────────────────────────────────────────────────────────┘
```

**Infrastructure:**

| Component | Details |
|---|---|
| Orchestration | Apache Airflow 2.8.1, GCE VM `airflow-vm`, e2-small, us-west1-b, static IP 8.229.177.202 |
| Compute | GCP Dataproc `nyc-mobility-cluster`, e2-standard-2 × 3 nodes, us-west1-a |
| Storage | GCS `gs://msba405-nyc-mobility-data` |
| Serving | Snowflake MTB23973, database `nyc_mobility`, schema `analytics` |
| Visualization | Tableau Public |

---

## How to Run the Pipeline

Three options are provided. **Option 1 (SSH) is recommended** — it requires the least setup and runs the complete pipeline including Snowflake load in a single command. Options 2 and 3 are alternatives for users who want job-level output visibility or local execution.

---

### Prerequisites

These steps are required regardless of which option you choose.

---

#### Step 1 — Install gcloud CLI

**macOS:**
```bash
brew install --cask google-cloud-sdk
```

**Linux:**
```bash
curl https://sdk.cloud.google.com | bash
exec -l $SHELL
```

**Windows:** Download installer from https://cloud.google.com/sdk/docs/install

Verify:
```bash
gcloud --version
```

---

#### Step 2 — Authenticate and configure gcloud

```bash
gcloud auth login
gcloud config set project msba405-nyc-mobility
```

Sign in with the Google account that has been added as Owner on the `msba405-nyc-mobility` GCP project. This grants access to the Airflow VM, Dataproc cluster, and GCS bucket.

Verify access:
```bash
gcloud storage ls gs://msba405-nyc-mobility-data/
```

You should see `raw/`, `processed/`, `scripts/`, `output/` listed.

---

#### Step 3 — Clone the repository

```bash
git clone https://github.com/Prof-Rosario-UCLA/team11.git
cd team11
```

All subsequent commands assume you are in the `team11/` root directory.

---

#### Step 4 — Snowflake credentials (required for Options 2 and 3 only)

Snowflake credentials have been shared with you privately. The account is `MTB23973.snowflakecomputing.com`. You do not need to create a new Snowflake account.

**Install snowsql:**

macOS:
```bash
brew install --cask snowflake-snowsql
echo 'export PATH="/Applications/SnowSQL.app/Contents/MacOS:$PATH"' >> ~/.zshrc
source ~/.zshrc
```

Linux:
```bash
curl -O https://sfc-repo.snowflakecomputing.com/snowsql/bootstrap/1.2/linux_x86_64/snowsql-1.2.32-linux_x86_64.bash
bash snowsql-1.2.32-linux_x86_64.bash
source ~/.profile
```

Verify:
```bash
snowsql --version
```

**Configure connection profile:**
```bash
mkdir -p ~/.snowsql
```

Open `~/.snowsql/config` in any text editor and add:
```
[connections.nyc_mobility]
accountname = MTB23973
username = YOUR_USERNAME
password = YOUR_PASSWORD
dbname = nyc_mobility
schemaname = analytics
warehousename = COMPUTE_WH
```

Replace `YOUR_USERNAME` and `YOUR_PASSWORD` with the credentials shared privately.

Test:
```bash
snowsql -c nyc_mobility -q "SELECT CURRENT_USER(), CURRENT_DATABASE();"
```

Expected output: your username and `nyc_mobility`.

---

### Option 1: SSH Trigger (Recommended)

**Requirements:** Prerequisites Steps 1–3 only. Snowflake is loaded automatically — no snowsql setup needed.

This option SSH's into the Airflow VM and triggers the full 6-step pipeline as a single DAG run. The SSH session closes immediately after triggering and the pipeline runs unattended on GCP.

**Run:**
```bash
gcloud compute ssh kartikeya_mandhar511@airflow-vm \
  --zone=us-west1-b \
  --project=msba405-nyc-mobility \
  --command="source ~/airflow_env/bin/activate && \
             airflow webserver -D && \
             airflow scheduler -D && \
             sleep 10 && \
             airflow dags trigger nyc_mobility_pipeline"
```

**What this does step by step:**
1. `gcloud compute ssh` — authenticates to the VM using your GCP credentials. No SSH key required.
2. `source ~/airflow_env/bin/activate` — activates the Python virtualenv where Airflow 2.8.1 is installed.
3. `airflow webserver -D` — starts the Airflow web UI as a background daemon on port 8080. If already running this is a no-op.
4. `airflow scheduler -D` — starts the Airflow task scheduler as a background daemon.
5. `sleep 10` — waits 10 seconds for the scheduler to initialize and register the DAG.
6. `airflow dags trigger nyc_mobility_pipeline` — creates a manual DAG run. The SSH session closes and the pipeline runs on GCP without your machine.

**Expected runtime:** 25–30 minutes.

**Monitor progress:**

Airflow UI — real-time task status, logs, DAG graph:
```
http://8.229.177.202:8080
Login: admin / admin123
```

Dataproc Jobs console — individual Spark job progress:
```
https://console.cloud.google.com/dataproc/jobs?project=msba405-nyc-mobility
```

GCP Logs Explorer — full Spark output:
```
https://console.cloud.google.com/logs/query?project=msba405-nyc-mobility
```

**Verify completion:**
```bash
snowsql -c nyc_mobility -q "
SELECT 'fact_hourly_mobility' AS tbl, COUNT(*) AS rows FROM nyc_mobility.analytics.fact_hourly_mobility
UNION ALL SELECT 'hvfhv_agg_full',   COUNT(*) FROM nyc_mobility.analytics.hvfhv_agg_full
UNION ALL SELECT 'mta_agg_full',     COUNT(*) FROM nyc_mobility.analytics.mta_agg_full
UNION ALL SELECT 'noaa_clean',       COUNT(*) FROM nyc_mobility.analytics.noaa_clean;"
```

Expected:
```
fact_hourly_mobility  4692159
hvfhv_agg_full        4692159
mta_agg_full          1764699
noaa_clean            11544
```

**What happens on failure:**

If any step fails, the `rollback` task fires automatically (`TriggerRule.ONE_FAILED`) and:
- Deletes `gs://msba405-nyc-mobility-data/processed/`
- Deletes `gs://msba405-nyc-mobility-data/output/`
- Truncates all 4 Snowflake tables to empty

Raw data in `gs://.../raw/` is never touched. Re-trigger the DAG to restart from scratch.

---

### Option 2: Spark-Submit from Local Machine

**Requirements:** Prerequisites Steps 1–4 (gcloud + snowsql configured).

This option submits each PySpark script directly to the Dataproc cluster from your local machine, bypassing Airflow. The scripts are already uploaded to GCS — no local Python environment required for the Spark jobs.

The Dataproc cluster `nyc-mobility-cluster` is already running. The `--properties` flags override Dataproc's default memory allocation to prevent OOM on the master node.

**Step 1 — Run all 5 Spark jobs:**

Paste the full chain. `&&` ensures each job only starts after the previous one completes successfully — if any job fails the chain stops:

```bash
gcloud dataproc jobs submit pyspark \
  gs://msba405-nyc-mobility-data/scripts/test_dataproc.py \
  --cluster=nyc-mobility-cluster \
  --region=us-west1 \
  --project=msba405-nyc-mobility \
  --properties="spark.executor.memory=4g,spark.driver.memory=4g,spark.executor.cores=2,spark.sql.shuffle.partitions=32" && \
gcloud dataproc jobs submit pyspark \
  gs://msba405-nyc-mobility-data/scripts/build_fact.py \
  --cluster=nyc-mobility-cluster \
  --region=us-west1 \
  --project=msba405-nyc-mobility \
  --properties="spark.executor.memory=4g,spark.driver.memory=4g,spark.executor.cores=2,spark.sql.shuffle.partitions=32" && \
gcloud dataproc jobs submit pyspark \
  gs://msba405-nyc-mobility-data/scripts/viz_dataproc.py \
  --cluster=nyc-mobility-cluster \
  --region=us-west1 \
  --project=msba405-nyc-mobility \
  --properties="spark.executor.memory=4g,spark.driver.memory=4g,spark.executor.cores=2,spark.sql.shuffle.partitions=32" && \
gcloud dataproc jobs submit pyspark \
  gs://msba405-nyc-mobility-data/scripts/test2_dataproc.py \
  --cluster=nyc-mobility-cluster \
  --region=us-west1 \
  --project=msba405-nyc-mobility \
  --properties="spark.executor.memory=4g,spark.driver.memory=4g,spark.executor.cores=2,spark.sql.shuffle.partitions=32" && \
gcloud dataproc jobs submit pyspark \
  gs://msba405-nyc-mobility-data/scripts/viz2_dataproc.py \
  --cluster=nyc-mobility-cluster \
  --region=us-west1 \
  --project=msba405-nyc-mobility \
  --properties="spark.executor.memory=4g,spark.driver.memory=4g,spark.executor.cores=2,spark.sql.shuffle.partitions=32"
```

Each job streams logs to your terminal. You will see Spark output and a `Job finished successfully` message before the next job starts. Total expected runtime: 25–30 minutes.

Monitor job status:
```
https://console.cloud.google.com/dataproc/jobs?project=msba405-nyc-mobility
```

**Step 2 — Load Snowflake:**

After all 5 jobs complete successfully:
```bash
snowsql -c nyc_mobility -f snowflake/setup.sql && \
snowsql -c nyc_mobility -f snowflake/schema.sql && \
snowsql -c nyc_mobility -f snowflake/views.sql
```

- `setup.sql` — creates database, schema, warehouse, GCS storage integration. Safe to re-run (`CREATE OR REPLACE`).
- `schema.sql` — creates all 4 tables and runs `COPY INTO` from `gs://.../processed/`.
- `views.sql` — creates all 7 analytical views used by Tableau.

**Step 3 — Verify:**
```bash
snowsql -c nyc_mobility -q "
SELECT 'fact_hourly_mobility' AS tbl, COUNT(*) AS rows FROM nyc_mobility.analytics.fact_hourly_mobility
UNION ALL SELECT 'hvfhv_agg_full',   COUNT(*) FROM nyc_mobility.analytics.hvfhv_agg_full
UNION ALL SELECT 'mta_agg_full',     COUNT(*) FROM nyc_mobility.analytics.mta_agg_full
UNION ALL SELECT 'noaa_clean',       COUNT(*) FROM nyc_mobility.analytics.noaa_clean;"
```

**Note on failure:** No automatic rollback in this option. If a Spark job fails, re-run from that step. If Snowflake ends up in a partial state, re-run the SSH trigger (Option 1) to restore production state.

---

### Option 3: Full Local Run

**Requirements:** Prerequisites Steps 1–4, plus the additional prerequisites below.

This option runs all Spark jobs locally on your machine using `SparkSession.master("local[*]")`. No Dataproc required. Processed data is uploaded to a separate GCS folder (`processed_local/`) and loaded into the same Snowflake tables.

**Expected runtime:** 1.5–3 hours depending on machine RAM.

---

#### Additional Prerequisites for Local Run

**Java 11 or 17** — required by Spark, most commonly missing:

macOS:
```bash
brew install openjdk@17
echo 'export JAVA_HOME="/opt/homebrew/opt/openjdk@17"' >> ~/.zshrc
source ~/.zshrc
```

Linux:
```bash
sudo apt install openjdk-17-jdk
```

Verify:
```bash
java -version
# Should show: openjdk version "17.x.x"
```

**Python dependencies:**
```bash
pip install -r requirements.txt
```

Installs: pyspark, geopandas, shapely, pyproj, statsmodels, scipy, pandas, numpy, matplotlib, seaborn.

**Raw data:**
```bash
# Download from GCS (recommended — ~18GB, fastest option)
gcloud storage cp -r gs://msba405-nyc-mobility-data/raw/ data/raw/

# Or download from public sources — see data/sources.md for direct URLs
```

Verify:
```bash
ls data/raw/hvfhv/
# Should list 16 parquet files: fhvhv_tripdata_2024-01.parquet ... fhvhv_tripdata_2025-08.parquet

ls data/raw/mta/
ls data/raw/noaa/
ls data/raw/lookup/
```

---

#### Running the Pipeline

```bash
chmod +x run_local.sh
./run_local.sh
```

**What `run_local.sh` does in sequence:**

| Step | Action | Output |
|---|---|---|
| Prerequisites | Checks Java, Python packages, snowsql, gcloud, raw data, scripts | Passes or exits with clear error message |
| Setup | Creates output directories | `data/processed_local/`, `data/output_local/plots/`, `data/output_local/tables/` |
| 1/6 | `local/test.py` — ETL | `data/processed_local/hvfhv_agg_full`, `mta_agg_full`, `noaa_clean` |
| 2/6 | `local/build_fact.py` — fact table | `data/processed_local/fact_hourly_mobility` |
| 3/6 | `local/viz.py` — 8 descriptive plots | `data/output_local/plots/01-08_*.png` |
| 4/6 | `local/test2.py` — 6 statistical analyses | `data/output_local/plots/09-14_*.png`, `data/output_local/tables/*.csv` |
| 5/6 | `local/viz2.py` — 3 extended plots | `data/output_local/plots/` |
| 6/6 | Upload to GCS | `gs://msba405-nyc-mobility-data/processed_local/` |
| 6/6 | `snowflake/setup.sql` | Snowflake database, schema, warehouse, storage integration |
| 6/6 | `snowflake/schema_local.sql` | Tables created and loaded from `processed_local/` GCS stage |
| 6/6 | `snowflake/views.sql` | 7 analytical views |

**On failure:** Script automatically deletes `data/processed_local/` and `data/output_local/` and exits with the failed step name. `data/raw/` is never touched. Re-run `./run_local.sh` to restart from scratch.

**Verify completion:**
```bash
snowsql -c nyc_mobility -q "
SELECT 'fact_hourly_mobility' AS tbl, COUNT(*) AS rows FROM nyc_mobility.analytics.fact_hourly_mobility
UNION ALL SELECT 'hvfhv_agg_full',   COUNT(*) FROM nyc_mobility.analytics.hvfhv_agg_full
UNION ALL SELECT 'mta_agg_full',     COUNT(*) FROM nyc_mobility.analytics.mta_agg_full
UNION ALL SELECT 'noaa_clean',       COUNT(*) FROM nyc_mobility.analytics.noaa_clean;"
```

**Note on local vs production scripts:** The `local/` scripts are logically identical to `scripts/` — same fixes, same parameters, same analytical results. Differences are only in file paths (`data/processed_local/` instead of GCS), `master("local[*]")`, and reduced shuffle partitions (16 vs 64). Do not use `local_analyses/` — those are pre-fix development files containing 4 known bugs. See [File Descriptions](#file-descriptions).

---

## Repository Structure

```
team11/
├── dags/
│   └── nyc_mobility_pipeline.py     ← Airflow DAG
├── scripts/                          ← Production PySpark (runs on Dataproc)
│   ├── test_dataproc.py
│   ├── build_fact.py
│   ├── viz_dataproc.py
│   ├── test2_dataproc.py
│   ├── viz2_dataproc.py
│   ├── verify.py
│   └── install_deps.sh
├── local/                            ← Local versions (same logic, local I/O)
│   ├── test.py
│   ├── build_fact.py
│   ├── viz.py
│   ├── test2.py
│   ├── viz2.py
│   └── verify.py
├── local_analyses/                   ← Original dev files (pre-fix, do not use)
│   ├── test.py
│   ├── test2.py
│   ├── viz.py
│   └── viz2.py
├── snowflake/
│   ├── setup.sql
│   ├── schema.sql
│   ├── schema_local.sql
│   ├── views.sql
│   ├── health_check.sql
│   └── passthrough_analysis.sql
├── setup/
│   └── gcp_setup.sh
├── data/
│   └── sources.md
├── run_local.sh
├── requirements.txt
├── README.md
└── TECHNICAL_NOTES.md
```

---

## File Descriptions

> For full technical detail on design decisions within each script, see [TECHNICAL_NOTES.md](TECHNICAL_NOTES.md).

**`dags/nyc_mobility_pipeline.py`** — Airflow DAG. 6-task pipeline, `schedule=None` (manual trigger only). Uses `DataprocSubmitJobOperator` for Spark tasks, `PythonOperator` for Snowflake load and rollback. Rollback fires on `TriggerRule.ONE_FAILED`.

**`scripts/test_dataproc.py`** — ETL pipeline. MTA crosswalk via GeoPandas spatial join. 16 HVFHV monthly parquets → hourly zone aggregations. MTA ridership processing. NOAA weather cleaning and averaging. Outputs `hvfhv_agg_full`, `mta_agg_full`, `noaa_clean` to GCS.

**`scripts/build_fact.py`** — Fact table builder. Joins 3 processed parquets into `fact_hourly_mobility` (4,692,159 rows). Derives `modal_shift_index`, `mobility_gap_flag`, `platform_take_rate`, `demand_elasticity`.

**`scripts/viz_dataproc.py`** — Generates 8 descriptive plots from fact table. Reads from and writes to GCS.

**`scripts/test2_dataproc.py`** — 6 statistical analyses: DiD (WLS, zone FE, clustered SE), platform asymmetry, fare passthrough, spatial spillover by distance band, weather interaction regression, adoption curve fitting.

**`scripts/viz2_dataproc.py`** — Corrected versions of scatter (Plot 03), small multiples (Plot 04), diverging bar (Plot 05).

**`scripts/verify.py`** — Runs 13 health check queries from `snowflake/health_check.sql` via snowsql.

**`scripts/install_deps.sh`** — Dataproc init script. Installs geopandas, shapely, pyproj, statsmodels, scipy, seaborn on all cluster nodes at startup.

**`local/`** — Local-path versions of the 5 production scripts. Identical logic. Differ only in file paths, `master("local[*]")`, and reduced shuffle partitions (16 vs 64). Used by `run_local.sh`.

**`local_analyses/`** — Original development files. Included per course requirements. **Do not use for reproducing results** — contains 4 known bugs: swapped Uber/Lyft license codes (`HV0005=uber` was incorrect), pickup-only `in_crz`, `PRE_MONTHS=12` (should be 8), no weekday filter on rush hour. The `local/` folder contains the corrected versions.

**`snowflake/setup.sql`** — One-time setup. Database, schema, warehouse (X-Small, auto-suspend 60s), GCS storage integration, user permissions. After running, retrieve the GCS service account email via `DESC INTEGRATION gcs_int` and grant it Storage Object Admin on the GCS bucket in GCP IAM.

**`snowflake/schema.sql`** — Creates 4 analytical tables and loads from `gs://.../processed/` via `@gcs_stage`. Used by Airflow and Option 2.

**`snowflake/schema_local.sql`** — Identical to `schema.sql` but loads from `gs://.../processed_local/` via `@gcs_stage_local`. Used by Option 3 to keep local output separate from production.

**`snowflake/views.sql`** — 7 pre-aggregated views used by Tableau. All views exclude `avg_fare <= 0` rows.

**`snowflake/health_check.sql`** — 13 data quality queries: row counts, date range, year/month coverage, CRZ flags, rush hour flags, Uber/Lyft sanity, CBD fee values, null counts, join integrity, fare sanity, modal shift sanity.

**`snowflake/passthrough_analysis.sql`** — 3 fare passthrough queries including a DiD-style cross-sectional estimate using non-CRZ zones as an inflation control group.

**`setup/gcp_setup.sh`** — All GCP infrastructure setup commands with flag-level rationale. Credentials redacted.

**`data/sources.md`** — Direct download links for all 4 datasets plus GCS upload commands and folder structure.

**`run_local.sh`** — Bash script for Option 3. Prerequisite checks, 5 Python scripts in sequence, GCS upload, Snowflake load. Atomic — rolls back on any failure.

**`requirements.txt`** — All Python dependencies for local execution.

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
    └── platform_take_rate, demand_elasticity

dim_zone (265 rows)
    └── LocationID, Borough, Zone, service_zone

Supporting tables (not used in Tableau — for reproducibility):
    hvfhv_agg_full  (4,692,159 rows)
    mta_agg_full    (1,764,699 rows)
    noaa_clean      (11,544 rows)
```

### Analytical Views

| View | Purpose |
|---|---|
| `vw_trip_volume` | City-wide trip volume pre vs post |
| `vw_borough_summary` | Borough-level breakdown with modal shift |
| `vw_platform_share` | Uber vs Lyft market share over time |
| `vw_fare_analysis` | Fare breakdown by hour and distance bucket |
| `vw_hourly_heatmap` | Hour × day demand heatmap |
| `vw_zone_detail` | Zone-level spatial detail |
| `vw_passthrough_analysis` | Cross-sectional fare passthrough |

### Expected Nulls

- `subway_ridership` null (~1.85M rows): Non-Manhattan zones have no subway stations — null by design, not a data error.
- `temp_f` / `precip_in` null (~945K rows): ~20% of hours have no NOAA reading from any station.
- All other columns: zero nulls.

---

## Tableau Dashboard

**[TABLEAU LINK — TO BE ADDED]**

Three dashboards connected via Snowflake extract (not live — instant rendering):
1. **Demand Impact** — Trip volume pre vs post, modal shift index over time
2. **Economic Impact** — Fare passthrough, platform take rate, Uber vs Lyft share
3. **Spatial Analysis** — Borough map, zone-level spillover, mobility gap

---

## Data Sources

Full download links and GCS upload instructions: `data/sources.md`

| Dataset | Source | Format | Size | Date Range |
|---|---|---|---|---|
| TLC HVFHV Trip Records | NYC TLC / AWS Open Data | Parquet | ~18GB | Jan 2024 – Aug 2025 |
| MTA Hourly Ridership | MTA Open Data Portal | CSV | ~500MB | Jan 2024 – Aug 2025 |
| NOAA Weather | NOAA ISD | CSV | ~50MB | Jan 2024 – Aug 2025 |
| NYC Taxi Zone Lookup | NYC TLC | CSV + Shapefile | <5MB | Static |

**Download from GCS (recommended — all data pre-staged):**
```bash
gcloud storage cp -r gs://msba405-nyc-mobility-data/raw/ data/raw/
```

**Or download from public sources** — see `data/sources.md` for direct URLs and file naming conventions.

---

## Known Limitations

1. **in_crz definition:** Pickup OR dropoff inflates CRZ trip counts. DiD result is sensitive to this choice (-50.2% vs -4.24%). See TECHNICAL_NOTES.md for full discussion.
2. **Passthrough calculation:** Naive pre/post fare comparison picks up inflation and trip mix changes. Rigorous estimate in `snowflake/passthrough_analysis.sql`.
3. **Parallel trends assumption:** DiD assumes CRZ and non-CRZ zones would have trended identically absent the policy.
4. **MTA station coverage:** Only Manhattan zones have `subway_ridership` populated — limits modal shift analysis geographically.
5. **Negative fares:** ~26,000 rows with `avg_fare < 0` from TLC data quality issues are excluded from all fare views.
6. **Control group:** Non-CRZ zones include outer borough zones that may be poor counterfactuals for Midtown Manhattan.

---

## Future Scope

1. Pickup-only `in_crz` rerun for conservative DiD bound
2. Formal pre-trend test — placebo DiD on 2024 data with fake May 2024 cutoff
3. Border zone control group — restrict DiD control to zones adjacent to CRZ
4. Trip-level regression for passthrough controlling for distance and time
5. Callaway-Sant'Anna staggered adoption estimator
6. Prefect orchestration replacing Airflow/SQLite
7. Incremental monthly pipeline as new TLC data is released