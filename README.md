# MSBA 405 Final Project — Team 11
## NYC Congestion Pricing: Impact on Ride-Hail Demand

---

## Project Overview

This project analyzes the impact of New York City's congestion pricing policy (effective January 5, 2025) on ride-hail demand in the Central Revenue Zone (CRZ). A $1.50 surcharge was applied to all HVFHV (Uber/Lyft) trips entering or leaving the CRZ. We built a full end-to-end data pipeline to process, analyze, and visualize the effect of this policy across trip volume, fare passthrough, platform competition, modal shift, and spatial spillover.

### Key Findings
- **DiD Effect:** -8.4% trip reduction in CRZ post-pricing (p=0.333, not statistically significant)
- **Fare Passthrough:** 85.4% of the $1.50 fee passed to riders; platforms absorbed ~$0.22/trip
- **Platform Competition:** Uber gained ~4 percentage points of market share from Lyft post-pricing
- **Spatial Spillover:** Trip volume increased +5.5% at 500m–1km outside the CRZ boundary
- **Weather Interaction:** Not a significant moderator (p=0.439)

### Datasets
| Dataset | Source | Size | Date Range |
|---|---|---|---|
| TLC HVFHV Trip Records | NYC TLC / AWS | ~18GB | Jan 2024 – Aug 2025 |
| MTA Hourly Ridership | MTA Open Data | ~500MB | Jan 2024 – Aug 2025 |
| NOAA Weather | NOAA ISD | ~50MB | Jan 2024 – Aug 2025 |
| NYC Taxi Zone Lookup | NYC TLC | <1MB | Static |

See `data/sources.md` for direct download links.

---

## Pipeline Architecture
```
Raw Data (GCS)
     │
     ▼
Spark ETL — test_dataproc.py        (clean, normalize, aggregate HVFHV + MTA + NOAA)
     │
     ▼
Spark Fact Build — build_fact.py    (join all three datasets into fact_hourly_mobility)
     │
     ▼
Spark Viz — viz_dataproc.py         (8 descriptive visualizations)
     │
     ▼
Spark Analysis — test2_dataproc.py  (DiD, fare passthrough, spillover, weather, platform)
     │
     ▼
Spark Viz2 — viz2_dataproc.py       (extended analysis visualizations)
     │
     ▼
Snowflake Load — load_snowflake     (COPY INTO 4 tables via Airflow PythonOperator)
     │
     ▼
Tableau Dashboard (Tableau Public)
```

**Orchestration:** Apache Airflow 2.8.1 on a GCE VM (`airflow-vm`, us-west1-b)
**Compute:** GCP Dataproc cluster (`nyc-mobility-cluster`, us-west1-a, e2-standard-2 x3)
**Storage:** GCS bucket `msba405-nyc-mobility-data`
**Serving:** Snowflake (database: `nyc_mobility`, schema: `analytics`)
**Visualization:** Tableau Public

**Atomicity:** If any pipeline task fails, a rollback task automatically deletes all processed GCS output and truncates all Snowflake tables, ensuring no partial state persists.

---

## Running the Pipeline (On Our Infrastructure)

### Prerequisites
- `gcloud` CLI installed and authenticated
- Access to GCP project `msba405-nyc-mobility` (request access from team)

### Single Command
```bash
gcloud compute ssh kartikeya_mandhar511@airflow-vm \
  --zone=us-west1-b \
  --project=msba405-nyc-mobility \
  --command="source ~/airflow_env/bin/activate && airflow dags trigger nyc_mobility_pipeline"
```

This SSH's into the Airflow VM and triggers the full pipeline DAG. Expected runtime: ~25 minutes.

### Monitor Progress
View live logs in GCP Logs Explorer:
```
https://console.cloud.google.com/logs/query?project=msba405-nyc-mobility
```
Or open the Airflow UI:
```
http://8.229.177.202:8080
```
Login: `admin` / `admin123`

### View Results
Tableau Public dashboard: `[LINK PENDING]`

---

## Replicating the Pipeline (From Scratch)

Follow these steps to run the pipeline on your own GCP and Snowflake accounts.

### Step 1 — Download Raw Data
See `data/sources.md` for direct download links for all four datasets.

### Step 2 — GCP Setup
Sign up at https://cloud.google.com. Create a new project. Install `gcloud` CLI.
Then run:
```bash
bash setup/gcp_setup.sh
```
This creates the GCS bucket, folder structure, uploads scripts, creates the Dataproc cluster and Airflow VM. Follow the commented instructions inside the script for VM setup and Airflow installation.

### Step 3 — Snowflake Setup
Sign up at https://signup.snowflake.com (free trial available).
Run the following SQL files in order in your Snowflake worksheet:
```
snowflake/setup.sql    ← one-time account setup, storage integration, warehouse
snowflake/schema.sql   ← table definitions and COPY INTO statements
snowflake/views.sql    ← Tableau-facing views
```
After running `setup.sql`, retrieve the GCS service account email:
```sql
DESC INTEGRATION gcs_int;
```
Grant that service account **Storage Object Admin** on your GCS bucket in GCP IAM.

### Step 4 — Configure Snowflake credentials on VM
SSH into your Airflow VM and configure `~/.snowsql/config`:
```
[connections.nyc_mobility]
accountname = <your_snowflake_account>
username = <your_username>
password = <your_password>
dbname = nyc_mobility
schemaname = analytics
warehousename = COMPUTE_WH
```

### Step 5 — Deploy DAG
```bash
gsutil cp dags/nyc_mobility_pipeline.py gs://<your-bucket>/scripts/
```
Copy `nyc_mobility_pipeline.py` to `~/airflow/dags/` on your VM.
Update the `PROJECT`, `BUCKET`, and `CLUSTER` variables at the top of the DAG to match your own GCP project.

### Step 6 — Trigger Pipeline
```bash
gcloud compute ssh <your-vm> \
  --zone=<your-zone> \
  --project=<your-project> \
  --command="source ~/airflow_env/bin/activate && airflow dags trigger nyc_mobility_pipeline"
```

---

## Snowflake Schema

### Star Schema
- **Fact table:** `fact_hourly_mobility` — 3,687,110 rows, one row per hour per pickup location
- **Dimension table:** `dim_zone` — 265 rows, NYC taxi zone metadata
- **Join:** `fact_hourly_mobility.PULocationID = dim_zone.LocationID`

### Supporting Tables (audit/reproducibility)
- `hvfhv_agg_full` — aggregated ride-hail data pre-join
- `mta_agg_full` — aggregated MTA subway ridership
- `noaa_clean` — cleaned hourly weather readings

### Tableau Views
| View | Purpose |
|---|---|
| `vw_trip_volume` | City-wide trip volume pre vs post |
| `vw_borough_summary` | Borough-level breakdown with MSI |
| `vw_platform_share` | Uber vs Lyft market share |
| `vw_fare_analysis` | Fare passthrough and platform take rate |
| `vw_hourly_heatmap` | Hour × day heatmap of trip demand |
| `vw_zone_detail` | Zone-level spatial detail |

---

## Repository Structure
```
team11/
├── README.md
├── requirements.txt
├── dags/
│   └── nyc_mobility_pipeline.py   ← Airflow DAG
├── scripts/
│   ├── test_dataproc.py           ← ETL: HVFHV, MTA, NOAA (Steps 1-4)
│   ├── build_fact.py              ← Fact table builder
│   ├── viz_dataproc.py            ← Descriptive visualizations
│   ├── test2_dataproc.py          ← Extended analysis
│   ├── viz2_dataproc.py           ← Extended analysis visualizations
│   ├── verify.py                  ← Snowflake health checks
│   └── install_deps.sh            ← Dataproc initialization script
├── snowflake/
│   ├── setup.sql                  ← One-time Snowflake account setup
│   ├── schema.sql                 ← Table definitions and COPY INTO
│   └── views.sql                  ← Tableau-facing views
├── data/
│   └── sources.md                 ← Dataset download links
└── setup/
    └── gcp_setup.sh               ← GCP one-time infrastructure setup
```

---

## Team

| Name | Student ID | Contribution |
|---|---|---|
| Kartikeya Mandhar | 906777288 | GCP infrastructure, Spark pipeline, Airflow orchestration, Snowflake loading |
| Pranav Piedy | 406777889 | Spark pipeline development |
| Forum Sanjanwala | 306775895 | Snowflake setup and schema design |
| Jacinta Escaffi | 206794130 | Tableau dashboard |
| Shreyans Satpathy | 306777776 | Extended statistical analysis |
