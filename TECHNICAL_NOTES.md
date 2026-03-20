# Technical Notes — NYC Congestion Pricing Pipeline
## MSBA 405 Team 11 | UCLA Anderson

> This document covers design decisions, methodology rationale, and implementation details for the pipeline. For how to run the pipeline, see [README.md](README.md).

---

## Table of Contents

1. [Airflow Orchestration Internals](#airflow-orchestration-internals)
2. [Spark ETL Design Decisions](#spark-etl-design-decisions)
3. [Fact Table Join Strategy](#fact-table-join-strategy)
4. [Statistical Analysis Methodology](#statistical-analysis-methodology)
5. [Spatial Spillover Calculation](#spatial-spillover-calculation)
6. [Snowflake Design](#snowflake-design)
7. [Known Data Quality Issues](#known-data-quality-issues)

---

## Airflow Orchestration Internals

### DAG Structure and Task Dependencies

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
rollback  ←─── TriggerRule.ONE_FAILED
```

Tasks are strictly sequential — no parallelism. This is by design: each task depends on the GCS output of the previous one. Parallelism at the Airflow level would provide no benefit and would complicate the rollback logic.

### Why SequentialExecutor

Airflow supports multiple executors: SequentialExecutor, LocalExecutor, CeleryExecutor, KubernetesExecutor. We use SequentialExecutor for the following reasons:

- **All tasks are remote:** Each task submits a job to Dataproc and polls for completion. The Airflow VM does not execute any Spark code locally. Parallelism at the Airflow level would not speed up pipeline execution.
- **SQLite is sufficient:** SequentialExecutor uses SQLite as its metadata database. LocalExecutor requires PostgreSQL. Adding PostgreSQL to an e2-small VM (2GB RAM) would push memory usage above safe limits with no benefit.
- **Simplicity:** SequentialExecutor requires zero additional configuration. CeleryExecutor requires Redis + additional worker VMs — entirely unnecessary overhead for a single-path sequential pipeline.

### Why schedule=None

The DAG has no schedule — it only runs when manually triggered via `airflow dags trigger`. This means:
- No backfill runs when the scheduler starts
- No catch-up if the scheduler was down
- No unexpected executions
- Each trigger creates exactly one DAG run

For a data pipeline that processes a fixed historical dataset (not a streaming or incremental load), scheduled execution adds no value and introduces risk of unintended runs consuming GCP credits.

### How DataprocSubmitJobOperator Works

Tasks `etl_pipeline`, `build_fact_table`, `descriptive_viz`, `extended_analysis`, `extended_viz` all use `DataprocSubmitJobOperator`. Each operator:

1. Calls the Dataproc Jobs API to submit a PySpark job pointing to the GCS script URI
2. Polls job status via the Dataproc API every 30 seconds
3. Streams job logs to Airflow's task log viewer
4. Marks the task SUCCESS or FAILED based on the Dataproc job exit code

The Airflow VM (`airflow-vm`) never runs any Spark code. It only submits API calls and monitors. All computation runs on the Dataproc cluster nodes.

### Snowflake Load Task

`load_snowflake` uses `PythonOperator` — it runs a Python function directly on the Airflow VM. The function calls `snowsql` via `subprocess.run()` with a single SQL string that truncates all 4 tables and runs COPY INTO for each. If snowsql returns non-zero exit code, the function raises an exception and Airflow marks the task FAILED.

The snowsql binary is at `~/bin/snowsql` (absolute path in the DAG). The Airflow VM's virtualenv does not have `~/bin` in its PATH, so the bare `snowsql` command would not be found — the absolute path is required.

### Rollback Mechanism

`TriggerRule.ONE_FAILED` causes the rollback task to fire whenever any upstream task in the DAG fails, regardless of the states of other tasks. The rollback task:

1. `gsutil -m rm -rf gs://msba405-nyc-mobility-data/processed/` — deletes all processed parquets (the `-m` flag enables parallel deletion)
2. `gsutil -m rm -rf gs://msba405-nyc-mobility-data/output/` — deletes all output plots and CSVs
3. Runs TRUNCATE on all 4 Snowflake tables via snowsql

**What rollback does NOT touch:**
- `gs://msba405-nyc-mobility-data/raw/` — raw data is write-protected by convention, never modified
- Snowflake table schemas, views, storage integration — structural objects are unaffected
- GCS scripts folder — pipeline scripts are never deleted

**Atomicity guarantee:** After rollback, the system is in a clean empty state identical to its state before the pipeline was triggered. The next trigger starts fresh with no stale intermediate data.

### Airflow VM Configuration

The VM (`airflow-vm`) is an e2-small (2 vCPU, 2GB RAM) running Debian 11. Airflow 2.8.1 is installed in a Python virtualenv at `~/airflow_env`. The virtualenv uses Python 3.9.2 (system Python on Debian 11).

Key configuration choices:
- **e2-small over e2-micro:** e2-micro has 1GB RAM which is insufficient for Airflow's webserver + scheduler + SQLite running concurrently. e2-small's 2GB handles all three with ~500MB headroom.
- **flask-session==0.5.0 pinned:** Airflow 2.8.1 has a known incompatibility with newer flask-session versions that causes the webserver to crash on startup. Pinning to 0.5.0 resolves this.
- **Static IP (8.229.177.202):** GCE VMs get a new external IP on each start by default. A reserved static IP ensures the Airflow UI URL never changes.

---

## Spark ETL Design Decisions

### CRZ Zone Definition

The CRZ (Central Revenue Zone) is defined as a hardcoded list of 68 taxi zone `LocationID` values corresponding to Manhattan south of 60th Street. This list matches TLC's official published zone-to-CRZ mapping.

A trip is flagged `in_crz=True` if its `PULocationID` OR `DOLocationID` appears in the CRZ list:

```python
F.col("PULocationID").isin(CRZ_ZONES) | F.col("DOLocationID").isin(CRZ_ZONES)
```

**Why OR instead of AND:** The $1.50 fee is charged when a trip enters or exits the CRZ — the fee triggers on any trip that touches the zone from either end. Using AND (both pickup AND dropoff in CRZ) would miss trips entering the zone from outside Brooklyn or Queens, which is the majority of the policy's economic impact.

**Known limitation:** A trip starting in Brooklyn (pickup outside CRZ) and ending in Midtown (dropoff inside CRZ) is classified `in_crz=True` even though the rider's origin is outside. This inflates CRZ trip counts relative to a pickup-only definition. The DiD result is sensitive to this choice — the conservative pickup-only estimate (-4.24%, p=0.64) vs the pickup-or-dropoff estimate (-50.2%, p<0.001) spans a wide range because many trips touch the CRZ only at the dropoff end.

### Pre/Post Flag Assignment

```python
F.when(F.col("pickup_datetime") >= F.lit("2025-01-05"), "post").otherwise("pre")
```

January 5, 2025 is the exact policy implementation date. All trips from that datetime forward are `post`. Note: January 1–4, 2025 are correctly classified as `pre` — these 4 days are included in the pre-period and not excluded, because the policy had not yet taken effect.

### Rush Hour Definition

```python
F.col("hour").isin([7, 8, 9, 17, 18, 19]) & ~F.col("day_of_week").isin([1, 7])
```

Rush hours are 7–9am and 5–7pm on weekdays only. `dayofweek()` in Spark returns 1=Sunday and 7=Saturday — both are excluded via the negation.

**Why weekdays only:** Saturday and Sunday mornings (7–9am) have trip patterns driven by leisure and tourism, not commuting. Including weekends in the rush hour flag would conflate two fundamentally different demand drivers and reduce the flag's analytical value. The policy's commuter impact is best measured on weekdays.

### Seasonality Control

Only January through August is processed for both 2024 and 2025:

```python
HVFHV_MONTHS = [(2024, m) for m in range(1, 9)] + [(2025, m) for m in range(1, 9)]
```

**Why cap at August:** The policy started January 5, 2025. Data through August 2025 gives 8 post-pricing months. To ensure the pre-period covers the same 8 calendar months (Jan–Aug 2024), we cap 2024 at August as well. Without this cap, the pre-period would cover 12 months (Jan–Dec 2024) and the comparison would confound seasonal variation — December holiday traffic in 2024 would inflate the pre-period relative to the post-period.

**What this excludes:** September–December 2024 (4 months) are downloaded to GCS but not processed. This data is available for future analysis.

### Uber/Lyft Identification

TLC HVFHV data identifies platforms via `hvfhs_license_num`:
- `HV0003` = Uber
- `HV0005` = Lyft

```python
F.sum((F.col("hvfhs_license_num") == "HV0003").cast(IntegerType())).alias("uber_trips"),
F.sum((F.col("hvfhs_license_num") == "HV0005").cast(IntegerType())).alias("lyft_trips")
```

**Note on original development files:** The `local_analyses/` scripts have these codes swapped (`HV0005=uber`, `HV0003=lyft`). This is one of the 4 known bugs in those files. The production scripts in `scripts/` and the corrected local scripts in `local/` use the correct mapping per the TLC data dictionary.

### MTA Station-to-Zone Crosswalk

The crosswalk maps each MTA subway station (`station_complex_id`) to a TLC taxi zone (`LocationID`) by spatial join.

**Process:**
1. Download the NYC taxi zone shapefile from GCS to the Dataproc master node's `/tmp` directory
2. Read the full MTA 2024 CSV and deduplicate to unique stations by `station_complex_id`
3. Create a GeoPandas GeoDataFrame from station lat/lng coordinates
4. Reproject both layers to EPSG:4326 (WGS84)
5. Run `gpd.sjoin(stations_gdf, zones_gdf, predicate="within")` — assigns each station point to the polygon it falls inside
6. Convert result to a Spark DataFrame broadcast variable

**Why full file instead of a sample:** Early development versions used `nrows=500000` to sample the MTA file for station deduplication. This missed stations that appeared only later in the file. The production version reads all rows and deduplicates — the full file has ~500MB but the deduplicated station set is only ~500 rows, so memory is not a concern.

**Coverage limitation:** The crosswalk only assigns stations to zones where the point falls strictly within the polygon boundary. Stations near zone boundaries may fall outside all polygons (within returns no match). This results in some stations having null `LocationID` in the crosswalk, which are then dropped by the `.filter(F.col("xwalk_LocationID").isNotNull())` step. Coverage is predominantly Manhattan — outer borough subway coverage is sparse in the TLC zone system.

---

## Fact Table Join Strategy

### Join 1: HVFHV to MTA

```python
fact = hvfhv_f.join(mta_f, on=[
    hvfhv_f["PULocationID"] == mta_f["mta_LocationID"],
    hvfhv_f["date"]  == mta_f["mta_date"],
    hvfhv_f["hour"]  == mta_f["mta_hour"],
    hvfhv_f["year"]  == mta_f["mta_year"],
    hvfhv_f["month"] == mta_f["mta_month"],
], how="left")
```

**Why explicit column references:** Spark raises `AnalysisException: Ambiguous reference to fields date, hour, year, month` when the same column name exists in both DataFrames and a join condition uses the unqualified name. Explicit DataFrame-prefixed references (`hvfhv_f["date"]` vs `mta_f["mta_date"]`) resolve all ambiguity.

**Why MTA columns are pre-renamed with `mta_` prefix:** Without the prefix, after the join both DataFrames contribute a `date`, `hour`, `year`, `month` column. Even with explicit join conditions, Spark keeps both copies and the resulting DataFrame has duplicate column names, causing downstream AnalysisException. Pre-renaming MTA columns before joining (`withColumnRenamed("date", "mta_date")` etc.) eliminates duplicates at the source.

**Why left join:** Using inner join would drop all non-Manhattan zones (no subway station crosswalk match) and all hours where MTA has no ridership record. A left join preserves all 4.7M ride-hail records with `null` subway fields where MTA data is unavailable — which is the correct representation of reality.

### Join 2: Result to NOAA

```python
fact = fact.join(noaa_f, on=[
    fact["date"] == noaa_f["noaa_date"],
    fact["hour"] == noaa_f["noaa_hour"],
], how="left")
```

NOAA data is a single city-wide hourly weather signal (averaged across JFK, LGA, Central Park). Every ride-hail record in the same hour gets the same weather reading, regardless of zone. Left join preserves records for hours with no NOAA reading (~20% of hours).

**Why average across 3 stations:** Individual station readings have gaps and localized anomalies. Averaging across 3 geographically distributed stations produces a more robust city-wide signal. Central Park represents Manhattan conditions, LGA represents Queens/Brooklyn, JFK represents the outer zone.

### Derived Metrics

**`modal_shift_index`** = `subway_ridership / trip_count` — only computed where both values are > 0. Measures subway riders per ride-hail trip per zone-hour. A rising index post-pricing indicates riders shifting to subway. Null where either measure is unavailable (non-Manhattan zones, hours with no ridership data).

**`mobility_gap_flag`** = True where `in_crz=True AND trip_count IS NOT NULL AND subway_ridership IS NULL`. Identifies CRZ zone-hours where ride-hail activity exists but no subway alternative is available — potential equity concern.

**`platform_take_rate`** = `(avg_fare - avg_driver_pay) / avg_fare * 100`. Platform revenue as a percentage of total fare. Only computed where `avg_fare > 0` to avoid division errors.

**`demand_elasticity`** = `trip_count / avg_cbd_congestion_fee`. Only computed post-pricing where fee > 0. Measures trips per dollar of congestion fee — a proxy for elasticity, not a formal econometric elasticity estimate.

---

## Statistical Analysis Methodology

### Difference-in-Differences Specification

**Final specification (production):**

```python
model = smf.wls(
    "log_trips ~ post + post:treated + C(month_fe) + C(zone_fe)",
    data=did_raw,
    weights=did_raw["trips"]
).fit(cov_type='cluster', cov_kwds={'groups': did_raw['PULocationID']})
```

**Why log transform:** `log_trips = log1p(trips)` linearizes the relationship and allows the `post:treated` coefficient to be interpreted as a percentage effect via `np.expm1(coef) * 100`. Untransformed trip counts have a right-skewed distribution where high-volume zones would dominate the regression.

**Why WLS over OLS:** Weighting by `trip_count` gives higher-volume zones proportionally more influence on the estimate. A zone with 1 trip per month and a zone with 10,000 trips per month should not have equal weight — the high-volume zone is more representative of the policy's actual economic impact. Unweighted OLS would give the same coefficient estimate but it would be driven by many small low-volume zones in the outer boroughs.

**Why zone fixed effects (`C(zone_fe)`):** Zone fixed effects absorb all time-invariant differences between zones — baseline demand levels, demographics, income, distance from transit. Without zone FE, the estimate would conflate pre-existing differences between CRZ and non-CRZ zones with the policy effect.

**Why month fixed effects (`C(month_fe)`):** Month fixed effects absorb common seasonal patterns affecting all zones equally. January is typically lower demand than March — month FE remove this variation so the DiD estimate reflects only the differential post-pricing change.

**Why `post:treated` instead of `post + treated + post:treated`:** With zone fixed effects, the `treated` indicator (= `in_crz`) is time-invariant and is fully absorbed by the zone FE. Including it separately would cause perfect multicollinearity. The standard DiD with unit FE only requires the interaction term `post:treated`.

**Why clustered standard errors:** Standard errors are clustered at the zone level (`PULocationID`) because errors within the same zone are correlated across time — a zone that had high demand in January 2024 likely had high demand in February 2024. Unclustered SE would understate uncertainty by treating these as independent observations.

**Conservative specification (local scripts):**

The `local/test2.py` scripts use a simpler OLS specification without zone FE or WLS:
```python
model = smf.ols(
    "log_trips ~ post + treated + post:treated + C(month_fe)",
    data=did_raw
).fit(cov_type='HC3')
```

This produces -4.24% (p=0.64) — a much smaller and statistically insignificant effect. The true effect lies between the two estimates. The difference illustrates how sensitive the DiD result is to specification choices, particularly the `in_crz` definition and the treatment of zone heterogeneity.

### Parallel Trends Assumption

The DiD estimator is valid only if CRZ and non-CRZ zones would have followed the same trend absent the policy (parallel trends assumption). We test this visually by plotting 2024 monthly trends for both groups — if trends were parallel before January 2025, the assumption is plausible.

Formal pre-trend testing (placebo DiD with a fake cutoff in May 2024) is listed as a future scope item. The visual parallel trends check is in Plot 09 (left panel of the DiD figure).

### Fare Passthrough Methodology and Limitations

The naive passthrough estimate in `test2_dataproc.py`:

```
passthrough = (post_avg_fare - pre_avg_fare) / 1.50 * 100
```

**Known limitations of this approach:**

1. **Picks up inflation:** Fares rise over time due to general inflation and fuel costs. Any fare increase between 2024 and 2025 is attributed to passthrough, even if it would have occurred without the congestion fee.

2. **Trip mix changes:** Post-pricing, short cheap trips may disappear disproportionately (elastic demand) while long expensive trips persist (inelastic). The average fare would rise mechanically due to composition change, not platform pricing decisions.

3. **Identifies platform behavior, not rider burden:** The question of interest is whether riders paid more, not whether fares rose. The relevant comparison is CRZ fare change minus non-CRZ fare change (a DiD-style estimate).

**Rigorous estimate in `snowflake/passthrough_analysis.sql`:**

Query 15 uses a DiD approach:
```
differential_base_fare_change = crz_base_fare_change - noncrz_base_fare_change
```

Non-CRZ zones serve as a control group for inflation and trip mix changes. The differential is the platform's pricing decision net of external factors. This estimate shows that across 407 of 472 hour/distance buckets, the differential is zero or negative — platforms absorbed the fee rather than passing it to riders.

---

## Spatial Spillover Calculation

The spillover analysis tests whether zones just outside the CRZ boundary saw increased trip volume post-pricing as riders substituted nearby non-CRZ zones for CRZ trips.

**Distance calculation:**

```python
zones_gdf = gpd.read_file("taxi_zones.shp").to_crs("EPSG:32618")
crz_union = crz_gdf.geometry.union_all()
noncrz_gdf["dist_to_crz_m"] = noncrz_gdf.geometry.centroid.distance(crz_union.boundary)
```

**Why EPSG:32618 (UTM Zone 18N):** EPSG:4326 (WGS84 lat/lng) measures distances in degrees, which are not uniform in meters at NYC's latitude. EPSG:32618 is a Cartesian projection optimized for the US East Coast — distances are in meters and uniform across the study area. Reprojecting to UTM is required for accurate distance calculations.

**Why centroid distance to boundary (not zone-to-zone distance):** Measuring from each non-CRZ zone's centroid to the CRZ boundary polygon gives the distance from the zone's center of mass to the nearest point of entry into the CRZ. This is the most intuitive measure of "how close is this zone to the CRZ." Zone-to-zone distance would require choosing a representative point from both zones, introducing additional assumptions.

**Distance bands:**

```python
pd.cut(dist_to_crz_m, bins=[0, 500, 1000, 2000, 5000, np.inf],
       labels=["0-500m", "500m-1km", "1-2km", "2-5km", ">5km"])
```

Bands are finer near the boundary (0-500m, 500m-1km) where the spillover effect is expected to be strongest, and coarser farther away (2-5km, >5km) where the effect should diminish. The 500m-1km band showing +5.5% is consistent with riders substituting nearby pickup locations just outside the fee zone — a short walk from the CRZ boundary.

**Why `union_all()` over `unary_union`:** GeoPandas deprecated `unary_union` in favor of `union_all()` in version 0.14. Using `unary_union` in production would generate deprecation warnings and eventually break. The production scripts use `union_all()`.

---

## Snowflake Design

### Why a Separate Serving Layer

Tableau could connect directly to Dataproc via Spark JDBC or read from GCS Parquet directly. We chose Snowflake as a dedicated serving layer for three reasons:

1. **Query speed:** Snowflake's columnar storage and pre-computed aggregations in views return results in milliseconds. Direct Spark queries over Parquet would take seconds to minutes per dashboard interaction — the same issue encountered at Facebook (mentioned in the course spec).

2. **Separation of concerns:** The processing layer (Spark/Dataproc) and serving layer (Snowflake) are independently scalable. If the dashboard becomes slow, we can scale the Snowflake warehouse without touching the pipeline.

3. **Tableau connector:** Snowflake has a native Tableau connector that handles authentication, query pushdown, and extract management. A direct GCS connection would require custom connector code.

### Why an Extract instead of Live Connection

The Tableau dashboard uses a Snowflake extract (a cached copy of the data stored in Tableau's format) rather than a live connection. Reasons:

1. **Cost:** A live connection wakes the Snowflake warehouse on every dashboard interaction. With `AUTO_SUSPEND=60`, each user session would trigger a warehouse resume + compute charges. An extract runs once and stores data locally in Tableau.

2. **Speed:** Extracts load instantly. Live queries add 2–5 seconds of latency per interaction for warehouse resume.

3. **Data stability:** The extract captures the pipeline output at a point in time. If the pipeline re-runs and changes a value, the dashboard continues showing the stable snapshot until the extract is refreshed intentionally.

### Why X-Small Warehouse

X-Small has 1 cluster node — the smallest available. All 7 analytical views are pre-aggregated to small result sets. The largest view (`vw_zone_detail`) returns ~530 rows (265 zones × 2 periods). X-Small processes these queries in under 1 second. Larger warehouse sizes would cost exponentially more credits with no perceptible performance improvement for these query sizes.

### View Design Choices

**`vw_platform_share` uses SUM ratio, not average of ratios:**

```sql
SUM(uber_trips)::FLOAT / NULLIF(SUM(uber_trips) + SUM(lyft_trips), 0)
```

Averaging pre-computed ratios (`AVG(uber_share_pct)`) weights each zone-hour equally regardless of trip volume. Summing raw counts and dividing weights each zone-hour proportionally to its volume — a high-volume Manhattan zone contributes more to the overall share than a low-volume outer borough zone.

**`avg_fare > 0` filter in fare views:** ~26,000 rows have `avg_fare < 0` from TLC's data quality issues (refunds, cancellation adjustments). Including negative fares would suppress average fare calculations. All fare-related views apply `WHERE avg_fare > 0`.

**`COALESCE(avg_cbd_congestion_fee, 0)`:** Pre-pricing trips have `null` CBD congestion fee (the column didn't exist in TLC data before 2025). Views that compare fee amounts across pre/post periods use `COALESCE` to treat null as 0, enabling arithmetic comparison.

---

## Known Data Quality Issues

### Negative Fares (~26,000 rows)

Approximately 26,000 rows in `hvfhv_agg_full` have `avg_fare < 0`. These originate from TLC's trip records where refunds, dispute resolutions, or system errors produce negative base passenger fare values. They are not removed from the fact table (preserving raw data integrity) but are excluded from all Snowflake views that perform fare analysis via `WHERE avg_fare > 0`.

### NOAA Coverage Gaps (~945K null rows)

NOAA ISD weather stations have coverage gaps — sensor failures, transmission errors, maintenance windows. Approximately 20% of hours in the study period have no reading from any of the three stations (JFK, LGA, Central Park). These hours have null values for `precip_in`, `temp_f`, `wind_speed_mph`, `is_rainy`, `is_snowy`, `is_hot` in the fact table. The weather interaction analysis in `test2_dataproc.py` filters to `precip_in IS NOT NULL` before running regressions, which excludes these rows.

### MTA Coverage (~1.85M null rows)

The MTA station-to-zone crosswalk only covers zones with subway stations — predominantly Manhattan. Outer borough zones (Staten Island, most of Queens and Brooklyn, the Bronx) have no MTA ridership data available in the crosswalk. These zones have null values for `subway_ridership`, `subway_transfers`, `station_count`, and therefore null `modal_shift_index` and `mobility_gap_flag=False`. This limits modal shift analysis to Manhattan-heavy results and is a fundamental constraint of the MTA data structure, not a pipeline bug.

### TLC Data Schema Change (2025)

The `cbd_congestion_fee` column does not exist in TLC HVFHV parquet files before January 2025. The pipeline handles this by explicitly adding the column as null for all 2024 files before the union:

```python
if "cbd_congestion_fee" not in df.columns:
    df = df.withColumn("cbd_congestion_fee", F.lit(None).cast(DoubleType()))
```

Without this explicit null addition, Spark's union would fail or produce schema mismatch errors when combining 2024 and 2025 parquets.

### hvfhv_agg_full Row Count Matches fact_hourly_mobility

Both tables have 4,692,159 rows. This is expected — `build_fact.py` uses a left join from `hvfhv_agg_full` to `mta_agg_full`, so every HVFHV row is preserved in the fact table (with null MTA fields where no match exists). The row count matching confirms no HVFHV records are lost in the join.