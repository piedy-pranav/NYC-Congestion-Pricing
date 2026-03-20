from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType
import pandas as pd
import geopandas as gpd
from shapely.geometry import Point
import os
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker

# ── SPARK SESSION ──────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("nyc_congestion_pricing") \
    .master("local[*]") \
    .config("spark.driver.memory", "10g") \
    .config("spark.driver.maxResultSize", "4g") \
    .config("spark.sql.shuffle.partitions", "16") \
    .config("spark.sql.parquet.enableVectorizedReader", "true") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
os.makedirs("data/processed_local", exist_ok=True)
os.makedirs("data/output_local/plots", exist_ok=True)

print("=" * 60)
print("PIPELINE START")
print("=" * 60)

# ── CONSTANTS ──────────────────────────────────────────────────
CRZ_ZONES = [
    4,12,13,24,41,42,43,45,48,50,68,74,75,79,87,88,90,
    100,103,107,113,114,116,120,125,127,128,137,140,141,
    142,143,144,151,152,153,158,161,162,163,164,166,170,
    186,194,202,209,211,224,229,230,231,232,233,234,236,
    237,238,239,243,244,246,249,261,262
]

HVFHV_MONTHS = (
    [(2024, m) for m in range(1, 9)] +
    [(2025, m) for m in range(1, 9)]
)

# ── STEP 1: BUILD MTA-TO-ZONE CROSSWALK ───────────────────────
print("\n[1/6] Building MTA station-to-zone crosswalk...")

zones_gdf = gpd.read_file(
    "data/raw/lookup/taxi_zones/taxi_zones/taxi_zones.shp"
).to_crs("EPSG:4326")

mta_sample = pd.read_csv(
    "data/raw/mta/mta_subway_hourly_2024.csv",
    usecols=["station_complex_id","station_complex","latitude","longitude"],
    nrows=500000
)
stations = mta_sample.drop_duplicates(subset="station_complex_id").dropna()
geometry = [Point(xy) for xy in zip(stations["longitude"], stations["latitude"])]
stations_gdf = gpd.GeoDataFrame(stations, geometry=geometry, crs="EPSG:4326")

joined = gpd.sjoin(
    stations_gdf,
    zones_gdf[["LocationID","zone","borough","geometry"]],
    how="left", predicate="within"
)

crosswalk = joined[["station_complex_id","LocationID","zone","borough"]] \
    .drop_duplicates(subset="station_complex_id") \
    .dropna(subset=["LocationID"])
crosswalk["LocationID"] = crosswalk["LocationID"].astype(int)
crosswalk = crosswalk.rename(columns={
    "LocationID": "xwalk_LocationID",
    "zone":       "xwalk_zone",
    "borough":    "xwalk_borough"
})

crosswalk_spark = spark.createDataFrame(crosswalk)
crosswalk_broadcast = F.broadcast(crosswalk_spark)

print(f"    Crosswalk: {len(crosswalk)} stations mapped to zones")

# ── STEP 2: PROCESS HVFHV MONTH BY MONTH ──────────────────────
print("\n[2/6] Processing HVFHV month by month...")

hvfhv_agg_parts = []

for year, month in HVFHV_MONTHS:
    path = f"data/raw/hvfhv/fhvhv_tripdata_{year}-{month:02d}.parquet"
    out_path = f"data/processed_local/hvfhv_agg_{year}_{month:02d}"
    print(f"    {year}-{month:02d}...", end=" ", flush=True)

    df = spark.read.parquet(path)

    # Normalize schema: add cbd_congestion_fee as null for 2024
    if year == 2024:
        df = df.withColumn("cbd_congestion_fee", F.lit(None).cast(DoubleType()))

    # Select only columns we need — avoids carrying dead weight through pipeline
    df = df.select(
        "pickup_datetime",
        "PULocationID",
        "DOLocationID",
        "base_passenger_fare",
        "driver_pay",
        "congestion_surcharge",
        "cbd_congestion_fee",
        "trip_miles",
        "trip_time",
        "hvfhs_license_num"
    )

    agg = df \
        .withColumn("date",         F.to_date("pickup_datetime")) \
        .withColumn("hour",         F.hour("pickup_datetime").cast(IntegerType())) \
        .withColumn("month",        F.month("pickup_datetime").cast(IntegerType())) \
        .withColumn("year",         F.year("pickup_datetime").cast(IntegerType())) \
        .withColumn("day_of_week",  F.dayofweek("pickup_datetime").cast(IntegerType())) \
        .withColumn("is_rush_hour",
            F.col("hour").isin([7,8,9,17,18,19]) &
            ~F.col("day_of_week").isin([1, 7])
        ) \
        .withColumn("pre_post_flag",
            F.when(F.col("pickup_datetime") >= F.lit("2025-01-05"), "post")
             .otherwise("pre")
        ) \
        .withColumn("in_crz",
            F.col("PULocationID").isin(CRZ_ZONES) | F.col("DOLocationID").isin(CRZ_ZONES)
        ) \
        .groupBy(
            "date","hour","month","year","day_of_week",
            "is_rush_hour","pre_post_flag","in_crz","PULocationID"
        ).agg(
            F.count("*").alias("trip_count"),
            F.avg("base_passenger_fare").alias("avg_fare"),
            F.avg("driver_pay").alias("avg_driver_pay"),
            F.avg("trip_miles").alias("avg_trip_miles"),
            F.avg("trip_time").alias("avg_trip_time_sec"),
            F.avg("congestion_surcharge").alias("avg_congestion_surcharge"),
            F.avg("cbd_congestion_fee").alias("avg_cbd_congestion_fee"),
            F.sum(
                (F.col("hvfhs_license_num") == "HV0005").cast(IntegerType())
            ).alias("lyft_trips"),
            F.sum(
                (F.col("hvfhs_license_num") == "HV0003").cast(IntegerType())
            ).alias("uber_trips")
        )

    agg.write.mode("overwrite").parquet(out_path)
    hvfhv_agg_parts.append(out_path)
    print("done")

print("    Unioning HVFHV aggregated parts...")
hvfhv_agg = spark.read.parquet(*hvfhv_agg_parts)
hvfhv_agg.write.mode("overwrite").parquet("data/processed_local/hvfhv_agg_full")
hvfhv_count = hvfhv_agg.count()
print(f"    HVFHV aggregated rows: {hvfhv_count:,}")

# ── STEP 3: PROCESS MTA ───────────────────────────────────────
print("\n[3/6] Processing MTA ridership...")

mta_frames = []
for year, fname in [(2024, "mta_subway_hourly_2024.csv"),
                    (2025, "mta_subway_hourly_2025.csv")]:

    df = spark.read.csv(
        f"data/raw/mta/{fname}",
        header=True, inferSchema=True
    )

    # Keep only subway, drop tram and SIR to match analysis scope
    df = df.filter(F.col("transit_mode") == "subway")

    if year == 2024:
        df = df.filter(F.col("transit_timestamp") < F.lit("2024-09-01"))
    if year == 2025:
        df = df.filter(F.col("transit_timestamp") < F.lit("2025-09-01"))

    # Drop borough from MTA CSV before joining crosswalk to avoid ambiguity
    # Crosswalk borough (xwalk_borough) is the authoritative one
    df = df.drop("borough")

    # Derive time columns before join to keep column space clean
    df = df \
        .withColumn("date",  F.to_date("transit_timestamp")) \
        .withColumn("hour",  F.hour("transit_timestamp").cast(IntegerType())) \
        .withColumn("month", F.month("transit_timestamp").cast(IntegerType())) \
        .withColumn("year",  F.year("transit_timestamp").cast(IntegerType()))

    # Join crosswalk — all crosswalk columns are prefixed xwalk_ to prevent collisions
    df = df.join(
        crosswalk_broadcast,
        on="station_complex_id",
        how="left"
    ).filter(F.col("xwalk_LocationID").isNotNull())

    agg = df.groupBy(
        "date","hour","month","year",
        "xwalk_LocationID","xwalk_zone","xwalk_borough"
    ).agg(
        F.sum("ridership").alias("subway_ridership"),
        F.sum("transfers").alias("subway_transfers"),
        F.countDistinct("station_complex_id").alias("station_count")
    ) \
    .withColumnRenamed("xwalk_LocationID", "LocationID") \
    .withColumnRenamed("xwalk_zone",       "mta_zone") \
    .withColumnRenamed("xwalk_borough",    "mta_borough")

    mta_frames.append(agg)

mta_agg = mta_frames[0].unionByName(mta_frames[1])
mta_agg.write.mode("overwrite").parquet("data/processed_local/mta_agg_full")
mta_count = mta_agg.count()
print(f"    MTA aggregated rows: {mta_count:,}")

# ── STEP 4: PROCESS NOAA ──────────────────────────────────────
print("\n[4/6] Processing NOAA weather...")

noaa_files = [
    "data/raw/noaa/lga_2024.csv",
    "data/raw/noaa/lga_2025.csv",
    "data/raw/noaa/jfk_2024.csv",
    "data/raw/noaa/jfk_2025.csv",
    "data/raw/noaa/centralpark_2024.csv",
    "data/raw/noaa/centralpark_2025.csv",
]

noaa_dfs = []
for path in noaa_files:
    df = pd.read_csv(path, usecols=[
        "DATE","HourlyPrecipitation","HourlyDryBulbTemperature",
        "HourlyWindSpeed","HourlyPresentWeatherType"
    ], low_memory=False)
    df["DATE"] = pd.to_datetime(df["DATE"], errors="coerce")
    df = df.dropna(subset=["DATE"])
    # "T" = trace precipitation, treat as 0.001 inches
    df["HourlyPrecipitation"] = pd.to_numeric(
        df["HourlyPrecipitation"].replace("T", "0.001"),
        errors="coerce"
    ).fillna(0)
    df["HourlyDryBulbTemperature"] = pd.to_numeric(
        df["HourlyDryBulbTemperature"], errors="coerce"
    )
    df["HourlyWindSpeed"] = pd.to_numeric(
        df["HourlyWindSpeed"], errors="coerce"
    )
    df["date"] = df["DATE"].dt.date
    df["hour"] = df["DATE"].dt.hour
    noaa_dfs.append(df)

noaa_all = pd.concat(noaa_dfs, ignore_index=True)

# Average across all three stations per hour — city-wide weather signal
noaa_hourly = noaa_all.groupby(["date","hour"]).agg(
    precip_in      = ("HourlyPrecipitation",      "mean"),
    temp_f         = ("HourlyDryBulbTemperature",  "mean"),
    wind_speed_mph = ("HourlyWindSpeed",           "mean"),
).reset_index()

noaa_hourly["date"]     = pd.to_datetime(noaa_hourly["date"])
noaa_hourly["is_rainy"] = noaa_hourly["precip_in"] > 0.1
noaa_hourly["is_snowy"] = noaa_hourly["temp_f"] < 32
noaa_hourly["is_hot"]   = noaa_hourly["temp_f"] > 85
noaa_hourly["hour"]     = noaa_hourly["hour"].astype(int)

# Rename before converting to Spark to avoid join key collision
noaa_spark = spark.createDataFrame(noaa_hourly) \
    .withColumnRenamed("date", "noaa_date") \
    .withColumnRenamed("hour", "noaa_hour")

noaa_spark.write.mode("overwrite").parquet("data/processed_local/noaa_clean")
print(f"    NOAA hourly rows: {noaa_hourly.shape[0]:,}")

# ── STEP 5: BUILD FACT TABLE ───────────────────────────────────
print("\n[5/6] Building fact table...")

hvfhv_f = spark.read.parquet("data/processed_local/hvfhv_agg_full")

# Rename MTA join key to match HVFHV before joining
mta_f = spark.read.parquet("data/processed_local/mta_agg_full") \
    .withColumnRenamed("LocationID", "mta_LocationID")

noaa_f = spark.read.parquet("data/processed_local/noaa_clean")

# Join HVFHV to MTA on zone + date + hour
# Use explicit column references to prevent ambiguity on date/hour/month/year
fact = hvfhv_f.join(
    mta_f,
    on=[
        hvfhv_f["PULocationID"] == mta_f["mta_LocationID"],
        hvfhv_f["date"]  == mta_f["date"],
        hvfhv_f["hour"]  == mta_f["hour"],
        hvfhv_f["year"]  == mta_f["year"],
        hvfhv_f["month"] == mta_f["month"],
    ],
    how="left"
).drop(
    mta_f["date"], mta_f["hour"], mta_f["year"],
    mta_f["month"], mta_f["mta_LocationID"]
)

# Join NOAA on date + hour
fact = fact.join(
    noaa_f,
    on=[
        fact["date"] == noaa_f["noaa_date"],
        fact["hour"] == noaa_f["noaa_hour"],
    ],
    how="left"
).drop("noaa_date", "noaa_hour")

# Derived metrics
fact = fact \
    .withColumn("modal_shift_index",
        F.when(
            (F.col("trip_count") > 0) & (F.col("subway_ridership") > 0),
            F.round(F.col("subway_ridership") / F.col("trip_count"), 4)
        ).otherwise(None)
    ) \
    .withColumn("mobility_gap_flag",
        F.when(
            (F.col("in_crz") == True) &
            (F.col("trip_count").isNotNull()) &
            (F.col("subway_ridership").isNull()),
            True
        ).otherwise(False)
    ) \
    .withColumn("platform_take_rate",
        F.when(
            F.col("avg_fare") > 0,
            F.round(
                (F.col("avg_fare") - F.col("avg_driver_pay")) /
                 F.col("avg_fare") * 100, 2
            )
        ).otherwise(None)
    ) \
    .withColumn("demand_elasticity",
        F.when(
            (F.col("avg_cbd_congestion_fee") > 0) &
            (F.col("trip_count") > 0),
            F.round(F.col("trip_count") / F.col("avg_cbd_congestion_fee"), 4)
        ).otherwise(None)
    )

fact.write.mode("overwrite").parquet("data/processed_local/fact_hourly_mobility")
total_fact = fact.count()
print(f"    Fact table rows: {total_fact:,}")

# ── STEP 6: ANALYTICS + PLOTS ─────────────────────────────────
print("\n[6/6] Running analytics and generating plots...")

fact = spark.read.parquet("data/processed_local/fact_hourly_mobility")
lookup = pd.read_csv("data/raw/lookup/taxi_zone_lookup.csv")

# ── PLOT 1: Monthly trip volume CRZ vs Non-CRZ ────────────────
print("    Plot 1: Monthly trip volume...")
monthly = fact.groupBy("year","month","in_crz") \
    .agg(F.sum("trip_count").alias("trips")) \
    .toPandas()
monthly["period"] = pd.to_datetime(
    monthly["year"].astype(str) + "-" +
    monthly["month"].astype(str).str.zfill(2)
)
monthly = monthly.sort_values("period")

fig, ax = plt.subplots(figsize=(14,6))
for in_crz, label, color in [
    (True,  "CRZ Zones",     "#e63946"),
    (False, "Non-CRZ Zones", "#457b9d")
]:
    s = monthly[monthly["in_crz"] == in_crz]
    ax.plot(s["period"], s["trips"]/1e6,
            marker="o", label=label, color=color, linewidth=2)
ax.axvline(pd.Timestamp("2025-01-05"), color="black",
           linestyle="--", linewidth=1.5, label="Congestion Pricing Start")
ax.set_title(
    "Monthly HVFHV Trip Volume: CRZ vs Non-CRZ Zones\nJan 2024 – Aug 2025",
    fontsize=14, fontweight="bold"
)
ax.set_xlabel("Month")
ax.set_ylabel("Trips (Millions)")
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:.1f}M"))
ax.legend()
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/01_monthly_trip_volume.png", dpi=150)
plt.close()

# ── PLOT 2: CRZ zone-level pct change ─────────────────────────
print("    Plot 2: CRZ zone pct change...")
zone_change = fact.filter(F.col("in_crz") == True) \
    .groupBy("PULocationID","pre_post_flag") \
    .agg(F.sum("trip_count").alias("trips")) \
    .groupBy("PULocationID") \
    .pivot("pre_post_flag", ["pre","post"]) \
    .agg(F.first("trips")) \
    .withColumn("pct_change",
        F.round((F.col("post") - F.col("pre")) / F.col("pre") * 100, 2)
    ) \
    .orderBy("pct_change") \
    .toPandas()

zone_change = zone_change.merge(
    lookup[["LocationID","Zone"]],
    left_on="PULocationID", right_on="LocationID", how="left"
).dropna(subset=["pct_change","Zone"])

fig, ax = plt.subplots(figsize=(14, max(8, len(zone_change) * 0.25)))
colors = ["#e63946" if x < 0 else "#2a9d8f" for x in zone_change["pct_change"]]
ax.barh(zone_change["Zone"], zone_change["pct_change"], color=colors)
ax.axvline(0, color="black", linewidth=0.8)
ax.set_title(
    "HVFHV Trip Volume % Change by CRZ Zone\nPre vs Post Congestion Pricing",
    fontsize=14, fontweight="bold"
)
ax.set_xlabel("% Change in Trip Count")
ax.grid(axis="x", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/02_crz_zone_pct_change.png", dpi=150)
plt.close()

# ── PLOT 3: Modal shift index over time ───────────────────────
print("    Plot 3: Modal shift index...")
modal = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("modal_shift_index").isNotNull())
).groupBy("year","month") \
    .agg(F.avg("modal_shift_index").alias("avg_modal_shift")) \
    .toPandas()
modal["period"] = pd.to_datetime(
    modal["year"].astype(str) + "-" +
    modal["month"].astype(str).str.zfill(2)
)
modal = modal.sort_values("period")

fig, ax = plt.subplots(figsize=(14,6))
ax.plot(modal["period"], modal["avg_modal_shift"],
        marker="o", color="#2a9d8f", linewidth=2)
ax.axvline(pd.Timestamp("2025-01-05"), color="black",
           linestyle="--", linewidth=1.5, label="Congestion Pricing Start")
ax.set_title(
    "Modal Shift Index in CRZ Zones Over Time\n(Subway Ridership / HVFHV Trips per Zone-Hour)",
    fontsize=14, fontweight="bold"
)
ax.set_xlabel("Month")
ax.set_ylabel("Modal Shift Index")
ax.legend()
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/03_modal_shift_index.png", dpi=150)
plt.close()

# ── PLOT 4: Weather effect on CRZ trips ───────────────────────
print("    Plot 4: Weather effect...")
weather = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("precip_in").isNotNull())
).groupBy("is_rainy","pre_post_flag") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

weather["label"] = weather.apply(
    lambda r: f"{'Rainy' if r['is_rainy'] else 'Dry'} ({r['pre_post_flag']})", axis=1
)
order = ["Dry (pre)","Dry (post)","Rainy (pre)","Rainy (post)"]
weather = weather.set_index("label").reindex(order).reset_index()
bar_colors  = ["#457b9d","#457b9d","#e63946","#e63946"]
bar_alphas  = [0.5, 1.0, 0.5, 1.0]

fig, ax = plt.subplots(figsize=(9,6))
for i, row in weather.iterrows():
    if pd.notna(row["avg_trips"]):
        ax.bar(row["label"], row["avg_trips"],
               color=bar_colors[i], alpha=bar_alphas[i])
ax.set_title(
    "Average CRZ Trips per Zone-Hour\nby Weather Condition and Policy Period",
    fontsize=14, fontweight="bold"
)
ax.set_ylabel("Avg Trips per Zone-Hour")
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/04_weather_effect.png", dpi=150)
plt.close()

# ── PLOT 5: Avg fare pre vs post by borough ───────────────────
print("    Plot 5: Fare by borough...")
fare = fact.filter(F.col("mta_borough").isNotNull()) \
    .groupBy("mta_borough","pre_post_flag") \
    .agg(F.avg("avg_fare").alias("avg_fare")) \
    .toPandas()

fare_pivot = fare.pivot(
    index="mta_borough", columns="pre_post_flag", values="avg_fare"
).reset_index()

# Guard against missing pre or post columns
for col in ["pre","post"]:
    if col not in fare_pivot.columns:
        fare_pivot[col] = 0.0

x = range(len(fare_pivot))
width = 0.35
fig, ax = plt.subplots(figsize=(10,6))
ax.bar([i - width/2 for i in x], fare_pivot["pre"],
       width, label="Pre-Pricing",  color="#457b9d")
ax.bar([i + width/2 for i in x], fare_pivot["post"],
       width, label="Post-Pricing", color="#e63946")
ax.set_xticks(list(x))
ax.set_xticklabels(fare_pivot["mta_borough"], rotation=15)
ax.set_title(
    "Average HVFHV Fare Pre vs Post Congestion Pricing by Borough",
    fontsize=14, fontweight="bold"
)
ax.set_ylabel("Average Fare ($)")
ax.legend()
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/05_fare_by_borough.png", dpi=150)
plt.close()

# ── PLOT 6: Subway ridership CRZ zones over time ──────────────
print("    Plot 6: Subway ridership...")
subway = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("subway_ridership").isNotNull())
).groupBy("year","month") \
    .agg(F.sum("subway_ridership").alias("total_ridership")) \
    .toPandas()
subway["period"] = pd.to_datetime(
    subway["year"].astype(str) + "-" +
    subway["month"].astype(str).str.zfill(2)
)
subway = subway.sort_values("period")

fig, ax = plt.subplots(figsize=(14,6))
ax.plot(subway["period"], subway["total_ridership"]/1e6,
        marker="o", color="#2a9d8f", linewidth=2)
ax.axvline(pd.Timestamp("2025-01-05"), color="black",
           linestyle="--", linewidth=1.5, label="Congestion Pricing Start")
ax.set_title(
    "Monthly Subway Ridership in CRZ Zones\nJan 2024 – Aug 2025",
    fontsize=14, fontweight="bold"
)
ax.set_xlabel("Month")
ax.set_ylabel("Ridership (Millions)")
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:.1f}M"))
ax.legend()
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/06_subway_ridership_crz.png", dpi=150)
plt.close()

# ── PLOT 7: Rush hour vs off-peak trip volume pre vs post ─────
print("    Plot 7: Rush hour effect...")
rush = fact.filter(F.col("in_crz") == True) \
    .groupBy("is_rush_hour","pre_post_flag") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

rush["label"] = rush.apply(
    lambda r: f"{'Rush' if r['is_rush_hour'] else 'Off-Peak'} ({r['pre_post_flag']})", axis=1
)
rush_order  = ["Rush (pre)","Rush (post)","Off-Peak (pre)","Off-Peak (post)"]
rush        = rush.set_index("label").reindex(rush_order).reset_index()
rush_colors = ["#e63946","#e63946","#457b9d","#457b9d"]
rush_alphas = [0.5, 1.0, 0.5, 1.0]

fig, ax = plt.subplots(figsize=(9,6))
for i, row in rush.iterrows():
    if pd.notna(row["avg_trips"]):
        ax.bar(row["label"], row["avg_trips"],
               color=rush_colors[i], alpha=rush_alphas[i])
ax.set_title(
    "Average CRZ Trips per Zone-Hour\nRush Hour vs Off-Peak, Pre vs Post Pricing",
    fontsize=14, fontweight="bold"
)
ax.set_ylabel("Avg Trips per Zone-Hour")
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/07_rush_hour_effect.png", dpi=150)
plt.close()

# ── PLOT 8: Mobility gap zones ────────────────────────────────
print("    Plot 8: Mobility gap...")
gap = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("pre_post_flag") == "post")
).groupBy("PULocationID") \
    .agg(
        F.sum("trip_count").alias("total_trips"),
        F.sum(F.col("mobility_gap_flag").cast(IntegerType())).alias("gap_hours")
    ) \
    .withColumn("gap_pct",
        F.round(F.col("gap_hours") / F.col("total_trips") * 100, 2)
    ) \
    .orderBy(F.desc("gap_pct")) \
    .limit(20) \
    .toPandas()

gap = gap.merge(
    lookup[["LocationID","Zone"]],
    left_on="PULocationID", right_on="LocationID", how="left"
).dropna(subset=["Zone"])

fig, ax = plt.subplots(figsize=(12,7))
ax.barh(gap["Zone"], gap["gap_pct"], color="#e63946")
ax.set_title(
    "Top 20 CRZ Zones by Mobility Gap Score\n(Post-Pricing: % Hours with HVFHV Drop but No Subway Coverage)",
    fontsize=13, fontweight="bold"
)
ax.set_xlabel("Mobility Gap %")
ax.grid(axis="x", alpha=0.3)
plt.tight_layout()
plt.savefig("data/output_local/plots/08_mobility_gap.png", dpi=150)
plt.close()

# ── SUMMARY TABLE ─────────────────────────────────────────────
print("\n" + "=" * 60)
print("SUMMARY: PRE vs POST CONGESTION PRICING")
print("=" * 60)
summary = fact.groupBy("pre_post_flag","in_crz") \
    .agg(
        F.sum("trip_count").alias("total_trips"),
        F.avg("avg_fare").alias("avg_fare"),
        F.avg("modal_shift_index").alias("avg_modal_shift_index"),
        F.sum("subway_ridership").alias("total_subway_ridership"),
        F.sum(F.col("mobility_gap_flag").cast(IntegerType())).alias("mobility_gap_hours")
    ).orderBy("pre_post_flag","in_crz")
summary.show(truncate=False)

print("\nAll plots saved to data/output_local/plots/")
print("Fact table at data/processed_local/fact_hourly_mobility/")
print("Pipeline complete.")
spark.stop()