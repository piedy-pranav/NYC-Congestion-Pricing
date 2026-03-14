from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType
import pandas as pd
import geopandas as gpd
from shapely.geometry import Point
import os

# ── SPARK SESSION ──────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("nyc_congestion_pricing") \
    .config("spark.driver.memory", "10g") \
    .config("spark.driver.maxResultSize", "4g") \
    .config("spark.sql.shuffle.partitions", "64") \
    .config("spark.sql.parquet.enableVectorizedReader", "true") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ── GCS PATHS ──────────────────────────────────────────────────
BUCKET       = "gs://msba405-nyc-mobility-data"
RAW          = f"{BUCKET}/raw"
PROCESSED    = f"{BUCKET}/processed"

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
    [(2024, m) for m in range(1, 13)] +
    [(2025, m) for m in range(1, 9)]
)

# ── STEP 1: BUILD MTA-TO-ZONE CROSSWALK ───────────────────────
print("\n[1/5] Building MTA station-to-zone crosswalk...")

# Copy shapefile from GCS to local tmp for geopandas
import subprocess
os.makedirs("/tmp/taxi_zones", exist_ok=True)
subprocess.run([
    "gsutil", "-m", "cp",
    f"{RAW}/lookup/taxi_zones/taxi_zones/taxi_zones.*",
    "/tmp/taxi_zones/"
], check=True)

zones_gdf = gpd.read_file("/tmp/taxi_zones/taxi_zones.shp").to_crs("EPSG:4326")

mta_sample = pd.read_csv(
    f"/tmp/mta_sample.csv" if os.path.exists("/tmp/mta_sample.csv") else
    spark.read.csv(f"{RAW}/mta/mta_subway_hourly_2024.csv", header=True)
    .limit(500000).toPandas()
    .to_csv("/tmp/mta_sample.csv", index=False) or "/tmp/mta_sample.csv",
    usecols=["station_complex_id","station_complex","latitude","longitude"]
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

crosswalk_spark     = spark.createDataFrame(crosswalk)
crosswalk_broadcast = F.broadcast(crosswalk_spark)
print(f"    Crosswalk: {len(crosswalk)} stations mapped to zones")

# ── STEP 2: PROCESS HVFHV MONTH BY MONTH ──────────────────────
print("\n[2/5] Processing HVFHV month by month...")

hvfhv_agg_parts = []

for year, month in HVFHV_MONTHS:
    path     = f"{RAW}/hvfhv/fhvhv_tripdata_{year}-{month:02d}.parquet"
    out_path = f"{PROCESSED}/hvfhv_agg_{year}_{month:02d}"
    print(f"    {year}-{month:02d}...", end=" ", flush=True)

    df = spark.read.parquet(path)

    if year == 2024:
        df = df.withColumn("cbd_congestion_fee", F.lit(None).cast(DoubleType()))

    df = df.select(
        "pickup_datetime", "PULocationID", "DOLocationID",
        "base_passenger_fare", "driver_pay", "congestion_surcharge",
        "cbd_congestion_fee", "trip_miles", "trip_time", "hvfhs_license_num"
    )

    agg = df \
        .withColumn("date",         F.to_date("pickup_datetime")) \
        .withColumn("hour",         F.hour("pickup_datetime").cast(IntegerType())) \
        .withColumn("month",        F.month("pickup_datetime").cast(IntegerType())) \
        .withColumn("year",         F.year("pickup_datetime").cast(IntegerType())) \
        .withColumn("day_of_week",  F.dayofweek("pickup_datetime").cast(IntegerType())) \
        .withColumn("is_rush_hour", F.col("hour").isin([7,8,9,17,18,19])) \
        .withColumn("pre_post_flag",
            F.when(F.col("pickup_datetime") >= F.lit("2025-01-05"), "post")
             .otherwise("pre")
        ) \
        .withColumn("in_crz", F.col("PULocationID").isin(CRZ_ZONES)) \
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
            F.sum((F.col("hvfhs_license_num") == "HV0005").cast(IntegerType())).alias("uber_trips"),
            F.sum((F.col("hvfhs_license_num") == "HV0003").cast(IntegerType())).alias("lyft_trips")
        )

    agg.write.mode("overwrite").parquet(out_path)
    hvfhv_agg_parts.append(out_path)
    print("done")

print("    Unioning HVFHV aggregated parts...")
hvfhv_agg = spark.read.parquet(*hvfhv_agg_parts)
hvfhv_agg.write.mode("overwrite").parquet(f"{PROCESSED}/hvfhv_agg_full")
print(f"    HVFHV aggregated rows: {hvfhv_agg.count():,}")

# ── STEP 3: PROCESS MTA ───────────────────────────────────────
print("\n[3/5] Processing MTA ridership...")

mta_frames = []
for year, fname in [(2024, "mta_subway_hourly_2024.csv"),
                    (2025, "mta_subway_hourly_2025.csv")]:

    df = spark.read.csv(f"{RAW}/mta/{fname}", header=True, inferSchema=True)
    df = df.filter(F.col("transit_mode") == "subway")

    if year == 2025:
        df = df.filter(F.col("transit_timestamp") < F.lit("2025-09-01"))

    df = df.drop("borough") \
        .withColumn("date",  F.to_date("transit_timestamp")) \
        .withColumn("hour",  F.hour("transit_timestamp").cast(IntegerType())) \
        .withColumn("month", F.month("transit_timestamp").cast(IntegerType())) \
        .withColumn("year",  F.year("transit_timestamp").cast(IntegerType()))

    df = df.join(crosswalk_broadcast, on="station_complex_id", how="left") \
           .filter(F.col("xwalk_LocationID").isNotNull())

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
mta_agg.write.mode("overwrite").parquet(f"{PROCESSED}/mta_agg_full")
print(f"    MTA aggregated rows: {mta_agg.count():,}")

# ── STEP 4: PROCESS NOAA ──────────────────────────────────────
print("\n[4/5] Processing NOAA weather...")

noaa_files = [
    f"{RAW}/noaa/lga_2024.csv",      f"{RAW}/noaa/lga_2025.csv",
    f"{RAW}/noaa/jfk_2024.csv",      f"{RAW}/noaa/jfk_2025.csv",
    f"{RAW}/noaa/centralpark_2024.csv", f"{RAW}/noaa/centralpark_2025.csv",
]

noaa_dfs = []
for gcs_path in noaa_files:
    local_path = f"/tmp/{gcs_path.split('/')[-1]}"
    subprocess.run(["gsutil", "cp", gcs_path, local_path], check=True)
    df = pd.read_csv(local_path, usecols=[
        "DATE","HourlyPrecipitation","HourlyDryBulbTemperature",
        "HourlyWindSpeed","HourlyPresentWeatherType"
    ], low_memory=False)
    df["DATE"] = pd.to_datetime(df["DATE"], errors="coerce")
    df = df.dropna(subset=["DATE"])
    df["HourlyPrecipitation"] = pd.to_numeric(
        df["HourlyPrecipitation"].replace("T", "0.001"), errors="coerce"
    ).fillna(0)
    df["HourlyDryBulbTemperature"] = pd.to_numeric(df["HourlyDryBulbTemperature"], errors="coerce")
    df["HourlyWindSpeed"]          = pd.to_numeric(df["HourlyWindSpeed"], errors="coerce")
    df["date"] = df["DATE"].dt.date
    df["hour"] = df["DATE"].dt.hour
    noaa_dfs.append(df)

noaa_all = pd.concat(noaa_dfs, ignore_index=True)
noaa_hourly = noaa_all.groupby(["date","hour"]).agg(
    precip_in      = ("HourlyPrecipitation",     "mean"),
    temp_f         = ("HourlyDryBulbTemperature", "mean"),
    wind_speed_mph = ("HourlyWindSpeed",          "mean"),
).reset_index()

noaa_hourly["date"]     = pd.to_datetime(noaa_hourly["date"])
noaa_hourly["is_rainy"] = noaa_hourly["precip_in"] > 0.1
noaa_hourly["is_snowy"] = noaa_hourly["temp_f"] < 32
noaa_hourly["is_hot"]   = noaa_hourly["temp_f"] > 85
noaa_hourly["hour"]     = noaa_hourly["hour"].astype(int)

noaa_spark = spark.createDataFrame(noaa_hourly) \
    .withColumnRenamed("date", "noaa_date") \
    .withColumnRenamed("hour", "noaa_hour")

noaa_spark.write.mode("overwrite").parquet(f"{PROCESSED}/noaa_clean")
print(f"    NOAA hourly rows: {noaa_hourly.shape[0]:,}")

# # ── STEP 5: BUILD FACT TABLE ───────────────────────────────────
# print("\n[5/5] Building fact table...")

# hvfhv_f = spark.read.parquet(f"{PROCESSED}/hvfhv_agg_full")
# mta_f   = spark.read.parquet(f"{PROCESSED}/mta_agg_full") \
#                      .withColumnRenamed("LocationID", "mta_LocationID")
# noaa_f  = spark.read.parquet(f"{PROCESSED}/noaa_clean")

# fact = hvfhv_f.join(
#     mta_f,
#     on=[
#         hvfhv_f["PULocationID"] == mta_f["mta_LocationID"],
#         hvfhv_f["date"]  == mta_f["date"],
#         hvfhv_f["hour"]  == mta_f["hour"],
#         hvfhv_f["year"]  == mta_f["year"],
#         hvfhv_f["month"] == mta_f["month"],
#     ],
#     how="left"
# ).drop("date", "hour", "year", "month", "mta_LocationID")

# fact = fact.join(
#     noaa_f,
#     on=[fact["date"] == noaa_f["noaa_date"], fact["hour"] == noaa_f["noaa_hour"]],
#     how="left"
# ).drop("noaa_date", "noaa_hour")

# fact = fact \
#     .withColumn("modal_shift_index",
#         F.when(
#             (F.col("trip_count") > 0) & (F.col("subway_ridership") > 0),
#             F.round(F.col("subway_ridership") / F.col("trip_count"), 4)
#         ).otherwise(None)
#     ) \
#     .withColumn("mobility_gap_flag",
#         F.when(
#             (F.col("in_crz") == True) &
#             (F.col("trip_count").isNotNull()) &
#             (F.col("subway_ridership").isNull()),
#             True
#         ).otherwise(False)
#     ) \
#     .withColumn("platform_take_rate",
#         F.when(
#             F.col("avg_fare") > 0,
#             F.round((F.col("avg_fare") - F.col("avg_driver_pay")) / F.col("avg_fare") * 100, 2)
#         ).otherwise(None)
#     ) \
#     .withColumn("demand_elasticity",
#         F.when(
#             (F.col("avg_cbd_congestion_fee") > 0) & (F.col("trip_count") > 0),
#             F.round(F.col("trip_count") / F.col("avg_cbd_congestion_fee"), 4)
#         ).otherwise(None)
#     )

# fact.write.mode("overwrite").parquet(f"{PROCESSED}/fact_hourly_mobility")
# print(f"    Fact table rows: {fact.count():,}")
# print(f"\nFact table at {PROCESSED}/fact_hourly_mobility")
print("Pipeline complete.")
spark.stop()
