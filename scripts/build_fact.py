from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

spark = SparkSession.builder \
    .appName("nyc_build_fact") \
    .config("spark.driver.memory", "10g") \
    .config("spark.driver.maxResultSize", "4g") \
    .config("spark.sql.shuffle.partitions", "64") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

BUCKET    = "gs://msba405-nyc-mobility-data"
PROCESSED = f"{BUCKET}/processed"

print("Building fact table...")

hvfhv_f = spark.read.parquet(f"{PROCESSED}/hvfhv_agg_full")

mta_f = spark.read.parquet(f"{PROCESSED}/mta_agg_full") \
    .withColumnRenamed("LocationID", "mta_LocationID") \
    .withColumnRenamed("date",  "mta_date") \
    .withColumnRenamed("hour",  "mta_hour") \
    .withColumnRenamed("year",  "mta_year") \
    .withColumnRenamed("month", "mta_month")

noaa_f = spark.read.parquet(f"{PROCESSED}/noaa_clean")

fact = hvfhv_f.join(
    mta_f,
    on=[
        hvfhv_f["PULocationID"] == mta_f["mta_LocationID"],
        hvfhv_f["date"]  == mta_f["mta_date"],
        hvfhv_f["hour"]  == mta_f["mta_hour"],
        hvfhv_f["year"]  == mta_f["mta_year"],
        hvfhv_f["month"] == mta_f["mta_month"],
    ],
    how="left"
).drop("mta_LocationID", "mta_date", "mta_hour", "mta_year", "mta_month")

fact = fact.join(
    noaa_f,
    on=[fact["date"] == noaa_f["noaa_date"], fact["hour"] == noaa_f["noaa_hour"]],
    how="left"
).drop("noaa_date", "noaa_hour")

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
            F.round((F.col("avg_fare") - F.col("avg_driver_pay")) / F.col("avg_fare") * 100, 2)
        ).otherwise(None)
    ) \
    .withColumn("demand_elasticity",
        F.when(
            (F.col("avg_cbd_congestion_fee") > 0) & (F.col("trip_count") > 0),
            F.round(F.col("trip_count") / F.col("avg_cbd_congestion_fee"), 4)
        ).otherwise(None)
    )

fact.write.mode("overwrite").parquet(f"{PROCESSED}/fact_hourly_mobility")
print(f"Fact table rows: {fact.count():,}")
print(f"Fact table at {PROCESSED}/fact_hourly_mobility")
print("Done.")
spark.stop()
