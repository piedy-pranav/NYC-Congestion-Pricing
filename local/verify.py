from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("verify").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for name, path in [
    ("FACT_HOURLY_MOBILITY", "gs://msba405-nyc-mobility-data/processed_local/fact_hourly_mobility"),
    ("HVFHV_AGG_FULL",       "gs://msba405-nyc-mobility-data/processed_local/hvfhv_agg_full"),
    ("MTA_AGG_FULL",         "gs://msba405-nyc-mobility-data/processed_local/mta_agg_full"),
    ("NOAA_CLEAN",           "gs://msba405-nyc-mobility-data/processed_local/noaa_clean"),
]:
    print(f"\n{'='*60}\n{name}\n{'='*60}")
    df = spark.read.parquet(path)
    print(f"Rows:    {df.count():,}")
    print(f"Columns: {len(df.columns)}")
    df.printSchema()
    df.show(5, truncate=False)

spark.stop()
