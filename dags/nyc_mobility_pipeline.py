from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
import subprocess

PROJECT = "msba405-nyc-mobility"
REGION = "us-west1"
CLUSTER = "nyc-mobility-cluster"
BUCKET = "gs://msba405-nyc-mobility-data"
SCRIPTS = f"{BUCKET}/scripts"

default_args = {
    "owner": "kartikeya",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}

def make_pyspark_job(script_path):
    return {
        "reference": {"project_id": PROJECT},
        "placement": {"cluster_name": CLUSTER},
        "pyspark_job": {"main_python_file_uri": script_path},
    }

def rollback(**context):
    print("Pipeline failed — rolling back...")
    subprocess.run(["gsutil", "-m", "rm", "-rf", f"{BUCKET}/processed/"], check=False)
    subprocess.run(["gsutil", "-m", "rm", "-rf", f"{BUCKET}/output/"], check=False)
    subprocess.run([
        "/home/kartikeya_mandhar511/bin/snowsql", "-c", "nyc_mobility", "-q",
        "USE DATABASE nyc_mobility; "
        "USE SCHEMA analytics; "
        "TRUNCATE TABLE fact_hourly_mobility; "
        "TRUNCATE TABLE hvfhv_agg_full; "
        "TRUNCATE TABLE mta_agg_full; "
        "TRUNCATE TABLE noaa_clean;"
    ], check=False)
    print("Rollback complete.")

def load_snowflake(**context):
    result = subprocess.run([
        "/home/kartikeya_mandhar511/bin/snowsql", "-c", "nyc_mobility", "-q",
        "USE DATABASE nyc_mobility; "
        "USE SCHEMA analytics; "
        "USE WAREHOUSE COMPUTE_WH; "
        "TRUNCATE TABLE fact_hourly_mobility; "
        "TRUNCATE TABLE hvfhv_agg_full; "
        "TRUNCATE TABLE mta_agg_full; "
        "TRUNCATE TABLE noaa_clean; "
        "COPY INTO fact_hourly_mobility "
        "FROM @gcs_stage/fact_hourly_mobility/ "
        "FILE_FORMAT = parquet_format "
        "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
        "PATTERN = '.*\\.snappy\\.parquet' "
        "PURGE = FALSE; "
        "COPY INTO hvfhv_agg_full "
        "FROM @gcs_stage/hvfhv_agg_full/ "
        "FILE_FORMAT = parquet_format "
        "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
        "PATTERN = '.*\\.snappy\\.parquet' "
        "PURGE = FALSE; "
        "COPY INTO mta_agg_full "
        "FROM @gcs_stage/mta_agg_full/ "
        "FILE_FORMAT = parquet_format "
        "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
        "PATTERN = '.*\\.snappy\\.parquet' "
        "PURGE = FALSE; "
        "COPY INTO noaa_clean "
        "FROM @gcs_stage/noaa_clean/ "
        "FILE_FORMAT = parquet_format "
        "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
        "PATTERN = '.*\\.snappy\\.parquet' "
        "PURGE = FALSE;"
    ], capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Snowflake load failed: {result.stderr}")
    print(result.stdout)

with DAG(
    dag_id="nyc_mobility_pipeline",
    default_args=default_args,
    description="NYC Congestion Pricing ETL Pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["msba405"],
) as dag:

    etl = DataprocSubmitJobOperator(
        task_id="etl_pipeline",
        job=make_pyspark_job(f"{SCRIPTS}/test_dataproc.py"),
        region=REGION,
        project_id=PROJECT,
    )

    build_fact = DataprocSubmitJobOperator(
        task_id="build_fact_table",
        job=make_pyspark_job(f"{SCRIPTS}/build_fact.py"),
        region=REGION,
        project_id=PROJECT,
    )

    viz = DataprocSubmitJobOperator(
        task_id="descriptive_viz",
        job=make_pyspark_job(f"{SCRIPTS}/viz_dataproc.py"),
        region=REGION,
        project_id=PROJECT,
    )

    extended = DataprocSubmitJobOperator(
        task_id="extended_analysis",
        job=make_pyspark_job(f"{SCRIPTS}/test2_dataproc.py"),
        region=REGION,
        project_id=PROJECT,
    )

    viz2 = DataprocSubmitJobOperator(
        task_id="extended_viz",
        job=make_pyspark_job(f"{SCRIPTS}/viz2_dataproc.py"),
        region=REGION,
        project_id=PROJECT,
    )

    snowflake = PythonOperator(
        task_id="load_snowflake",
        python_callable=load_snowflake,
    )

    rollback_task = PythonOperator(
        task_id="rollback",
        python_callable=rollback,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    etl >> build_fact >> viz >> extended >> viz2 >> snowflake
    [etl, build_fact, viz, extended, viz2, snowflake] >> rollback_task

