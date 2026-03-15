#!/bin/bash
# ============================================================
# NYC Mobility Pipeline - GCP One-Time Setup
# Run this script from your local machine with gcloud installed
# and authenticated to your GCP project.
# ============================================================

PROJECT="msba405-nyc-mobility"
REGION="us-west1"
ZONE="us-west1-a"
BUCKET="gs://msba405-nyc-mobility-data"
VM_NAME="airflow-vm"
VM_ZONE="us-west1-b"

# ============================================================
# 1. CREATE GCS BUCKET
# ============================================================
gsutil mb -p $PROJECT -l $REGION $BUCKET

# Create folder structure
gsutil mkdir $BUCKET/raw/
gsutil mkdir $BUCKET/raw/hvfhv/
gsutil mkdir $BUCKET/raw/mta/
gsutil mkdir $BUCKET/raw/noaa/
gsutil mkdir $BUCKET/raw/lookup/
gsutil mkdir $BUCKET/processed/
gsutil mkdir $BUCKET/scripts/
gsutil mkdir $BUCKET/output/

# ============================================================
# 2. UPLOAD RAW DATA
# Download from sources listed in data/sources.md
# then upload to GCS:
# gsutil -m cp <local_hvfhv_files> $BUCKET/raw/hvfhv/
# gsutil -m cp <local_mta_files>   $BUCKET/raw/mta/
# gsutil -m cp <local_noaa_files>  $BUCKET/raw/noaa/
# gsutil cp taxi_zone_lookup.csv   $BUCKET/raw/lookup/
# ============================================================

# ============================================================
# 3. UPLOAD PIPELINE SCRIPTS TO GCS
# ============================================================
gsutil cp scripts/test_dataproc.py  $BUCKET/scripts/
gsutil cp scripts/build_fact.py     $BUCKET/scripts/
gsutil cp scripts/viz_dataproc.py   $BUCKET/scripts/
gsutil cp scripts/test2_dataproc.py $BUCKET/scripts/
gsutil cp scripts/viz2_dataproc.py  $BUCKET/scripts/
gsutil cp scripts/verify.py         $BUCKET/scripts/
gsutil cp scripts/install_deps.sh   $BUCKET/scripts/

# ============================================================
# 4. CREATE DATAPROC CLUSTER
# ============================================================
gcloud dataproc clusters create nyc-mobility-cluster \
  --region=$REGION \
  --zone=$ZONE \
  --project=$PROJECT \
  --master-machine-type=e2-standard-2 \
  --worker-machine-type=e2-standard-2 \
  --num-workers=2 \
  --master-boot-disk-size=50GB \
  --worker-boot-disk-size=50GB \
  --image-version=2.1-debian11 \
  --optional-components=JUPYTER \
  --initialization-actions=$BUCKET/scripts/install_deps.sh \
  --max-idle=0

# ============================================================
# 5. CREATE AIRFLOW VM
# ============================================================
gcloud compute instances create $VM_NAME \
  --project=$PROJECT \
  --zone=$VM_ZONE \
  --machine-type=e2-small \
  --image-family=debian-11 \
  --image-project=debian-cloud \
  --boot-disk-size=20GB \
  --scopes=cloud-platform

# Open port 8080 for Airflow UI
gcloud compute firewall-rules create airflow-webserver \
  --project=$PROJECT \
  --allow=tcp:8080 \
  --target-tags=airflow-vm \
  --description="Airflow webserver"

gcloud compute instances add-tags $VM_NAME \
  --project=$PROJECT \
  --zone=$VM_ZONE \
  --tags=airflow-vm

# ============================================================
# 6. SSH INTO VM AND SET UP AIRFLOW
# Run these commands manually inside the VM after SSH:
# ============================================================
# sudo apt-get update && sudo apt-get install -y python3-pip python3-venv
# python3 -m venv ~/airflow_env
# source ~/airflow_env/bin/activate
# pip install apache-airflow==2.8.1
# pip install apache-airflow-providers-google
# airflow db init
# airflow users create --username admin --password admin123 \
#   --firstname Admin --lastname User --role Admin --email admin@example.com
# airflow connections add google_cloud_default \
#   --conn-type google_cloud_platform \
#   --conn-extra '{"project": "msba405-nyc-mobility"}'
# mkdir -p ~/airflow/dags
# Copy nyc_mobility_pipeline.py to ~/airflow/dags/
# airflow webserver -D
# airflow scheduler -D

# ============================================================
# 7. INSTALL SNOWSQL ON VM
# ============================================================
# curl -O https://sfc-repo.snowflakecomputing.com/snowsql/bootstrap/1.2/linux_x86_64/snowsql-1.2.32-linux_x86_64.bash
# bash snowsql-1.2.32-linux_x86_64.bash
# Configure ~/.snowsql/config with your Snowflake account credentials



#!/bin/bash
# ============================================================
# NYC Mobility Pipeline - GCP One-Time Setup
# Run this script from your local machine with gcloud installed
# and authenticated to your GCP project.
# ============================================================

PROJECT="msba405-nyc-mobility"
REGION="us-west1"
ZONE="us-west1-a"
BUCKET="gs://msba405-nyc-mobility-data"
VM_NAME="airflow-vm"
VM_ZONE="us-west1-b"

# ============================================================
# 1. CREATE GCS BUCKET
# ============================================================
gsutil mb -p $PROJECT -l $REGION $BUCKET

# Create folder structure
gsutil mkdir $BUCKET/raw/
gsutil mkdir $BUCKET/raw/hvfhv/
gsutil mkdir $BUCKET/raw/mta/
gsutil mkdir $BUCKET/raw/noaa/
gsutil mkdir $BUCKET/raw/lookup/
gsutil mkdir $BUCKET/processed/
gsutil mkdir $BUCKET/scripts/
gsutil mkdir $BUCKET/output/

# ============================================================
# 2. UPLOAD RAW DATA
# Download from sources listed in data/sources.md
# then upload to GCS:
# gsutil -m cp <local_hvfhv_files> $BUCKET/raw/hvfhv/
# gsutil -m cp <local_mta_files>   $BUCKET/raw/mta/
# gsutil -m cp <local_noaa_files>  $BUCKET/raw/noaa/
# gsutil cp taxi_zone_lookup.csv   $BUCKET/raw/lookup/
# ============================================================

# ============================================================
# 3. UPLOAD PIPELINE SCRIPTS TO GCS
# ============================================================
gsutil cp scripts/test_dataproc.py  $BUCKET/scripts/
gsutil cp scripts/build_fact.py     $BUCKET/scripts/
gsutil cp scripts/viz_dataproc.py   $BUCKET/scripts/
gsutil cp scripts/test2_dataproc.py $BUCKET/scripts/
gsutil cp scripts/viz2_dataproc.py  $BUCKET/scripts/
gsutil cp scripts/verify.py         $BUCKET/scripts/
gsutil cp scripts/install_deps.sh   $BUCKET/scripts/

# ============================================================
# 4. CREATE DATAPROC CLUSTER
# ============================================================
gcloud dataproc clusters create nyc-mobility-cluster \
  --region=$REGION \
  --zone=$ZONE \
  --project=$PROJECT \
  --master-machine-type=e2-standard-2 \
  --worker-machine-type=e2-standard-2 \
  --num-workers=2 \
  --master-boot-disk-size=50GB \
  --worker-boot-disk-size=50GB \
  --image-version=2.1-debian11 \
  --optional-components=JUPYTER \
  --initialization-actions=$BUCKET/scripts/install_deps.sh \
  --max-idle=0

# ============================================================
# 5. CREATE AIRFLOW VM
# ============================================================
gcloud compute instances create $VM_NAME \
  --project=$PROJECT \
  --zone=$VM_ZONE \
  --machine-type=e2-small \
  --image-family=debian-11 \
  --image-project=debian-cloud \
  --boot-disk-size=20GB \
  --scopes=cloud-platform

# Open port 8080 for Airflow UI
gcloud compute firewall-rules create airflow-webserver \
  --project=$PROJECT \
  --allow=tcp:8080 \
  --target-tags=airflow-vm \
  --description="Airflow webserver"

gcloud compute instances add-tags $VM_NAME \
  --project=$PROJECT \
  --zone=$VM_ZONE \
  --tags=airflow-vm

# ============================================================
# 6. SSH INTO VM AND SET UP AIRFLOW
# Run these commands manually inside the VM after SSH:
# ============================================================
# sudo apt-get update && sudo apt-get install -y python3-pip python3-venv
# python3 -m venv ~/airflow_env
# source ~/airflow_env/bin/activate
# pip install apache-airflow==2.8.1
# pip install apache-airflow-providers-google
# airflow db init
# airflow users create --username admin --password admin123 \
#   --firstname Admin --lastname User --role Admin --email admin@example.com
# airflow connections add google_cloud_default \
#   --conn-type google_cloud_platform \
#   --conn-extra '{"project": "msba405-nyc-mobility"}'
# mkdir -p ~/airflow/dags
# Copy nyc_mobility_pipeline.py to ~/airflow/dags/
# airflow webserver -D
# airflow scheduler -D

# ============================================================
# 7. INSTALL SNOWSQL ON VM
# ============================================================
# curl -O https://sfc-repo.snowflakecomputing.com/snowsql/bootstrap/1.2/linux_x86_64/snowsql-1.2.32-linux_x86_64.bash
# bash snowsql-1.2.32-linux_x86_64.bash
# Configure ~/.snowsql/config with your Snowflake account credentials#!/bin/bash
# ============================================================
# NYC Mobility Pipeline - GCP One-Time Setup
# Run this script from your local machine with gcloud installed
# and authenticated to your GCP project.
# ============================================================

PROJECT="msba405-nyc-mobility"
REGION="us-west1"
ZONE="us-west1-a"
BUCKET="gs://msba405-nyc-mobility-data"
VM_NAME="airflow-vm"
VM_ZONE="us-west1-b"

# ============================================================
# 1. CREATE GCS BUCKET
# ============================================================
gsutil mb -p $PROJECT -l $REGION $BUCKET

# Create folder structure
gsutil mkdir $BUCKET/raw/
gsutil mkdir $BUCKET/raw/hvfhv/
gsutil mkdir $BUCKET/raw/mta/
gsutil mkdir $BUCKET/raw/noaa/
gsutil mkdir $BUCKET/raw/lookup/
gsutil mkdir $BUCKET/processed/
gsutil mkdir $BUCKET/scripts/
gsutil mkdir $BUCKET/output/

# ============================================================
# 2. UPLOAD RAW DATA
# Download from sources listed in data/sources.md
# then upload to GCS:
# gsutil -m cp <local_hvfhv_files> $BUCKET/raw/hvfhv/
# gsutil -m cp <local_mta_files>   $BUCKET/raw/mta/
# gsutil -m cp <local_noaa_files>  $BUCKET/raw/noaa/
# gsutil cp taxi_zone_lookup.csv   $BUCKET/raw/lookup/
# ============================================================

# ============================================================
# 3. UPLOAD PIPELINE SCRIPTS TO GCS
# ============================================================
gsutil cp scripts/test_dataproc.py  $BUCKET/scripts/
gsutil cp scripts/build_fact.py     $BUCKET/scripts/
gsutil cp scripts/viz_dataproc.py   $BUCKET/scripts/
gsutil cp scripts/test2_dataproc.py $BUCKET/scripts/
gsutil cp scripts/viz2_dataproc.py  $BUCKET/scripts/
gsutil cp scripts/verify.py         $BUCKET/scripts/
gsutil cp scripts/install_deps.sh   $BUCKET/scripts/

# ============================================================
# 4. CREATE DATAPROC CLUSTER
# ============================================================
gcloud dataproc clusters create nyc-mobility-cluster \
  --region=$REGION \
  --zone=$ZONE \
  --project=$PROJECT \
  --master-machine-type=e2-standard-2 \
  --worker-machine-type=e2-standard-2 \
  --num-workers=2 \
  --master-boot-disk-size=50GB \
  --worker-boot-disk-size=50GB \
  --image-version=2.1-debian11 \
  --optional-components=JUPYTER \
  --initialization-actions=$BUCKET/scripts/install_deps.sh \
  --max-idle=0

# ============================================================
# 5. CREATE AIRFLOW VM
# ============================================================
gcloud compute instances create $VM_NAME \
  --project=$PROJECT \
  --zone=$VM_ZONE \
  --machine-type=e2-small \
  --image-family=debian-11 \
  --image-project=debian-cloud \
  --boot-disk-size=20GB \
  --scopes=cloud-platform

# Open port 8080 for Airflow UI
gcloud compute firewall-rules create airflow-webserver \
  --project=$PROJECT \
  --allow=tcp:8080 \
  --target-tags=airflow-vm \
  --description="Airflow webserver"

gcloud compute instances add-tags $VM_NAME \
  --project=$PROJECT \
  --zone=$VM_ZONE \
  --tags=airflow-vm

# ============================================================
# 6. SSH INTO VM AND SET UP AIRFLOW
# Run these commands manually inside the VM after SSH:
# ============================================================
# sudo apt-get update && sudo apt-get install -y python3-pip python3-venv
# python3 -m venv ~/airflow_env
# source ~/airflow_env/bin/activate
# pip install apache-airflow==2.8.1
# pip install apache-airflow-providers-google
# airflow db init
# airflow users create --username admin --password admin123 \
#   --firstname Admin --lastname User --role Admin --email admin@example.com
# airflow connections add google_cloud_default \
#   --conn-type google_cloud_platform \
#   --conn-extra '{"project": "msba405-nyc-mobility"}'
# mkdir -p ~/airflow/dags
# Copy nyc_mobility_pipeline.py to ~/airflow/dags/
# airflow webserver -D
# airflow scheduler -D

# ============================================================
# 7. INSTALL SNOWSQL ON VM
# ============================================================
# curl -O https://sfc-repo.snowflakecomputing.com/snowsql/bootstrap/1.2/linux_x86_64/snowsql-1.2.32-linux_x86_64.bash
# bash snowsql-1.2.32-linux_x86_64.bash
# Configure ~/.snowsql/config with your Snowflake account credentials


# ============================================================
# 8. ASSIGN STATIC EXTERNAL IP TO AIRFLOW VM
# ============================================================
gcloud compute addresses create airflow-static-ip \
  --region=$REGION \
  --project=$PROJECT

gcloud compute instances delete-access-config $VM_NAME \
  --access-config-name="external-nat" \
  --zone=$VM_ZONE \
  --project=$PROJECT

gcloud compute instances add-access-config $VM_NAME \
  --access-config-name="external-nat" \
  --address=$(gcloud compute addresses describe airflow-static-ip --region=$REGION --format='get(address)') \
  --zone=$VM_ZONE \
  --project=$PROJECT

# Print the static IP
echo "Airflow UI available at:"
gcloud compute addresses describe airflow-static-ip --region=$REGION --format='get(address)'


# ============================================================
# SECTION 4: AIRFLOW VM PROVISIONING
# VM: airflow-vm
# Zone: us-west1-b
# Machine: e2-small (2 vCPU, 2GB RAM) — sufficient for Airflow + scheduler
# Static IP: 8.229.177.202 (assigned in Section 6)
# ============================================================

# Create VM
gcloud compute instances create airflow-vm \
  --zone=us-west1-b \
  --machine-type=e2-small \
  --image-family=debian-11 \
  --image-project=debian-cloud \
  --scopes=cloud-platform \
  --tags=airflow \
  --project=$PROJECT

# Open port 8080 for Airflow webserver
gcloud compute firewall-rules create airflow-webserver \
  --project=$PROJECT \
  --allow=tcp:8080 \
  --target-tags=airflow \
  --description="Airflow webserver"

# ============================================================
# SECTION 5: AIRFLOW INSTALLATION ON VM
# Run these commands after SSH'ing into the VM
# ssh: gcloud compute ssh kartikeya_mandhar511@airflow-vm --zone=us-west1-b --project=$PROJECT
# ============================================================

# Install Python, create virtualenv, install Airflow and providers
sudo apt-get update -y && \
sudo apt-get install -y python3-pip python3-venv && \
python3 -m venv ~/airflow_env && \
source ~/airflow_env/bin/activate && \
pip install --upgrade pip && \
pip install \
  "apache-airflow==2.8.1" \
  "apache-airflow-providers-google==10.13.1" \
  apache-airflow-providers-snowflake \
  snowflake-connector-python && \
airflow db init

# Fix flask-session compatibility issue
pip install "flask-session==0.5.0" && airflow db migrate

# Create admin user
airflow users create \
  --username admin \
  --firstname Kartikeya \
  --lastname Mandhar \
  --role Admin \
  --email [REDACTED] \
  --password admin123

# Create DAGs directory
mkdir -p ~/airflow/dags

# Register GCP connection (uses VM's default service account credentials)
airflow connections add google_cloud_default \
  --conn-type google_cloud_platform \
  --conn-extra '{"project": "msba405-nyc-mobility", "num_retries": 3}'

# ============================================================
# SECTION 6: SNOWSQL INSTALLATION ON VM
# snowsql is used by the load_snowflake and rollback tasks
# Connection profile stored in ~/.snowsql/config (credentials redacted)
# ============================================================

# Download and install snowsql
curl -O https://sfc-repo.snowflakecomputing.com/snowsql/bootstrap/1.2/linux_x86_64/snowsql-1.2.32-linux_x86_64.bash
bash snowsql-1.2.32-linux_x86_64.bash

# Verify installation
source ~/.profile && snowsql --version
# snowsql path: /home/kartikeya_mandhar511/bin/snowsql

# Configure Snowflake connection profile
mkdir -p ~/.snowsql && cat > ~/.snowsql/config << 'EOF'
[connections.nyc_mobility]
accountname = MTB23973
username = [REDACTED]
password = [REDACTED]
dbname = nyc_mobility
schemaname = analytics
warehousename = COMPUTE_WH
EOF

# Test connection
snowsql -c nyc_mobility -q "SELECT CURRENT_USER(), CURRENT_DATABASE();"

# ============================================================
# SECTION 7: DAG DEPLOYMENT — ITERATION 1
# First version used DataprocSubmitPySparkJobOperator and
# hardcoded Snowflake credentials directly in the DAG.
# This was replaced in iteration 2 with the snowsql config profile.
# Credentials have been redacted from this documentation.
# ============================================================

# NOTE: Iteration 1 DAG is preserved in local_analyses/ for reference.
# It used:
#   - DataprocSubmitPySparkJobOperator (deprecated, replaced by DataprocSubmitJobOperator)
#   - Hardcoded SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD in DAG file
#   - schedule_interval=None (old syntax, replaced by schedule=None)

# ============================================================
# SECTION 8: DAG DEPLOYMENT — ITERATION 2 (FINAL)
# Uses DataprocSubmitJobOperator + snowsql config profile
# No credentials in DAG file — uses ~/.snowsql/config
# This is the version in dags/nyc_mobility_pipeline.py
# ============================================================

# Replace snowsql path to use absolute path (required since Airflow
# runs in a virtualenv that doesn't have ~/bin in PATH)
sed -i "s|\"snowsql\"|\"$HOME/bin/snowsql\"|g" ~/airflow/dags/nyc_mobility_pipeline.py

# Verify no import errors
airflow dags list-import-errors | grep nyc_mobility

# ============================================================
# SECTION 9: STATIC IP ASSIGNMENT
# Assigned static IP so Airflow webserver URL never changes
# Static IP: 8.229.177.202
# ============================================================

# Reserve static IP in us-west1
gcloud compute addresses create airflow-static-ip \
  --region=us-west1 \
  --project=$PROJECT

# Remove existing ephemeral IP
gcloud compute instances delete-access-config airflow-vm \
  --access-config-name="external-nat" \
  --zone=us-west1-b \
  --project=$PROJECT

# Assign static IP to VM
gcloud compute instances add-access-config airflow-vm \
  --access-config-name="external-nat" \
  --address=$(gcloud compute addresses describe airflow-static-ip --region=us-west1 --format='get(address)') \
  --zone=us-west1-b \
  --project=$PROJECT

# Verify
gcloud compute addresses describe airflow-static-ip --region=us-west1 --format='get(address)'
# Output: 8.229.177.202

# ============================================================
# SECTION 10: STARTING AIRFLOW (run on VM after any restart)
# ============================================================

source ~/airflow_env/bin/activate && airflow webserver -D && airflow scheduler -D

# Verify processes are running
ps aux | grep airflow | grep -v grep

# Verify external IP
curl ifconfig.me
# Should return: 8.229.177.202

# ============================================================
# SECTION 11: TRIGGERING THE PIPELINE
# Run from any machine with gcloud CLI configured
# ============================================================

gcloud compute ssh kartikeya_mandhar511@airflow-vm \
  --zone=us-west1-b \
  --project=msba405-nyc-mobility \
  --command="source ~/airflow_env/bin/activate && airflow webserver -D && airflow scheduler -D && sleep 10 && airflow dags trigger nyc_mobility_pipeline"


# Verify executor config
grep "executor" ~/airflow/airflow.cfg | head -3


# Check DAG run states
# airflow dags list-runs -d nyc_mobility_pipeline

# Check task states for a specific run
# airflow tasks states-for-dag-run nyc_mobility_pipeline <run_id>

# Clear all task instances for a DAG (resets for fresh trigger)
# airflow tasks clear nyc_mobility_pipeline --yes

# Kill stuck queued runs via Python (when airflow db shell unavailable)
# python3 - <<'EOF'
# import sqlite3
# conn = sqlite3.connect('/home/kartikeya_mandhar511/airflow/airflow.db')
# conn.execute("UPDATE dag_run SET state='failed' WHERE dag_id='nyc_mobility_pipeline' AND state='queued'")
# conn.execute("UPDATE task_instance SET state='failed' WHERE dag_id='nyc_mobility_pipeline' AND state IN ('queued','scheduled')")
# conn.commit()
# conn.close()
# print("Done")
# EOF

# Restart scheduler if runs stay queued
# pkill -f "airflow scheduler"
# sleep 3
# airflow scheduler -D

# View scheduler logs for a specific DAG
# tail -50 ~/airflow/logs/scheduler/latest/nyc_mobility_pipeline.py.log