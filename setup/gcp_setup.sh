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
