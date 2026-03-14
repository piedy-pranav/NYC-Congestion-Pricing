# Data Sources

All raw data must be downloaded and uploaded to GCS before running the pipeline.
See setup/gcp_setup.sh for upload instructions.

## Datasets

| Dataset | Source | Format | Size | Date Range |
|---|---|---|---|---|
| TLC HVFHV Trip Records | NYC TLC / AWS Open Data | Parquet | ~18GB | Jan 2024 – Aug 2025 |
| MTA Hourly Ridership | MTA Open Data Portal | CSV | ~500MB | Jan 2024 – Aug 2025 |
| NOAA Weather | NOAA ISD | CSV | ~50MB | Jan 2024 – Aug 2025 |
| NYC Taxi Zone Lookup | NYC TLC | CSV | <1MB | Static |

## Download Links

### TLC HVFHV Trip Records
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
Download all HVFHV (High Volume For-Hire Vehicle) parquet files for Jan 2024 – Aug 2025.
AWS mirror: s3://nyc-tlc/trip data/

### MTA Hourly Ridership
https://data.ny.gov/Transportation/MTA-Hourly-Ridership-Beginning-February-2022/wujg-7c2s
Export as CSV. Filter to Jan 2024 – Aug 2025.

### NOAA Weather (JFK + LGA stations)
https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily
Station IDs: USW00094789 (JFK), USW00014732 (LGA)

### NYC Taxi Zone Lookup
https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
Upload to: gs://msba405-nyc-mobility-data/raw/lookup/taxi_zone_lookup.csv

## GCS Folder Structure
```
gs://msba405-nyc-mobility-data/
├── raw/
│   ├── hvfhv/        ← TLC parquet files
│   ├── mta/          ← MTA CSV files
│   ├── noaa/         ← NOAA CSV files
│   └── lookup/       ← taxi_zone_lookup.csv
├── processed/        ← written by Spark jobs
├── scripts/          ← pipeline scripts
└── output/           ← visualizations and CSVs
```
