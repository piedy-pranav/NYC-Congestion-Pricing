set -euo pipefail

# ── COLORS FOR OUTPUT ──────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# ── CONFIG ─────────────────────────────────────────────────────
BUCKET="gs://msba405-nyc-mobility-data"
SNOWSQL_CONN="nyc_mobility"
LOCAL_PROCESSED="data/processed_local"
LOCAL_OUTPUT="data/output_local"
SCRIPTS_DIR="local"

# ── LOGGING ────────────────────────────────────────────────────
log()  { echo -e "${BLUE}[$(date '+%H:%M:%S')]${NC} $1"; }
ok()   { echo -e "${GREEN}[$(date '+%H:%M:%S')] ✓ $1${NC}"; }
warn() { echo -e "${YELLOW}[$(date '+%H:%M:%S')] ⚠ $1${NC}"; }
fail() { echo -e "${RED}[$(date '+%H:%M:%S')] ✗ $1${NC}"; }

# ── ROLLBACK ───────────────────────────────────────────────────
rollback() {
    fail "Pipeline failed at step: $1"
    warn "Rolling back — cleaning local processed and output directories..."
    rm -rf "$LOCAL_PROCESSED"
    rm -rf "$LOCAL_OUTPUT"
    ok "Local rollback complete. data/raw/ is untouched."
    exit 1
}

# ── PREREQUISITE CHECKS ────────────────────────────────────────
echo ""
echo "============================================================"
echo "  NYC Congestion Pricing — Local Pipeline"
echo "  MSBA 405 Team 11 | UCLA Anderson"
echo "============================================================"
echo ""
log "Checking prerequisites..."

# Python version
PYTHON_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
ok "Python $PYTHON_VERSION"

# Java
if ! command -v java &> /dev/null; then
    fail "Java not found. Spark requires Java 11 or 17."
    fail "Install: brew install openjdk@17  (macOS) or apt install openjdk-17-jdk (Linux)"
    exit 1
fi
JAVA_VERSION=$(java -version 2>&1 | head -1 | awk -F'"' '{print $2}' | cut -d. -f1)
ok "Java $JAVA_VERSION"

# PySpark
if ! python3 -c "import pyspark" 2>/dev/null; then
    fail "PySpark not found. Run: pip install -r requirements.txt"
    exit 1
fi
ok "PySpark installed"

# geopandas
if ! python3 -c "import geopandas" 2>/dev/null; then
    fail "geopandas not found. Run: pip install -r requirements.txt"
    exit 1
fi
ok "geopandas installed"

# statsmodels
if ! python3 -c "import statsmodels" 2>/dev/null; then
    fail "statsmodels not found. Run: pip install -r requirements.txt"
    exit 1
fi
ok "statsmodels installed"

# snowsql
if ! command -v snowsql &> /dev/null && [ ! -f "$HOME/bin/snowsql" ]; then
    fail "snowsql not found. Install from: https://docs.snowflake.com/en/user-guide/snowsql-install-config"
    exit 1
fi
SNOWSQL_BIN=$(command -v snowsql 2>/dev/null || echo "$HOME/bin/snowsql")
ok "snowsql found at $SNOWSQL_BIN"

# gcloud
if ! command -v gcloud &> /dev/null; then
    fail "gcloud CLI not found. Required for GCS upload."
    fail "Install: https://cloud.google.com/sdk/docs/install"
    exit 1
fi
ok "gcloud CLI found"
warn "GCS access requires your Google account to have Storage Object Admin"
warn "on gs://msba405-nyc-mobility-data. Contact the team to be added to IAM."

# Check data/raw exists and is populated
if [ ! -d "data/raw/hvfhv" ] || [ -z "$(ls data/raw/hvfhv/*.parquet 2>/dev/null)" ]; then
    fail "data/raw/hvfhv/ is empty or missing. Raw HVFHV parquet files required."
    fail "Download: gcloud storage cp -r gs://msba405-nyc-mobility-data/raw/ data/raw/"
    exit 1
fi
ok "data/raw/ populated"

# Check local scripts exist
for script in test.py build_fact.py viz.py test2.py viz2.py; do
    if [ ! -f "$SCRIPTS_DIR/$script" ]; then
        fail "Script not found: $SCRIPTS_DIR/$script"
        exit 1
    fi
done
ok "All pipeline scripts found in $SCRIPTS_DIR/"

# ── SETUP ──────────────────────────────────────────────────────
echo ""
log "Setting up output directories..."
mkdir -p data/processed_local
mkdir -p data/output_local/plots
mkdir -p data/output_local/tables
ok "Directories ready"

START_TIME=$(date +%s)

# ── STEP 1: ETL ────────────────────────────────────────────────
echo ""
echo "------------------------------------------------------------"
log "STEP 1/6: ETL Pipeline (test.py)"
log "Processing HVFHV, MTA, NOAA data and building fact table..."
echo "------------------------------------------------------------"
python3 "$SCRIPTS_DIR/test.py" || rollback "ETL (test.py)"
ok "ETL complete"

# ── STEP 2: BUILD FACT TABLE ───────────────────────────────────
echo ""
echo "------------------------------------------------------------"
log "STEP 2/6: Build Fact Table (build_fact.py)"
log "Joining HVFHV + MTA + NOAA into fact_hourly_mobility..."
echo "------------------------------------------------------------"
python3 "$SCRIPTS_DIR/build_fact.py" || rollback "Build Fact (build_fact.py)"
ok "Fact table built"

# ── STEP 3: DESCRIPTIVE VIZ ────────────────────────────────────
echo ""
echo "------------------------------------------------------------"
log "STEP 3/6: Descriptive Visualizations (viz.py)"
log "Generating 8 exploratory plots..."
echo "------------------------------------------------------------"
python3 "$SCRIPTS_DIR/viz.py" || rollback "Descriptive Viz (viz.py)"
ok "Descriptive plots saved to data/output/plots/"

# ── STEP 4: EXTENDED ANALYSIS ──────────────────────────────────
echo ""
echo "------------------------------------------------------------"
log "STEP 4/6: Extended Analysis (test2.py)"
log "Running DiD, platform asymmetry, fare passthrough, spillover..."
echo "------------------------------------------------------------"
python3 "$SCRIPTS_DIR/test2.py" || rollback "Extended Analysis (test2.py)"
ok "Extended analysis complete"

# ── STEP 5: EXTENDED VIZ ───────────────────────────────────────
echo ""
echo "------------------------------------------------------------"
log "STEP 5/6: Extended Visualizations (viz2.py)"
log "Generating fixed scatter, small multiples, diverging bar..."
echo "------------------------------------------------------------"
python3 "$SCRIPTS_DIR/viz2.py" || rollback "Extended Viz (viz2.py)"
ok "Extended plots saved to data/output/plots/"

# ── STEP 6: UPLOAD TO GCS + LOAD SNOWFLAKE ─────────────────────
echo ""
echo "------------------------------------------------------------"
log "STEP 6/6: Upload to GCS and load Snowflake"
echo "------------------------------------------------------------"

log "Uploading processed parquets to GCS..."
gcloud storage cp -r data/processed_local/* "$BUCKET/processed_local/" || rollback "GCS Upload"
ok "Processed data uploaded to $BUCKET/processed_local/"

log "Running Snowflake setup (database, schema, warehouse, storage integration)..."
"$SNOWSQL_BIN" -c "$SNOWSQL_CONN" -f snowflake/setup.sql || rollback "Snowflake Setup"
ok "Snowflake setup complete"

log "Creating tables and loading data from GCS stage..."
"$SNOWSQL_BIN" -c "$SNOWSQL_CONN" -f snowflake/schema_local.sql || rollback "Snowflake Schema + Load"
ok "Snowflake tables created and loaded"

log "Creating analytical views..."
"$SNOWSQL_BIN" -c "$SNOWSQL_CONN" -f snowflake/views.sql || rollback "Snowflake Views"
ok "Snowflake views created"

# ── SUMMARY ────────────────────────────────────────────────────
END_TIME=$(date +%s)
ELAPSED=$(( END_TIME - START_TIME ))
MINUTES=$(( ELAPSED / 60 ))
SECONDS=$(( ELAPSED % 60 ))

echo ""
echo "============================================================"
ok "PIPELINE COMPLETE"
echo -e "${GREEN}  Time elapsed: ${MINUTES}m ${SECONDS}s${NC}"
echo ""
echo "  Outputs:"
echo "    Plots:      data/output_local/plots/"
echo "    Tables:     data/output_local/tables/"
echo "    Processed:  data/processed_local/"
echo "    GCS:        $BUCKET/processed_local/"
echo "    Snowflake:  MTB23973.snowflakecomputing.com"
echo "                Database: nyc_mobility | Schema: analytics"
echo "============================================================"
echo ""