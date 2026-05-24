#!/bin/bash
set -euo pipefail

LOG_DIR="/opt/spark/logs/pipeline"
mkdir -p "$LOG_DIR"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
LOG_FILE="$LOG_DIR/pipeline_${TIMESTAMP}.log"

SPARK_MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"
HDFS_BASE="${HDFS_URL:-hdfs://namenode:9000}/osm"
POSTGIS_URL="${POSTGIS_URL:-jdbc:postgresql://postgis:5432/osmdb}"
POSTGIS_USER="${POSTGIS_USER:-osmuser}"
POSTGIS_PASSWORD="${POSTGIS_PASSWORD:-osmpassword}"

INPUT_FILE="/osm-input/input.osm.pbf"
BBOX_MINX="-0.5"; BBOX_MINY="51.2"; BBOX_MAXX="0.5"; BBOX_MAXY="51.7"
ROAD_CLASS_MAX="4"
SAMPLE_MODE=false
SKIP_PARSE=false; SKIP_INDEX=false; SKIP_GRAPH=false; SKIP_EXPORT=false
REGION="london"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --input)       INPUT_FILE="$2"; shift 2 ;;
        --region)      REGION="$2"; shift 2 ;;
        --sample)      SAMPLE_MODE=true; shift ;;
        --skip-parse)  SKIP_PARSE=true; shift ;;
        --skip-index)  SKIP_INDEX=true; shift ;;
        --skip-graph)  SKIP_GRAPH=true; shift ;;
        --skip-export) SKIP_EXPORT=true; shift ;;
        --bbox)        read -r BBOX_MINX BBOX_MINY BBOX_MAXX BBOX_MAXY <<< "$2"; shift 2 ;;
        --road-class)  ROAD_CLASS_MAX="$2"; shift 2 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

log() {
    local level="$1"; shift
    local ts; ts=$(date '+%Y-%m-%d %H:%M:%S')
    echo "[$ts] [$level] $*"
    echo "[$ts] [$level] $*" >> "$LOG_FILE"
}

separator() { log "INFO" "============================================================"; }

wait_for_spark() {
    log "INFO" "Waiting for Spark Master..."
    local i
    for i in $(seq 1 30); do
        if curl -sf http://spark-master:8080 > /dev/null 2>&1; then
            log "INFO" "  Spark Master ready!"; return 0
        fi
        log "INFO" "  Attempt $i/30 - retrying in 5s..."; sleep 5
    done
    log "ERROR" "Spark Master not ready"; exit 1
}

wait_for_hdfs() {
    log "INFO" "Waiting for HDFS NameNode..."
    local i
    for i in $(seq 1 30); do
        if curl -sf http://namenode:9870 > /dev/null 2>&1; then
            log "INFO" "  HDFS ready!"; return 0
        fi
        log "INFO" "  Attempt $i/30 - retrying in 5s..."; sleep 5
    done
    log "ERROR" "HDFS not ready"; exit 1
}

wait_for_postgis() {
    log "INFO" "Waiting for PostGIS..."
    local i
    for i in $(seq 1 30); do
        if (echo > /dev/tcp/postgis/5432) 2>/dev/null; then
            log "INFO" "  PostGIS ready!"; return 0
        fi
        log "INFO" "  Attempt $i/30 - retrying in 5s..."; sleep 5
    done
    log "ERROR" "PostGIS not ready"; exit 1
}

setup_hdfs_dirs() {
    log "INFO" "Setting up HDFS directories..."
    for dir in osm osm/raw osm/indexed osm/graph; do
        curl -sf -X PUT "http://namenode:9870/webhdfs/v1/$dir?op=MKDIRS&user.name=root" > /dev/null 2>&1 || true
        log "INFO" "  /$dir ✓"
    done
}

generate_sample_data() {
    log "INFO" "Generating sample data for region: $REGION"
    python3 /opt/spark/sample-data/generate_sample_data.py \
        --output-dir /osm-input \
        --region "$REGION" \
        --n-roads 20000 \
        --format both \
        2>&1 | tee -a "$LOG_FILE" || true
    INPUT_FILE="/osm-input/input.osm"
    log "INFO" "Sample data generated: $INPUT_FILE"
}

spark_submit_job() {
    local job_name="$1"
    local script="$2"
    shift 2
    log "INFO" "Submitting: $job_name"
    local start_time; start_time=$(date +%s)

    # Find Sedona JAR from pip-installed package
    SEDONA_JAR=$(find /usr/local/lib /usr/lib -name "sedona*.jar" 2>/dev/null | head -1)
    PG_JAR=$(find /home/spark/.ivy2 /tmp/ivy2 -name "postgresql*.jar" 2>/dev/null | head -1)
    JARS_ARG=""
    [[ -n "$SEDONA_JAR" ]] && JARS_ARG="$SEDONA_JAR"
    [[ -n "$PG_JAR" ]] && JARS_ARG="$JARS_ARG,$PG_JAR"
    [[ -n "$JARS_ARG" ]] && JARS_PARAM="--jars $JARS_ARG" || JARS_PARAM=""

    /opt/spark/bin/spark-submit \
        --master "$SPARK_MASTER" \
        --deploy-mode client \
        --driver-memory 2g \
        --executor-memory 3g \
        --executor-cores 2 \
        $JARS_PARAM \
        --conf "spark.sql.shuffle.partitions=100" \
        --conf "spark.hadoop.fs.defaultFS=hdfs://namenode:9000" \
        --conf "spark.eventLog.enabled=false" \
        "$script" "$@" \
        2>&1 | tee -a "$LOG_FILE"

    local exit_code=${PIPESTATUS[0]}
    local duration=$(( $(date +%s) - start_time ))
    if [[ $exit_code -eq 0 ]]; then
        log "INFO" "  ✓ $job_name completed in ${duration}s"
    else
        log "ERROR" "  ✗ $job_name FAILED (exit=$exit_code)"; exit $exit_code
    fi
}

separator
log "INFO" "OSM Road Network Analysis Pipeline"
log "INFO" "  Timestamp: $TIMESTAMP | Spark: $SPARK_MASTER | HDFS: $HDFS_BASE"
separator

wait_for_spark
wait_for_hdfs
wait_for_postgis
setup_hdfs_dirs

if [[ "$SAMPLE_MODE" == "true" ]] || [[ ! -f "$INPUT_FILE" ]]; then
    log "INFO" "Generating sample data..."
    generate_sample_data
fi

PIPELINE_START=$(date +%s)

[[ "$SKIP_PARSE" == "false" ]] && { separator; log "INFO" "JOB 1: Parse OSM → HDFS Parquet"; separator
    spark_submit_job "Job1-ParseOSM" "/opt/spark/jobs/01_parse_osm_pbf.py" \
        --input "$INPUT_FILE" --output "$HDFS_BASE/raw"
} || log "INFO" "Skipping Job 1"

[[ "$SKIP_INDEX" == "false" ]] && { separator; log "INFO" "JOB 2: Spatial Index + PostGIS"; separator
    spark_submit_job "Job2-SpatialIndex" "/opt/spark/jobs/02_spatial_index_postgis.py" \
        --hdfs-input "$HDFS_BASE/raw" --hdfs-output "$HDFS_BASE/indexed" \
        --postgis-url "$POSTGIS_URL" --postgis-user "$POSTGIS_USER" --postgis-password "$POSTGIS_PASSWORD"
} || log "INFO" "Skipping Job 2"

[[ "$SKIP_GRAPH" == "false" ]] && { separator; log "INFO" "JOB 3: Graph Analysis"; separator
    spark_submit_job "Job3-GraphAnalysis" "/opt/spark/jobs/03_shortest_path_graph.py" \
        --hdfs-input "$HDFS_BASE/indexed" --hdfs-output "$HDFS_BASE/graph" \
        --postgis-url "$POSTGIS_URL" --postgis-user "$POSTGIS_USER" --postgis-password "$POSTGIS_PASSWORD" \
        --bbox-minx "$BBOX_MINX" --bbox-miny "$BBOX_MINY" --bbox-maxx "$BBOX_MAXX" --bbox-maxy "$BBOX_MAXY" \
        --road-class-max "$ROAD_CLASS_MAX" --sample-paths 200
} || log "INFO" "Skipping Job 3"

[[ "$SKIP_EXPORT" == "false" ]] && { separator; log "INFO" "JOB 4: Kepler Export"; separator
    spark_submit_job "Job4-KeplerExport" "/opt/spark/jobs/04_export_kepler.py" \
        --hdfs-input "$HDFS_BASE/indexed" --graph-input "$HDFS_BASE/graph" \
        --output-dir "/osm-output" \
        --postgis-url "$POSTGIS_URL" --postgis-user "$POSTGIS_USER" --postgis-password "$POSTGIS_PASSWORD" \
        --max-roads 50000
} || log "INFO" "Skipping Job 4"

TOTAL=$(( $(date +%s) - PIPELINE_START ))
separator
log "INFO" "✅ Pipeline complete! Time: ${TOTAL}s ($(( TOTAL/60 ))m $(( TOTAL%60 ))s)"
log "INFO" "  Kepler.gl → http://localhost:3000"
log "INFO" "  Superset  → http://localhost:8088  (admin/admin123)"
log "INFO" "  Spark UI  → http://localhost:8083"
log "INFO" "  HDFS UI   → http://localhost:9870"
separator