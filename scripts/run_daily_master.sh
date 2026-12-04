#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

export TZ=Asia/Jakarta
export PATH=/usr/local/bin:/usr/bin:/bin:$PATH

mkdir -p logs

exec 8>logs/master_daily.lock

flock -n 8 || {
    echo "Daily pipeline already running"
    exit 1
}

LOG="logs/master_daily_$(date +%F_%H%M%S).log"

exec > >(tee -a "$LOG") 2>&1

trap 'echo "MASTER PIPELINE FAILED: $(date)"' ERR

set -a
source .env
set +a

spark_job() {
    docker exec \
        -e HADOOP_USER_NAME=etl \
        -e ES_WRITER_PASSWORD \
        spark-master \
        /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --driver-memory 1g \
        --executor-memory 1g \
        --executor-cores 2 \
        --total-executor-cores 2 \
        --conf spark.sql.shuffle.partitions=4 \
        --conf spark.databricks.delta.snapshotPartitions=4 \
        --conf spark.hadoop.dfs.replication=2 \
        "/opt/jobs/$1"
}

echo "===== AIRWATCH DAILY MASTER ====="
echo "Started: $(date)"

docker info > /dev/null

CAMS_START=$(date -u -d '14 days ago' +%F)
CAMS_END=$(date -u -d 'yesterday' +%F)

WEATHER_START=$(date -u -d '21 days ago' +%F)
WEATHER_END=$(date -u -d '7 days ago' +%F)

if [[ "${1:-}" == "--dry-run" ]]; then

    echo "CAMS: $CAMS_START to $CAMS_END"
    echo "Weather: $WEATHER_START to $WEATHER_END"

    python3 collector/collect_cams_v4.py \
        --start "$CAMS_START" \
        --end "$CAMS_END" \
        --dry-run

    python3 collector/collect_weather.py \
        --start "$WEATHER_START" \
        --end "$WEATHER_END" \
        --dry-run

    echo "MASTER DRY RUN SUCCESS"
    exit 0
fi

echo "===== 1. CAMS COLLECTION ====="

python3 -u collector/collect_cams_v4.py \
    --start "$CAMS_START" \
    --end "$CAMS_END"

echo "===== 2. CAMS INCREMENTAL ====="

bash scripts/run_cams_incremental_v8.sh

echo "===== 3. WEATHER COLLECTION ====="

python3 -u collector/collect_weather.py \
    --start "$WEATHER_START" \
    --end "$WEATHER_END"

echo "===== 4. WEATHER INCREMENTAL ====="

bash scripts/run_weather_incremental.sh

echo "===== 5. DATA INTEGRATION ====="

spark_job integration_pipeline.py

echo "===== 6. ANOMALY DETECTION ====="

spark_job anomaly_detection.py

echo "===== 7. CORRELATION ANALYSIS ====="

spark_job correlation_analysis.py

echo "===== 8. ELASTICSEARCH PUBLICATION ====="

spark_job publish_analytics.py

echo "===== 9. MONITORING ====="

bash scripts/refresh_monitoring.sh

echo "===== MASTER DAILY SUCCESS ====="
echo "Finished: $(date)"
