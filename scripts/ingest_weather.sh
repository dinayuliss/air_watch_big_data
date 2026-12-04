#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p logs

exec 9>logs/weather_ingestion.lock
flock -n 9 || {
    echo "Weather ingestion already running"
    exit 1
}

DEST="/datalake/weather/landing"

docker exec -e HADOOP_USER_NAME=etl namenode \
    hdfs dfs -mkdir -p "$DEST"

shopt -s nullglob

files=(data/weather/weather_*.json)

total=${#files[@]}
batch_size=100

if (( total == 0 )); then
    echo "No Weather files found"
    exit 1
fi

echo "===== WEATHER HDFS INGESTION ====="
echo "Total files: $total"
echo "Started: $(date)"

for ((i=0; i<total; i+=batch_size)); do
    batch=()

    for file in "${files[@]:i:batch_size}"; do
        batch+=("/data/weather/$(basename "$file")")
    done

    docker exec -e HADOOP_USER_NAME=etl namenode \
        hdfs dfs -put -f "${batch[@]}" "$DEST/"

    echo "Uploaded: $((i+${#batch[@]})) / $total"
done

echo "===== INGESTION COMPLETED ====="
echo "Finished: $(date)"

docker exec namenode hdfs dfs -count "$DEST"
docker exec namenode hdfs dfs -du -s -h "$DEST"
