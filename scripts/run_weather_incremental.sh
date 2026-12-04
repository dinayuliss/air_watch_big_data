#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p logs

exec 9>logs/weather_ingestion.lock
flock -n 9 || {
    echo "Weather ETL already running"
    exit 1
}

shopt -s nullglob

MANIFEST="logs/weather_processed.manifest"

test -f "$MANIFEST" || {
    echo "Weather manifest missing"
    exit 1
}

files=()

: > logs/weather_pending.manifest.tmp

for f in data/weather/weather_*.json; do
    name=$(basename "$f")
    hash=$(sha256sum "$f" | cut -d' ' -f1)

    if grep -Fxq "$hash $name" "$MANIFEST"; then
        continue
    fi

    files+=("$name")

    printf '%s %s\n' "$hash" "$name" \
        >> logs/weather_pending.manifest.tmp
done

if ((${#files[@]} == 0)); then
    echo "No new Weather files"
    exit 0
fi

for ((i=0;i<${#files[@]};i+=100)); do

    batch=()

    for name in "${files[@]:i:100}"; do
        docker cp "data/weather/$name" \
            "namenode:/tmp/$name"

        batch+=("/tmp/$name")
    done

    docker exec -e HADOOP_USER_NAME=etl namenode \
        hdfs dfs -put -f "${batch[@]}" \
        /datalake/weather/landing/

    docker exec namenode rm -f "${batch[@]}"
done

docker exec -e HADOOP_USER_NAME=etl spark-master \
    /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --driver-memory 1g \
    --executor-memory 1g \
    --executor-cores 2 \
    --total-executor-cores 2 \
    --conf spark.sql.shuffle.partitions=4 \
    --conf spark.databricks.delta.snapshotPartitions=4 \
    --conf spark.hadoop.dfs.replication=2 \
    /opt/jobs/weather_incremental.py "${files[@]}"

cat "$MANIFEST" logs/weather_pending.manifest.tmp \
    | sort -u > "${MANIFEST}.new"

mv "${MANIFEST}.new" "$MANIFEST"

rm logs/weather_pending.manifest.tmp

echo "WEATHER UPDATE SUCCESS"
