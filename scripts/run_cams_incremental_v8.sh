#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
exec 9>logs/cams_etl.lock
flock -n 9 || { echo 'ETL already running'; exit 1; }
set -a; source .env; set +a
shopt -s nullglob
files=()
for f in data/landing/cams_*_v4*.json; do
  name=$(basename "$f")
  hash=$(sha256sum "$f" | cut -d' ' -f1)
  if grep -Fxq "$hash $name" logs/cams_processed.manifest 2>/dev/null; then continue; fi
  files+=("$name")
 done
if ((${#files[@]}==0)); then echo 'No new V4 files'; exit 0; fi
# Rebuild pending list from this run, including retries.
: > logs/cams_pending.manifest.tmp
for name in "${files[@]}"; do
  hash=$(sha256sum "data/landing/$name" | cut -d' ' -f1)
  printf '%s %s\n' "$hash" "$name" >> logs/cams_pending.manifest.tmp
done
# One Hadoop client per batch of 100 files.
for ((i=0;i<${#files[@]};i+=100)); do
  batch=()
  for name in "${files[@]:i:100}"; do batch+=("/data/landing/$name"); done
  docker exec -e HADOOP_USER_NAME=etl namenode hdfs dfs -put -f "${batch[@]}" /datalake/cams/landing/
done
docker exec -e HADOOP_USER_NAME=etl -e ES_WRITER_PASSWORD spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 2 --conf spark.sql.shuffle.partitions=4 --conf spark.databricks.delta.snapshotPartitions=4 --conf spark.hadoop.dfs.replication=2 --py-files /opt/jobs/batch_quality.py,/opt/jobs/pipeline_audit.py /opt/jobs/cams_governed_v8.py "${files[@]}"
touch logs/cams_processed.manifest
cat logs/cams_processed.manifest logs/cams_pending.manifest.tmp \
  | sort -u > logs/cams_processed.manifest.new
mv logs/cams_processed.manifest.new logs/cams_processed.manifest
rm logs/cams_pending.manifest.tmp
