#!/usr/bin/env bash
# Move new landing files from the laptop into the HDFS landing zone (raw, immutable).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/landing/_uploaded
shopt -s nullglob
files=(data/landing/iqair_*.json)
if [ ${#files[@]} -eq 0 ]; then echo "ingest: no new landing files"; exit 0; fi
for f in "${files[@]}"; do
  name=$(basename "$f")
  docker exec -e HADOOP_USER_NAME=etl namenode hdfs dfs -put -f "/data/landing/$name" /datalake/landing/iqair/
  mv "$f" data/landing/_uploaded/
  echo "ingest: $name -> hdfs:///datalake/landing/iqair/"
done
