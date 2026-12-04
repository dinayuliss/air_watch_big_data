#!/usr/bin/env bash
# One end-to-end run: collect (IQAir) -> HDFS landing -> Spark (bronze/silver/gold + DQ + audit) -> Elasticsearch
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
mkdir -p logs
RUN_ID=${RUN_ID:-run_$(date -u +%Y%m%dT%H%M%SZ)}
if [ "${SKIP_COLLECT:-0}" != "1" ]; then
  python3 collector/collect_iqair.py --cities config/cities.json --out data/landing | tee -a "logs/$RUN_ID.log"
fi
./scripts/ingest_to_hdfs.sh | tee -a "logs/$RUN_ID.log"
docker exec -e ES_WRITER_USER=etl_writer -e ES_WRITER_PASSWORD="$ES_WRITER_PASSWORD" spark-master \
  /opt/spark/bin/spark-submit --py-files /opt/jobs/iqair_transforms.py \
  /opt/jobs/pipeline.py --run-id "$RUN_ID" 2> "logs/$RUN_ID.spark.log" | tee -a "logs/$RUN_ID.log"
echo "log: logs/$RUN_ID.log  (Spark driver log: logs/$RUN_ID.spark.log)"
