#!/usr/bin/env bash
# Experiment metric: serving-query latency (same question as the Databricks SQL query Q1).
# Q1 = average AQI per city over the collected period, highest first.
cd "$(dirname "$0")/.."
set -a; source .env; set +a
for i in 1 2 3 4 5; do
  curl -s -u "analyst:${ANALYST_PASSWORD}" -H 'Content-Type: application/json' \
    "http://localhost:9200/iqair-hourly/_search?request_cache=false" -d '{
      "size": 0,
      "aggs": {"by_city": {"terms": {"field": "city", "size": 20, "order": {"avg_aqi": "desc"}},
               "aggs": {"avg_aqi": {"avg": {"field": "aqius"}}}}}}' \
  | python3 -c "import sys,json; r=json.load(sys.stdin); print(f'run {$i}: took={r[\"took\"]} ms, cities={len(r[\"aggregations\"][\"by_city\"][\"buckets\"])}')"
done
