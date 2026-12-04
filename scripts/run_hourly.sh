#!/usr/bin/env bash
# Repeat the pipeline every hour (IQAir updates hourly). Stop with: kill $(cat logs/hourly.pid)
cd "$(dirname "$0")/.."
mkdir -p logs
echo $$ > logs/hourly.pid
while true; do
  ./scripts/run_pipeline.sh || echo "run failed at $(date -u)"
  sleep 3600
done
