#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

export PATH=/usr/local/bin:/usr/bin:/bin:$PATH

mkdir -p logs

exec 9>logs/monitoring.lock
flock -n 9 || exit 0

python3 monitoring/collect_metrics.py
python3 monitoring/collect_operations.py
