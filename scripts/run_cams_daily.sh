#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

export TZ=Asia/Jakarta
export PATH=/usr/local/bin:/usr/bin:/bin:$PATH

mkdir -p logs

exec 8>logs/cams_daily.lock
flock -n 8 || {
    echo "Daily update already running"
    exit 1
}

LOG="logs/daily_$(date +%F_%H%M%S).log"

exec > >(tee -a "$LOG") 2>&1

START=$(date -u -d '7 days ago' +%F)
END=$(date -u -d 'yesterday' +%F)

echo "================================"
echo "AIRWATCH DAILY UPDATE"
echo "Started: $(date)"
echo "Period: $START to $END"
echo "================================"

if [[ "${1:-}" == "--dry-run" ]]; then
    python3 collector/collect_cams_v4.py \
        --start "$START" \
        --end "$END" \
        --dry-run
    exit 0
fi

if pgrep -f '[p]ython3.*collector/collect_cams_v4.py' > /dev/null; then
    echo "Another collector is running."
    exit 1
fi

docker info > /dev/null

python3 -u collector/collect_cams_v4.py \
    --start "$START" \
    --end "$END"

bash scripts/run_cams_incremental_v8.sh

echo "DAILY UPDATE SUCCESS"
echo "Finished: $(date)"
