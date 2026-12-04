#!/usr/bin/env bash
# Live governance demo: the same request succeeds or is denied depending on the user.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
as() { docker exec -e HADOOP_USER_NAME="$1" namenode hdfs dfs "${@:2}"; }
echo "### HDFS: analyst reads gold (allowed)";   as analyst -ls /datalake/gold
echo "### HDFS: analyst reads silver (denied)";  as analyst -ls /datalake/silver
echo "### HDFS: analyst writes to gold (denied)"; as analyst -put /etc/hostname /datalake/gold/hack.txt
echo "### HDFS: steward reads quarantine (allowed)"; as steward -ls /datalake/quarantine
echo "### ES: analyst searches iqair-latest (allowed)"
curl -s -u "analyst:${ANALYST_PASSWORD}" "http://localhost:9200/iqair-latest/_count"; echo
echo "### ES: analyst searches gov-audit (denied)"
curl -s -u "analyst:${ANALYST_PASSWORD}" "http://localhost:9200/gov-audit/_count"; echo
echo "### ES: analyst deletes an index (denied)"
curl -s -u "analyst:${ANALYST_PASSWORD}" -X DELETE "http://localhost:9200/iqair-latest"; echo
