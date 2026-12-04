#!/usr/bin/env bash
# Governance on HDFS: medallion zones, service-account ownership, POSIX permissions + ACLs.
set -euo pipefail
docker exec namenode bash -c '
set -e
hdfs dfs -mkdir -p /datalake/landing/iqair /datalake/bronze /datalake/silver /datalake/gold \
                   /datalake/quarantine /datalake/_governance
hdfs dfs -chown -R etl:hadoop /datalake
hdfs dfs -chmod 755 /datalake
hdfs dfs -chmod 700 /datalake/landing /datalake/bronze          # etl only
hdfs dfs -chmod 750 /datalake/silver /datalake/gold /datalake/quarantine /datalake/_governance
# steward: read silver, gold, quarantine, governance | analyst: read gold only
for d in /datalake/silver /datalake/gold /datalake/quarantine /datalake/_governance; do
  hdfs dfs -setfacl -m user:steward:r-x,default:user:steward:r-x "$d"
done
hdfs dfs -setfacl -m user:analyst:r-x,default:user:analyst:r-x /datalake/gold
echo "== zones =="; hdfs dfs -ls /datalake
echo "== ACL gold =="; hdfs dfs -getfacl /datalake/gold
'
