#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
python3 collector/collect_cams.py
docker exec -e HADOOP_USER_NAME=etl namenode hdfs dfs -mkdir -p /datalake/cams/landing
for f in data/landing/cams_*.json; do
 docker exec -e HADOOP_USER_NAME=etl namenode hdfs dfs -put -f "/data/landing/$(basename "$f")" /datalake/cams/landing/
done
# Create explicit date mapping; ignore only existing-index response.
python3 - <<'PY'
import os,json,urllib.request,urllib.error,base64
base='http://127.0.0.1:9200'; auth=base64.b64encode(('elastic:'+os.environ['ELASTIC_PASSWORD']).encode()).decode()
def put(path,body):
 r=urllib.request.Request(base+path,data=json.dumps(body).encode(),headers={'Authorization':'Basic '+auth,'Content-Type':'application/json'},method='PUT')
 try:
  with urllib.request.urlopen(r) as f: print(f.read().decode())
 except urllib.error.HTTPError as e:
  if 'resource_already_exists_exception' not in e.read().decode(): raise
put('/cams-daily',{'mappings':{'properties':{'date':{'type':'date'},'province':{'type':'keyword'}}}})
put('/_security/role/cams_writer',{'indices':[{'names':['cams-daily'],'privileges':['write']}]})
put('/_security/user/cams_writer',{'password':os.environ['ES_WRITER_PASSWORD'],'roles':['cams_writer']})
PY
docker exec -e HADOOP_USER_NAME=etl -e ES_WRITER_PASSWORD="$ES_WRITER_PASSWORD" spark-master /opt/spark/bin/spark-submit /opt/jobs/cams_pipeline.py
