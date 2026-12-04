#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
python3 - <<'PY'
import os,json,urllib.request,base64
base='http://127.0.0.1:9200'
auth=base64.b64encode(('elastic:'+os.environ['ELASTIC_PASSWORD']).encode()).decode()
def put(path,body):
    req=urllib.request.Request(base+path,data=json.dumps(body).encode(),headers={'Authorization':'Basic '+auth,'Content-Type':'application/json'},method='PUT')
    with urllib.request.urlopen(req,timeout=20) as r: print(r.read().decode())
put('/_security/role/dashboard_readonly',{'cluster':[],'indices':[{'names':['iqair-latest','iqair-city-daily','gov-audit','gov-dq','cams-daily'],'privileges':['read','view_index_metadata']}]})
put('/_security/user/dashboard_reader',{'password':os.environ['ES_DASHBOARD_PASSWORD'],'roles':['dashboard_readonly']})
PY
