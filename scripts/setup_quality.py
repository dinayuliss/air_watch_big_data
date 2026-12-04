import os
import json
import urllib.request
import urllib.error
import base64

base = "http://127.0.0.1:9200"

auth = base64.b64encode(
    ("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()
).decode()

def api(path, body):
    req = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode(),
        headers={
            "Authorization": "Basic " + auth,
            "Content-Type": "application/json"
        },
        method="PUT"
    )

    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            print(r.read().decode())
    except urllib.error.HTTPError as e:
        msg = e.read().decode()
        if "resource_already_exists_exception" not in msg:
            raise RuntimeError(msg)

api("/airwatch-dq", {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0
    },
    "mappings": {
        "properties": {
            "run_id": {"type": "keyword"},
            "dataset": {"type": "keyword"},
            "rule_id": {"type": "keyword"},
            "total_rows": {"type": "long"},
            "failed_rows": {"type": "long"},
            "pass_rate": {"type": "double"},
            "gate_passed": {"type": "boolean"},
            "checked_at": {"type": "date"}
        }
    }
})

api("/_security/role/airwatch_dq_writer", {
    "indices": [{
        "names": ["airwatch-dq"],
        "privileges": ["write"]
    }]
})

api("/_security/user/airwatch_dq_writer", {
    "password": os.environ["ES_WRITER_PASSWORD"],
    "roles": ["airwatch_dq_writer"]
})

print("DATA QUALITY INDEX SETUP SUCCESS")
