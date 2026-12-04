import os
import json
import base64
import urllib.request

base = "http://127.0.0.1:9200"

auth = base64.b64encode(
    ("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()
).decode()

headers = {
    "Authorization": "Basic " + auth,
    "Content-Type": "application/json"
}

path = "/_security/user/dashboard_reader"

req = urllib.request.Request(
    base + path, headers=headers
)

with urllib.request.urlopen(req) as r:
    user = json.load(r)["dashboard_reader"]

roles = sorted(
    set(user["roles"] + ["airwatch_dq_reader"])
)

req = urllib.request.Request(
    base + path,
    data=json.dumps({"roles": roles}).encode(),
    headers=headers,
    method="PUT"
)

with urllib.request.urlopen(req) as r:
    print(r.read().decode())

print("DASHBOARD ROLES:", roles)
print("QUALITY READER ACCESS SUCCESS")
