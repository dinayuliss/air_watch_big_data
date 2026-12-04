import json
import subprocess
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "monitoring"
OUT.mkdir(parents=True, exist_ok=True)

paths = [
    "/datalake/cams/landing",
    "/datalake/cams/bronze",
    "/datalake/cams/silver",
    "/datalake/cams/gold",
    "/datalake/weather/landing",
    "/datalake/weather/bronze",
    "/datalake/weather/silver",
    "/datalake/weather/gold",
    "/datalake/integrated"
]

def command(args):
    return subprocess.check_output(
        args, text=True, timeout=60
    ).strip()

storage = []

for path in paths:
    try:
        result = command([
            "docker", "exec", "namenode",
            "hdfs", "dfs", "-count", path
        ]).split()

        usage = command([
            "docker", "exec", "namenode",
            "hdfs", "dfs", "-du", "-s", path
        ]).split()

        storage.append({
            "path": path,
            "status": "available",
            "directories": int(result[0]),
            "files": int(result[1]),
            "logical_bytes": int(usage[0]),
            "physical_bytes": int(usage[1])
        })

    except Exception as e:
        storage.append({
            "path": path,
            "status": "unavailable",
            "error": type(e).__name__
        })

metrics = {
    "timestamp": datetime.now(
        timezone.utc
    ).isoformat(),
    "storage": storage
}

target = OUT / "hdfs.json"
temp = OUT / "hdfs.tmp"

temp.write_text(
    json.dumps(metrics, indent=2),
    encoding="utf-8"
)

temp.replace(target)

print("HDFS MONITORING SUCCESS")
print("Paths checked:", len(storage))
print("Output:", target)
