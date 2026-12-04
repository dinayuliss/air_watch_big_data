import json
import subprocess
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "monitoring"

OUT.mkdir(parents=True, exist_ok=True)

def command(args):
    return subprocess.check_output(
        args, text=True, timeout=30
    ).strip()

services = command([
    "docker", "compose", "ps",
    "--status", "running", "-q"
]).splitlines()

containers = []

if services:
    raw = command([
        "docker", "stats", "--no-stream",
        "--format", "{{json .}}",
        *services
    ])

    for line in raw.splitlines():
        if line.strip():
            containers.append(json.loads(line))

metrics = {
    "timestamp": datetime.now(
        timezone.utc
    ).isoformat(),
    "running_containers": len(containers),
    "containers": containers
}

target = OUT / "infrastructure.json"
temp = OUT / "infrastructure.tmp"

temp.write_text(
    json.dumps(metrics, indent=2),
    encoding="utf-8"
)

temp.replace(target)

print("MONITORING SUCCESS")
print("Running containers:", len(containers))
print("Output:", target)
