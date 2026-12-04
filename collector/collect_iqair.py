#!/usr/bin/env python3
"""Collect current AQI + weather from the IQAir AirVisual API (Community plan).

Shared by BOTH architectures (Docker/HDFS and Databricks) so the experiment uses
the same source, the same cities and the same raw format.

- Endpoint: /v2/nearest_city?lat=..&lon=..  (avoids city-name spelling issues)
- Limits (Community plan): 5 calls/minute, 500/day, 10,000/month
  -> 10 cities, one call every 13 s, hourly = 240 calls/day
- Output: one NDJSON file per run (one line per city), raw response kept intact.
- Standard library only (no pip install needed).
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

API_URL = "https://api.airvisual.com/v2/nearest_city"
MIN_INTERVAL_S = 13  # stay under 5 calls/minute


def fetch(lat, lon, key, retries=3):
    query = urllib.parse.urlencode({"lat": lat, "lon": lon, "key": key})
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(f"{API_URL}?{query}", timeout=20) as resp:
                return resp.status, json.loads(resp.read().decode())
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors="replace")
            if e.code == 429 and attempt < retries:  # rate limited -> wait one minute
                time.sleep(60)
                continue
            try:
                return e.code, json.loads(body)
            except ValueError:
                return e.code, {"status": "fail", "data": {"message": body[:200]}}
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt < retries:
                time.sleep(5)
                continue
            return 0, {"status": "fail", "data": {"message": str(e)}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cities", default="config/cities.json")
    ap.add_argument("--out", default="data/landing")
    args = ap.parse_args()

    key = os.environ.get("IQAIR_API_KEY")
    if not key:
        sys.exit("IQAIR_API_KEY is not set (run: set -a; source .env; set +a)")

    cities = json.load(open(args.cities))
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = out_dir / f".iqair_{run_id}.json.tmp"   # hidden while being written
    final_path = out_dir / f"iqair_{run_id}.json"

    t0, ok, failed = time.time(), 0, 0
    with tmp_path.open("w") as f:
        for i, city in enumerate(cities):
            if i:
                time.sleep(MIN_INTERVAL_S)
            status, body = fetch(city["lat"], city["lon"], key)
            good = status == 200 and body.get("status") == "success"
            ok, failed = ok + good, failed + (not good)
            record = {
                "collect_run_id": run_id,
                "request": city,
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "http_status": status,
                "response": body,
            }
            f.write(json.dumps(record) + "\n")
            note = body.get("data", {}).get("city") if good else body.get("data")
            print(f"[{i + 1:>2}/{len(cities)}] {city['label']:<14} http={status} -> {note}")
    tmp_path.rename(final_path)

    summary = {"collect_run_id": run_id, "file": final_path.name, "cities": len(cities),
               "ok": ok, "failed": failed, "duration_s": round(time.time() - t0, 1)}
    print("COLLECT_SUMMARY " + json.dumps(summary))


if __name__ == "__main__":
    main()
