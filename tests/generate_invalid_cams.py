import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

start = datetime(2024, 1, 1, tzinfo=timezone.utc)
rows = []

for i in range(100):
    rows.append({
        "province": "DI Yogyakarta",
        "label": "Yogyakarta",
        "lat": -7.8,
        "lon": 110.37,
        "ts": (start + timedelta(hours=i))
              .strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "SYNTHETIC_TEST",
        "pm2_5": 25.0,
        "pm10": 40.0,
        "carbon_monoxide": 200.0,
        "nitrogen_dioxide": 15.0,
        "sulphur_dioxide": 5.0,
        "ozone": 30.0,
        "us_aqi": 75.0
    })

# Negative values
rows[90]["pm2_5"] = -10
rows[91]["pm2_5"] = -25

# Missing values
rows[92]["pm2_5"] = None
rows[93]["pm10"] = None

# Invalid geographic coordinates
rows[94]["lat"] = 999
rows[95]["lon"] = 999

# Invalid timestamps
rows[96]["ts"] = "invalid_timestamp"
rows[97]["ts"] = "1900-01-01T00:00:00Z"

# Duplicate primary key
rows[99]["ts"] = rows[98]["ts"]

path = Path("tests/data/cams_invalid.json")
path.parent.mkdir(parents=True, exist_ok=True)

with path.open("w") as f:
    for row in rows:
        f.write(json.dumps(row) + "\n")

print("SYNTHETIC DATA GENERATED")
print("TOTAL RECORDS:", len(rows))
print("EXPECTED VALID: 90")
print("EXPECTED INVALID: 10")
print("EXPECTED PASS RATE: 90%")
print("EXPECTED QUALITY GATE: FAILED")
