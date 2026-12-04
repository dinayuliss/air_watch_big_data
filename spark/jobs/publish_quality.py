import os
import json
import base64
import urllib.request

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AirWatch Data Quality Publisher")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake/_governance"

cams = spark.read.format("delta").load(
    base + "/cams_dq"
)

weather = spark.read.format("delta").load(
    base + "/weather_dq"
)

report = cams.unionByName(weather)

auth = base64.b64encode(
    (
        "airwatch_dq_writer:"
        + os.environ["ES_WRITER_PASSWORD"]
    ).encode()
).decode()

lines = []
published = 0

def flush():
    if not lines:
        return

    payload = ("\n".join(lines) + "\n").encode()

    req = urllib.request.Request(
        "http://elasticsearch:9200/_bulk",
        data=payload,
        headers={
            "Authorization": "Basic " + auth,
            "Content-Type": "application/x-ndjson"
        },
        method="POST"
    )

    with urllib.request.urlopen(req, timeout=60) as r:
        result = json.load(r)

    if result.get("errors"):
        raise RuntimeError("Bulk indexing failed")

    lines.clear()

for row in report.toJSON().toLocalIterator():
    d = json.loads(row)

    doc_id = (
        d["dataset"] + "-"
        + d["run_id"] + "-"
        + d["rule_id"]
    )

    lines.extend([
        json.dumps({
            "index": {
                "_index": "airwatch-dq",
                "_id": doc_id
            }
        }),
        row
    ])

    published += 1

    if len(lines) >= 1000:
        flush()

flush()

print("PUBLISHED QUALITY RECORDS:", published)
print("DATA QUALITY PUBLICATION SUCCESS")

spark.stop()
