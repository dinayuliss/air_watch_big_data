import os
import sys
import json
import uuid
import base64
import urllib.request
import argparse

from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
from batch_quality import validate_batch
from pipeline_audit import PipelineAudit

parser = argparse.ArgumentParser()
parser.add_argument("--test", action="store_true")
parser.add_argument("files", nargs="+")
args = parser.parse_args()

if any(os.path.basename(f) != f for f in args.files):
    raise ValueError("Only filenames are allowed")

root = "hdfs://namenode:9000/datalake"
run_id = str(uuid.uuid4())

if args.test:
    root += "/testing/governed_v8/" + run_id

base = root + "/cams"

s = SparkSession.builder \
    .appName("CAMS Governed V8") \
    .getOrCreate()

s.sparkContext.setLogLevel("WARN")

audit = PipelineAudit(
    s,
    "cams_test" if args.test else "cams",
    args.files,
    run_id=run_id,
    base=root
)

fields = [
    "pm2_5", "pm10", "carbon_monoxide",
    "nitrogen_dioxide", "sulphur_dioxide",
    "ozone", "us_aqi"
]

stages = [
    "INGESTION", "QUALITY_GATE",
    "BRONZE", "SILVER", "GOLD",
    "ELASTICSEARCH"
]

current = "INGESTION"
cached = []

def merge(df, layer, keys):
    path = base + "/" + layer

    if args.test and not DeltaTable.isDeltaTable(s, path):
        df.write.format("delta").mode("errorifexists").save(path)
        return

    target = DeltaTable.forPath(s, path)

    condition = " AND ".join(
        "t." + k + " = n." + k for k in keys
    )

    target.alias("t").merge(
        df.alias("n"), condition
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()

try:
    landing = (
        "hdfs://namenode:9000/datalake/testing/cams/landing"
        if args.test else base + "/landing"
    )

    raw = s.read.json([
        landing + "/" + name for name in args.files
    ])

    audit.stage("INGESTION", "SUCCESS", raw.count())

    current = "QUALITY_GATE"

    b, quality_cache = validate_batch(
        s, raw, args.files,
        run_id=run_id,
        base=root
    )

    cached.append(quality_cache)

    hourly_count = b.count()

    audit.stage(
        "QUALITY_GATE", "PASSED", hourly_count
    )

    current = "BRONZE"

    merge(b, "bronze", ["province", "ts"])

    audit.stage("BRONZE", "SUCCESS", hourly_count)

    current = "SILVER"

    x = b.withColumn(
        "ts", F.to_timestamp("ts")
    )

    for field in fields:
        x = x.withColumn(
            field, F.col(field).cast("double")
        )

    x = x.cache()
    cached.append(x)

    merge(x, "silver", ["province", "ts"])

    audit.stage("SILVER", "SUCCESS", x.count())

    current = "GOLD"

    affected = x.select(
        "province",
        F.to_date("ts").alias("date")
    ).distinct()

    silver = s.read.format("delta").load(
        base + "/silver"
    ).withColumn("date", F.to_date("ts"))

    g = silver.join(
        affected, ["province", "date"], "inner"
    ).groupBy(
        "province", "label", "lat", "lon", "date"
    ).agg(
        *[F.avg(k).alias(k) for k in fields],
        F.count("*").alias("n_obs")
    ).cache()

    cached.append(g)

    daily_count = g.count()

    if g.groupBy("province", "date").count() \
        .filter("count > 1").limit(1).count():
        raise RuntimeError("Duplicate Gold keys")

    merge(g, "gold", ["province", "date"])

    audit.stage("GOLD", "SUCCESS", daily_count)

    current = "ELASTICSEARCH"

    if args.test:
        audit.stage("ELASTICSEARCH", "SKIPPED_TEST")
    else:
        auth = base64.b64encode(
            (
                "cams_writer:"
                + os.environ["ES_WRITER_PASSWORD"]
            ).encode()
        ).decode()

        lines = []

        def flush():
            if not lines:
                return

            req = urllib.request.Request(
                "http://elasticsearch:9200/_bulk",
                data=("\n".join(lines) + "\n").encode(),
                headers={
                    "Authorization": "Basic " + auth,
                    "Content-Type": "application/x-ndjson"
                }
            )

            with urllib.request.urlopen(req, timeout=90) as r:
                result = json.load(r)

                if result["errors"]:
                    raise RuntimeError("Bulk indexing failed")

            lines.clear()

        for row in g.toJSON().toLocalIterator():
            d = json.loads(row)

            lines.extend([
                json.dumps({
                    "index": {
                        "_index": "cams-daily",
                        "_id": d["province"] + "-" + d["date"]
                    }
                }),
                row
            ])

            if len(lines) >= 1000:
                flush()

        flush()

        audit.stage(
            "ELASTICSEARCH", "SUCCESS", daily_count
        )

except Exception as e:
    blocked = (
        current == "QUALITY_GATE"
        and str(e) == "QUALITY GATE BLOCKED BATCH"
    )

    audit.stage(current, "FAILED")

    for stage in stages[stages.index(current) + 1:]:
        audit.stage(stage, "SKIPPED")

    try:
        audit.finish(
            "BLOCKED" if blocked else "FAILED",
            str(e)
        )
    except Exception as audit_error:
        print("AUDIT WRITE FAILED:", audit_error)

    raise

else:
    audit.finish("SUCCESS")

    print("GOVERNED V8 SUCCESS")
    print("HOURLY RECORDS:", hourly_count)
    print("DAILY RECORDS:", daily_count)

finally:
    print("RUN ROOT:", root, flush=True)

    for df in cached:
        df.unpersist()

    s.stop()
