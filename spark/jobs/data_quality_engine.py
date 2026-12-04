import argparse
import json
import uuid
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--dataset", choices=["cams", "weather"], required=True)
args = parser.parse_args()

contract_path = (
    f"/opt/governance/quality/{args.dataset}_contract.json"
)

with open(contract_path) as f:
    contract = json.load(f)

spark = (
    SparkSession.builder
    .appName(f"AirWatch DQ - {args.dataset}")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000"
layers = contract["layers"]
run_id = str(uuid.uuid4())
checked_at = datetime.now(timezone.utc)

raw = spark.read.format("delta").load(
    base + layers["bronze"]
)

missing = set(contract["required_fields"]) - set(raw.columns)

if missing:
    raise RuntimeError(f"Missing columns: {sorted(missing)}")

df = raw.withColumn(
    "dq_timestamp",
    F.expr("try_cast(ts as timestamp)")
)

rules = {}

# Required fields
rules["DQ01_required_fields"] = reduce(
    lambda a, b: a & b,
    [F.col(c).isNotNull() for c in contract["required_fields"]]
)

# Timestamp
rules["DQ02_timestamp"] = (
    F.col("dq_timestamp").isNotNull()
    & (F.col("dq_timestamp") <= F.current_timestamp())
    & (F.to_date("dq_timestamp") >=
       F.lit(contract["historical_start"]).cast("date"))
)

# Geographic boundaries
rules["DQ03_geographic_range"] = (
    F.col("lat").between(-11.5, 6.5)
    & F.col("lon").between(94.5, 141.5)
)

# Nonnegative numeric values
for field in contract.get("nonnegative_fields", []):
    c = F.col(field).cast("double")
    rules[f"DQ_nonnegative_{field}"] = (
        c.isNotNull()
        & ~F.isnan(c)
        & (F.abs(c) != float("inf"))
        & (c >= 0)
    )

# Numeric ranges
for field, limits in contract.get("range_rules", {}).items():
    rules[f"DQ_range_{field}"] = (
        F.col(field).cast("double")
        .between(limits[0], limits[1])
    )

# Positive values
for field in contract.get("positive_fields", []):
    c = F.col(field).cast("double")
    rules[f"DQ_positive_{field}"] = (
        c.isNotNull()
        & ~F.isnan(c)
        & (F.abs(c) != float("inf"))
        & (c > 0)
    )

# All numeric fields must be finite
for field in contract["required_fields"]:
    if field not in ["province", "ts"]:
        c = F.col(field).cast("double")
        rules[f"DQ_numeric_{field}"] = (
            c.isNotNull()
            & ~F.isnan(c)
            & (F.abs(c) != float("inf"))
        )

# Evaluate each rule
for name, condition in rules.items():
    df = df.withColumn(
        name, F.coalesce(condition, F.lit(False))
    )

# Duplicate primary keys
keys = ["province", "dq_timestamp"]

duplicates = (
    df.groupBy(*keys)
    .count()
    .filter(F.col("count") > 1)
    .select(*keys)
    .withColumn("duplicate_key", F.lit(True))
)

df = df.join(duplicates, keys, "left")

df = df.withColumn(
    "DQ04_unique_key",
    ~F.coalesce(F.col("duplicate_key"), F.lit(False))
)

rule_names = list(rules.keys()) + ["DQ04_unique_key"]

df = df.withColumn(
    "dq_valid",
    reduce(
        lambda a, b: a & b,
        [F.col(c) for c in rule_names]
    )
).cache()

# Aggregate all rule results
stats = df.agg(
    F.count("*").alias("total"),
    F.sum(
        F.when(F.col("dq_valid"), 1).otherwise(0)
    ).alias("valid"),
    *[
        F.sum(
            F.when(~F.col(c), 1).otherwise(0)
        ).alias(c)
        for c in rule_names
    ]
).first().asDict()

total = stats["total"]
valid = stats["valid"] or 0
invalid = total - valid

pass_rate = valid / total if total else 0.0
threshold = contract["dq_gate_min_pass_rate"]
gate_passed = total > 0 and pass_rate >= threshold

report = []

for rule in rule_names:
    failed = stats[rule] or 0

    report.append({
        "run_id": run_id,
        "dataset": args.dataset,
        "rule_id": rule,
        "total_rows": total,
        "failed_rows": failed,
        "pass_rate": (
            (total - failed) / total if total else 0.0
        ),
        "gate_passed": gate_passed,
        "checked_at": checked_at
    })

report.append({
    "run_id": run_id,
    "dataset": args.dataset,
    "rule_id": "DQ_OVERALL",
    "total_rows": total,
    "failed_rows": invalid,
    "pass_rate": pass_rate,
    "gate_passed": gate_passed,
    "checked_at": checked_at
})

# Append quality audit history
spark.createDataFrame(report).write \
    .format("delta") \
    .mode("append") \
    .save(base + layers["dq_report"])

# Store invalid records without changing source data
if invalid > 0:
    (
        df.filter(~F.col("dq_valid"))
        .withColumn("dq_run_id", F.lit(run_id))
        .withColumn("dq_checked_at", F.lit(checked_at))
        .write.format("delta")
        .mode("append")
        .save(base + layers["quarantine"])
    )

print("=" * 60)
print("AIRWATCH DATA QUALITY REPORT")
print("DATASET:", args.dataset)
print("RUN ID:", run_id)
print("TOTAL RECORDS:", total)
print("VALID RECORDS:", valid)
print("INVALID RECORDS:", invalid)
print("PASS RATE:", round(pass_rate * 100, 4), "%")
print("QUALITY GATE:", "PASSED" if gate_passed else "FAILED")
print("=" * 60)

spark.createDataFrame(report).select(
    "rule_id", "total_rows", "failed_rows", "pass_rate"
).show(100, truncate=False)

df.unpersist()
spark.stop()

print("DATA QUALITY ENGINE SUCCESS")
