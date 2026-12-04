from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("AirWatch Quality Gate Verification")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake/testing/cams"

report = spark.read.format("delta").load(
    base + "/dq_report"
)

latest = (
    report.filter(F.col("rule_id") == "DQ_OVERALL")
    .orderBy(F.col("checked_at").desc())
    .first()
)

assert latest is not None, "Audit report not found"

run_id = latest["run_id"]

quarantine = (
    spark.read.format("delta")
    .load(base + "/quarantine")
    .filter(F.col("dq_run_id") == run_id)
)

quarantine_count = quarantine.count()

print("=" * 60)
print("QUALITY GATE VERIFICATION")
print("RUN ID:", run_id)
print("TOTAL RECORDS:", latest["total_rows"])
print("FAILED RECORDS:", latest["failed_rows"])
print("QUARANTINE RECORDS:", quarantine_count)
print("PASS RATE:", latest["pass_rate"] * 100, "%")

assert quarantine_count == latest["failed_rows"], \
    "Quarantine count mismatch"

quarantine.select(
    "province", "ts", "pm2_5",
    "pm10", "lat", "lon", "dq_valid"
).show(20, truncate=False)

if not latest["gate_passed"]:
    print("QUALITY GATE: FAILED")
    print("PIPELINE STATUS: BLOCKED")
    print("SILVER WRITE: NOT EXECUTED")
    spark.stop()
    raise SystemExit(42)

print("QUALITY GATE: PASSED")
print("PIPELINE STATUS: ALLOWED")
spark.stop()
