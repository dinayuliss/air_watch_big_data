"""Governance on the Delta tables (run once after the first pipeline run, then any time with --report).

  setup  : CHECK constraints (enforced on every future write), ownership/classification
           table properties, retention properties from the data contract
  report : audit/lineage log, DQ report, Delta history (who wrote what, when)
"""
import argparse
import json

from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--contract", default="/opt/governance/data_contract.json")
ap.add_argument("--report", action="store_true", help="only print the governance report")
ap.add_argument("--test-constraint", action="store_true", help="try to write an invalid row (must be blocked)")
args = ap.parse_args()

c = json.load(open(args.contract))
L = c["layers"]
spark = SparkSession.builder.appName("iqair-governance").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def t(path):
    return f"delta.`{path}`"


if args.test_constraint:
    from pyspark.sql import functions as F
    bad = spark.read.format("delta").load(L["silver"]).limit(1).withColumn("aqius", F.lit(999))
    try:
        bad.write.format("delta").mode("append").save(L["silver"])
        print("NOT BLOCKED - constraint missing (run setup first)")
    except Exception as e:
        print("BLOCKED by Delta constraint ->", str(e).splitlines()[0][:160])
    spark.stop()
    raise SystemExit(0)

if not args.report:
    silver = t(L["silver"])
    # 1) Constraints: Delta rejects any future write that violates them
    for name, expr in [("aqi_range", "aqius BETWEEN 0 AND 500"),
                       ("ts_not_null", "ts IS NOT NULL"),
                       ("city_not_null", "city IS NOT NULL")]:
        existing = [r["key"] for r in spark.sql(f"SHOW TBLPROPERTIES {silver}").collect()]
        if f"delta.constraints.{name}" not in existing:
            spark.sql(f"ALTER TABLE {silver} ADD CONSTRAINT {name} CHECK ({expr})")
    # 2) Ownership, classification, retention metadata on every table
    for layer in ["bronze", "silver", "gold_city_daily", "gold_latest"]:
        zone = layer.split("_")[0]
        days = c["retention_days"][zone]
        spark.sql(f"""ALTER TABLE {t(L[layer])} SET TBLPROPERTIES (
            'governance.dataset'='{c["dataset"]}',
            'governance.owner'='{c["owner"]}',
            'governance.steward'='{c["steward"]}',
            'governance.classification'='{c["classification"]}',
            'governance.contract_version'='{c["version"]}',
            'governance.retention_days'='{days}',
            'delta.logRetentionDuration'='interval {days} days',
            'delta.deletedFileRetentionDuration'='interval 7 days')""")
    print("Governance setup applied (constraints + table properties).")

print("\n=== Silver table properties (constraints + ownership) ===")
spark.sql(f"SHOW TBLPROPERTIES {t(L['silver'])}").where("key like 'delta.constraints%' or key like 'governance%'") \
    .show(truncate=False)

print("=== Audit / lineage log (last 12 stage records) ===")
spark.read.format("delta").load(L["audit_log"]).orderBy("started_at", ascending=False) \
    .select("run_id", "stage", "inputs", "outputs", "rows_in", "rows_out", "status", "user", "duration_s") \
    .show(12, truncate=40)

print("=== DQ report (last run) ===")
dq = spark.read.format("delta").load(L["dq_report"])
last = dq.agg({"checked_at": "max"}).collect()[0][0]
dq.where(dq.checked_at == last).select("run_id", "rule_id", "failed_rows", "total_rows", "pass_rate",
                                       "gate_passed").show(truncate=False)

print("=== Delta history of silver (time travel / write audit) ===")
spark.sql(f"DESCRIBE HISTORY {t(L['silver'])}").select("version", "timestamp", "operation", "operationMetrics") \
    .show(5, truncate=60)
spark.stop()
