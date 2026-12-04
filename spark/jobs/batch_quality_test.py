import json
import uuid
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import functions as F

def validate_batch(spark, raw, source_files):

    with open("/opt/governance/quality/cams_contract.json") as f:
        contract = json.load(f)

    base = "hdfs://namenode:9000/datalake/testing/v8_fixed"
    run_id = str(uuid.uuid4())
    checked_at = datetime.now(timezone.utc)

    required = contract["required_fields"] + ["label"]

    missing = set(required) - set(raw.columns)

    if missing:
        raise RuntimeError(
            f"Missing required columns: {sorted(missing)}"
        )

    df = raw.withColumn(
        "parsed_timestamp",
        F.expr("try_cast(ts as timestamp)")
    )

    rules = {}

    rules["required_fields"] = reduce(
        lambda a, b: a & b,
        [F.col(c).isNotNull() for c in required]
    )

    rules["timestamp"] = (
        F.col("parsed_timestamp").isNotNull()
        & (F.col("parsed_timestamp") <= F.current_timestamp())
        & (
            F.to_date("parsed_timestamp")
            >= F.lit(contract["historical_start"]).cast("date")
        )
        & (F.minute("parsed_timestamp") == 0)
        & (F.second("parsed_timestamp") == 0)
    )

    rules["province_not_empty"] = (
        F.length(F.trim(F.col("province"))) > 0
    )

    rules["geographic_range"] = (
        F.col("lat").between(-11.5, 6.5)
        & F.col("lon").between(94.5, 141.5)
    )

    for field in contract["nonnegative_fields"]:
        c = F.expr(f"try_cast(`{field}` as double)")

        rules["numeric_" + field] = (
            c.isNotNull()
            & ~F.isnan(c)
            & (F.abs(c) != float("inf"))
            & (c >= 0)
        )

    for name, condition in rules.items():
        df = df.withColumn(
            "dq_" + name,
            F.coalesce(condition, F.lit(False))
        )

    keys = ["province", "parsed_timestamp"]

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .select(*keys)
        .withColumn("duplicate_key", F.lit(True))
    )

    df = df.join(duplicates, keys, "left")

    df = df.withColumn(
        "dq_unique_key",
        ~F.coalesce(F.col("duplicate_key"), F.lit(False))
    )

    rule_columns = [
        "dq_" + name for name in rules
    ] + ["dq_unique_key"]

    df = df.withColumn(
        "dq_valid",
        reduce(
            lambda a, b: a & b,
            [F.col(c) for c in rule_columns]
        )
    ).cache()

    stats = df.agg(
        F.count("*").alias("total"),
        F.sum(
            F.when(F.col("dq_valid"), 1).otherwise(0)
        ).alias("valid")
    ).first()

    total = stats["total"]
    valid = stats["valid"] or 0
    invalid = total - valid

    rate = valid / total if total else 0.0

    threshold = contract["dq_gate_min_pass_rate"]

    passed = total > 0 and rate >= threshold

    report = {
        "run_id": run_id,
        "dataset": "cams",
        "checked_at": checked_at,
        "source_files": source_files,
        "source_file_count": len(source_files),
        "total_rows": total,
        "valid_rows": valid,
        "invalid_rows": invalid,
        "pass_rate": rate,
        "threshold": threshold,
        "gate_passed": passed,
        "status": "PASSED" if passed else "BLOCKED"
    }

    if invalid > 0:
        (
            df.filter(~F.col("dq_valid"))
            .withColumn("dq_run_id", F.lit(run_id))
            .write.format("delta")
            .mode("append")
            .save(base + "/quarantine/cams_batch")
        )

    spark.createDataFrame([report]).write \
        .format("delta") \
        .mode("append") \
        .save(base + "/_governance/batch_quality")

    print("=" * 60)
    print("PRODUCTION BATCH QUALITY")
    print("RUN ID:", run_id)
    print("SOURCE FILES:", len(source_files))
    print("TOTAL RECORDS:", total)
    print("VALID RECORDS:", valid)
    print("INVALID RECORDS:", invalid)
    print("PASS RATE:", round(rate * 100, 4), "%")
    print("QUALITY GATE:", "PASSED" if passed else "FAILED")
    print("=" * 60)

    if not passed:
        df.unpersist()
        raise RuntimeError("QUALITY GATE BLOCKED BATCH")

    clean = df.filter(F.col("dq_valid")).select(
        *raw.columns
    )

    return clean, df
