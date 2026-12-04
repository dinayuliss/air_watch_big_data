import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch_quality_test import validate_batch

spark = (
    SparkSession.builder
    .appName("AirWatch V8 Quality Gate Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake/testing"

raw = spark.read.json(
    base + "/cams/landing/cams_invalid.json"
)

test_id = str(uuid.uuid4())

result_base = base + "/v8_fixed/results/" + test_id

try:
    assert raw.count() == 100

    # Select the first 90 known valid hourly records.
    valid_batch = raw.filter(
        F.expr("try_cast(ts as timestamp)")
        < F.lit("2024-01-04 18:00:00").cast("timestamp")
    ).filter(
        F.expr("try_cast(ts as timestamp)")
        >= F.lit("2024-01-01 00:00:00").cast("timestamp")
    )

    assert valid_batch.count() == 90

    print("=" * 60)
    print("TEST 1: VALID BATCH")

    clean, cache = validate_batch(
        spark, valid_batch, ["synthetic_valid"]
    )

    assert clean.count() == 90

    clean.write.format("delta").mode("errorifexists").save(
        result_base + "/valid_silver"
    )

    cache.unpersist()

    print("TEST 1 PASSED")
    print("VALID SILVER WRITE: SUCCESS")

    print("=" * 60)
    print("TEST 2: INVALID BATCH")

    blocked = False

    try:
        clean, cache = validate_batch(
            spark, raw, ["synthetic_invalid"]
        )

        clean.write.format("delta").mode("errorifexists").save(
            result_base + "/invalid_silver"
        )

    except RuntimeError as e:
        if str(e) != "QUALITY GATE BLOCKED BATCH":
            raise

        blocked = True
        print("INVALID BATCH BLOCKED")

    assert blocked, "Invalid batch was not blocked"

    jvm = spark._jvm

    path = jvm.org.apache.hadoop.fs.Path(
        result_base + "/invalid_silver"
    )

    fs = path.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )

    assert not fs.exists(path), "Unexpected Silver output"

    print("INVALID SILVER WRITE: NOT EXECUTED")
    print("TEST 2 PASSED")
    print("TEST ID:", test_id)
    print("ALL V8 QUALITY GATE TESTS PASSED")

finally:
    spark.stop()
