from pyspark.sql import SparkSession
from pipeline_audit import PipelineAudit

spark = SparkSession.builder \
    .appName("Pipeline Audit Test") \
    .getOrCreate()

base = "hdfs://namenode:9000/datalake/testing/audit"

try:
    # Skenario 1: pipeline berhasil
    success = PipelineAudit(
        spark,
        "cams_test",
        ["synthetic_valid.json"],
        base=base
    )

    success.stage("INGESTION", "SUCCESS", 90)
    success.stage("QUALITY_GATE", "PASSED", 90)
    success.stage("BRONZE", "SUCCESS", 90)
    success.stage("SILVER", "SUCCESS", 90)
    success.stage("GOLD", "SUCCESS")
    success.stage("ELASTICSEARCH", "SUCCESS")

    success.finish("SUCCESS")

    # Skenario 2: pipeline diblokir
    blocked = PipelineAudit(
        spark,
        "cams_test",
        ["synthetic_invalid.json"],
        base=base
    )

    blocked.stage("INGESTION", "SUCCESS", 100)
    blocked.stage("QUALITY_GATE", "FAILED", 90)
    blocked.stage("BRONZE", "SKIPPED")
    blocked.stage("SILVER", "SKIPPED")
    blocked.stage("GOLD", "SKIPPED")
    blocked.stage("ELASTICSEARCH", "SKIPPED")

    blocked.finish(
        "BLOCKED",
        "Quality pass rate below threshold"
    )

    # Verifikasi hasil audit
    audit = spark.read.format("delta").load(
        base + "/_governance/pipeline_runs"
    )

    current = audit.filter(
        audit.run_id.isin(
            success.run_id,
            blocked.run_id
        )
    )

    current.select(
        "run_id",
        "dataset",
        "status",
        "duration_seconds",
        "error_message"
    ).show(truncate=False)

    assert current.count() == 2

    assert current.filter(
        current.status == "SUCCESS"
    ).count() == 1

    assert current.filter(
        current.status == "BLOCKED"
    ).count() == 1

    print("=" * 60)
    print("ALL PIPELINE AUDIT TESTS PASSED")
    print("=" * 60)

finally:
    spark.stop()
