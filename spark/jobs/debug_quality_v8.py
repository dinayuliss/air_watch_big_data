from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("AirWatch V8 Quality Diagnosis")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    path = (
        "hdfs://namenode:9000/datalake/"
        "testing/v8/quarantine/cams_batch"
    )

    df = spark.read.format("delta").load(path)

    df = df.filter(
        F.col("dq_run_id")
        == "ed015e4e-6a29-4169-a8d6-63c500a69eed"
    )

    print("=" * 60)
    print("QUALITY DIAGNOSIS")
    print("TOTAL QUARANTINED:", df.count())

    rules = [
        c for c, dtype in df.dtypes
        if c.startswith("dq_")
        and dtype == "boolean"
    ]

    results = df.agg(*[
        F.sum(
            F.when(
                ~F.coalesce(F.col(c), F.lit(False)), 1
            ).otherwise(0)
        ).alias(c)
        for c in rules
    ]).first().asDict()

    print("\nFAILED RECORDS PER RULE")

    for rule, count in results.items():
        print(f"{rule:35s}: {count}")

    print("\nSAMPLE RECORDS")

    df.select(
        "province",
        "label",
        "ts",
        "dq_timestamp",
        "lat",
        "lon",
        "pm2_5",
        "pm10",
        "carbon_monoxide",
        "nitrogen_dioxide",
        "sulphur_dioxide",
        "ozone",
        "us_aqi"
    ).show(5, truncate=False)

    print("\nRULE DIAGNOSIS COMPLETE")

finally:
    spark.stop()
