from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Weather Incremental Validation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake/testing/weather_incremental"

print("===== WEATHER IDEMPOTENCY VALIDATION =====")

for layer in ["bronze", "silver", "gold"]:

    df = spark.read.format("delta").load(
        base + "/" + layer
    )

    keys = (
        ["province", "date"]
        if layer == "gold"
        else ["province", "ts"]
    )

    total = df.count()

    unique = df.select(*keys).distinct().count()

    expected = 3 if layer == "gold" else 72

    print("LAYER:", layer.upper())
    print("TOTAL RECORDS:", total)
    print("UNIQUE RECORDS:", unique)
    print("DUPLICATE RECORDS:", total - unique)

    assert total == expected
    assert total == unique

    if layer == "gold":
        assert df.filter(
            F.col("n_obs").isNull() |
            (F.col("n_obs") != 24)
        ).count() == 0

print("WEATHER IDEMPOTENCY TEST PASSED")

spark.stop()
