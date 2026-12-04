from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Prepare Weather Incremental Test") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

source = "hdfs://namenode:9000/datalake/weather"
target = "hdfs://namenode:9000/datalake/testing/weather_incremental"

for layer in ["bronze", "silver", "gold"]:

    df = spark.read.format("delta").load(
        source + "/" + layer
    )

    date_col = (
        F.col("date") if layer == "gold"
        else F.to_date("ts")
    )

    sample = df.filter(
        (F.col("province") == "DI Yogyakarta") &
        date_col.between("2023-01-01", "2023-01-02")
    )

    count = sample.count()

    expected = 2 if layer == "gold" else 48

    assert count == expected, (
        f"{layer}: expected {expected}, got {count}"
    )

    sample.write.format("delta") \
        .mode("overwrite") \
        .save(target + "/" + layer)

    print(layer.upper(), "RECORDS:", count)

print("WEATHER TEST PREPARATION SUCCESS")

spark.stop()
