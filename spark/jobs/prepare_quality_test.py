from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AirWatch Synthetic Quality Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake/testing/cams"

df = spark.read.json(
    base + "/landing/cams_invalid.json"
)

total = df.count()

assert total == 100, f"Unexpected count: {total}"

df.write.format("delta").mode("overwrite").save(
    base + "/bronze"
)

print("SYNTHETIC BRONZE RECORDS:", total)
print("TEST BRONZE SUCCESS")

spark.stop()
