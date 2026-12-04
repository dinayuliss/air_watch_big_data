from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AirWatch Integration Validation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake"

cams = spark.read.format("delta").load(base + "/cams/gold")
weather = spark.read.format("delta").load(base + "/weather/gold")
df = spark.read.format("delta").load(base + "/integrated/gold")

keys = ["province", "date"]

total = df.count()
unique = df.select(*keys).distinct().count()

missing_weather = cams.join(
    weather.select(*keys), keys, "left_anti"
).count()

missing_cams = weather.join(
    cams.select(*keys), keys, "left_anti"
).count()

incomplete = df.filter(
    F.col("cams_n_obs").isNull() |
    F.col("weather_n_obs").isNull() |
    (F.col("cams_n_obs") != 24) |
    (F.col("weather_n_obs") != 24)
).count()

print("===== INTEGRATION VALIDATION =====")
print("TOTAL RECORDS:", total)
print("UNIQUE KEYS:", unique)
print("DUPLICATE KEYS:", total - unique)
print("MISSING WEATHER:", missing_weather)
print("MISSING CAMS:", missing_cams)
print("INCOMPLETE DAYS:", incomplete)

df.agg(
    F.countDistinct("province").alias("provinces"),
    F.min("date").alias("start_date"),
    F.max("date").alias("end_date")
).show()

assert total == 54416
assert total == unique
assert missing_weather == 0
assert missing_cams == 0
assert incomplete == 0

print("INTEGRATION VALIDATION PASSED")

spark.stop()
