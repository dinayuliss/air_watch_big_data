from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AirWatch Multisource Integration") \
    .getOrCreate()

base = "hdfs://namenode:9000/datalake"

cams = spark.read.format("delta").load(
    base + "/cams/gold"
)

weather = spark.read.format("delta").load(
    base + "/weather/gold"
)

weather = weather.drop("label") \
    .withColumnRenamed("n_obs", "weather_n_obs")

cams = cams.withColumnRenamed(
    "n_obs", "cams_n_obs"
)

integrated = cams.join(
    weather,
    ["province", "date"],
    "inner"
).cache()

total = integrated.count()

print("CAMS DAILY RECORDS:", cams.count())
print("WEATHER DAILY RECORDS:", weather.count())
print("MATCHED RECORDS:", total)

if total == 0:
    raise RuntimeError("No matching records")

integrated.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(base + "/integrated/gold")

integrated.select(
    "province",
    "date",
    "pm2_5",
    "temperature_avg",
    "humidity_avg",
    "rainfall_total",
    "wind_speed_avg"
).orderBy("date").show(20, truncate=False)

print("INTEGRATION SUCCESS")

integrated.unpersist()
spark.stop()
