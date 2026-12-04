from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AirWatch Weather ETL") \
    .getOrCreate()

base = "hdfs://namenode:9000/datalake/weather"

fields = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "cloud_cover"
]

# 1. Read raw data
raw = spark.read.json(base + "/landing/*.json")

print("RAW RECORDS:", raw.count())

# 2. Bronze layer
raw.write.format("delta") \
    .mode("overwrite") \
    .save(base + "/bronze")

# 3. Silver layer
clean = raw.withColumn("ts", F.to_timestamp("ts"))

for field in fields:
    clean = clean.withColumn(
        field, F.col(field).cast("double")
    )

clean = clean.dropna(
    subset=["province", "ts"] + fields
)

clean = clean.filter(
    F.col("relative_humidity_2m").between(0, 100)
    & F.col("cloud_cover").between(0, 100)
    & F.col("wind_direction_10m").between(0, 360)
    & (F.col("wind_speed_10m") >= 0)
    & (F.col("precipitation") >= 0)
    & (F.col("surface_pressure") > 0)
)

clean = clean.dropDuplicates(["province", "ts"])

clean.write.format("delta") \
    .mode("overwrite") \
    .save(base + "/silver")

print("VALID RECORDS:", clean.count())

# 4. Gold layer
daily = clean.withColumn(
    "date", F.to_date("ts")
).groupBy("province", "label", "date").agg(
    F.avg("temperature_2m").alias("temperature_avg"),
    F.min("temperature_2m").alias("temperature_min"),
    F.max("temperature_2m").alias("temperature_max"),
    F.avg("relative_humidity_2m").alias("humidity_avg"),
    F.sum("precipitation").alias("rainfall_total"),
    F.avg("wind_speed_10m").alias("wind_speed_avg"),
    F.avg("surface_pressure").alias("pressure_avg"),
    F.avg("cloud_cover").alias("cloud_cover_avg"),
    F.count("*").alias("n_obs")
)

daily.write.format("delta") \
    .mode("overwrite") \
    .save(base + "/gold")

print("DAILY RECORDS:", daily.count())

daily.orderBy("date").show(20, truncate=False)

print("WEATHER ETL SUCCESS")

spark.stop()
