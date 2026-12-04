import sys
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

spark = SparkSession.builder \
    .appName("AirWatch Weather Incremental ETL") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake/testing/weather_incremental"

files = sys.argv[1:]

if not files:
    raise ValueError("No input files supplied")

if any(not re.fullmatch(
    r"weather_[A-Za-z0-9_.-]+\.json", name
) for name in files):
    raise ValueError("Invalid input filename")

paths = [
    base + "/landing/" + name
    for name in files
]

fields = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "cloud_cover"
]

def merge_delta(df, path, keys):

    target = DeltaTable.forPath(spark, path)

    condition = " AND ".join(
        f"t.{k} = s.{k}" for k in keys
    )

    target.alias("t").merge(
        df.alias("s"),
        condition
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()

raw = spark.read.json(paths).cache()

required = [
    "province", "label", "ts", "lat", "lon"
] + fields

missing = set(required) - set(raw.columns)

if missing:
    raise ValueError(
        f"Missing required columns: {missing}"
    )

total = raw.count()

clean = raw.withColumn(
    "ts",
    F.expr("try_cast(ts as timestamp)")
)

for field in fields + ["lat", "lon"]:
    clean = clean.withColumn(
        field,
        F.expr(f"try_cast({field} as double)")
    )

valid = F.lit(True)

for field in required:
    valid = valid & F.col(field).isNotNull()

for field in fields + ["lat", "lon"]:
    valid = (
        valid &
        ~F.isnan(field) &
        (F.abs(F.col(field)) < float("inf"))
    )

valid = (
    valid &
    (F.length(F.trim("province")) > 0) &
    F.col("lat").between(-11.5, 6.5) &
    F.col("lon").between(94.5, 141.5) &
    F.col("relative_humidity_2m").between(0, 100) &
    F.col("cloud_cover").between(0, 100) &
    F.col("wind_direction_10m").between(0, 360) &
    (F.col("precipitation") >= 0) &
    (F.col("wind_speed_10m") >= 0) &
    (F.col("surface_pressure") > 0) &
    (F.minute("ts") == 0) &
    (F.second("ts") == 0) &
    (F.col("ts") >= F.lit("2023-01-01").cast("timestamp")) &
    (F.col("ts") <= F.current_timestamp())
)

clean = clean.withColumn(
    "dq_valid",
    F.coalesce(valid, F.lit(False))
).cache()

invalid = clean.filter(
    ~F.col("dq_valid")
).count()

duplicates = total - clean.select(
    "province", "ts"
).distinct().count()

print("===== WEATHER QUALITY GATE =====")
print("INPUT RECORDS:", total)
print("INVALID RECORDS:", invalid)
print("DUPLICATE RECORDS:", duplicates)

if total == 0 or invalid > 0 or duplicates > 0:
    print("QUALITY GATE: BLOCKED")
    raise RuntimeError("Invalid Weather batch")

clean = clean.drop("dq_valid")

affected = clean.select(
    "province",
    F.to_date("ts").alias("date")
).distinct()

existing = spark.read.format("delta").load(
    base + "/silver"
)

existing_keys = existing.select(
    "province", "ts"
).withColumn(
    "date", F.to_date("ts")
).join(
    affected,
    ["province", "date"],
    "inner"
)

incoming_keys = clean.select(
    "province", "ts"
).withColumn(
    "date", F.to_date("ts")
)

coverage = existing_keys.unionByName(
    incoming_keys
).groupBy(
    "province", "date"
).agg(
    F.countDistinct("ts").alias("n_obs")
)

incomplete = coverage.filter(
    F.col("n_obs") != 24
).count()

print("INCOMPLETE DAYS:", incomplete)

if incomplete > 0:
    raise RuntimeError("Incomplete Weather days")

print("QUALITY GATE: PASSED")

merge_delta(
    raw,
    base + "/bronze",
    ["province", "ts"]
)

merge_delta(
    clean,
    base + "/silver",
    ["province", "ts"]
)

silver = spark.read.format("delta").load(
    base + "/silver"
)

daily = silver.withColumn(
    "date", F.to_date("ts")
).join(
    affected,
    ["province", "date"],
    "inner"
).groupBy(
    "province", "label", "date"
).agg(
    F.avg("temperature_2m").alias("temperature_avg"),
    F.min("temperature_2m").alias("temperature_min"),
    F.max("temperature_2m").alias("temperature_max"),
    F.avg("relative_humidity_2m").alias("humidity_avg"),
    F.sum("precipitation").alias("rainfall_total"),
    F.avg("wind_speed_10m").alias("wind_speed_avg"),
    F.avg("surface_pressure").alias("pressure_avg"),
    F.avg("cloud_cover").alias("cloud_cover_avg"),
    F.count("*").alias("n_obs")
).cache()

daily_count = daily.count()

if daily_count != daily.select(
    "province", "date"
).distinct().count():
    raise RuntimeError("Duplicate Gold keys")

merge_delta(
    daily,
    base + "/gold",
    ["province", "date"]
)

print("UPDATED HOURLY RECORDS:", total)
print("UPDATED DAILY RECORDS:", daily_count)
print("WEATHER INCREMENTAL SUCCESS")

daily.unpersist()
clean.unpersist()
raw.unpersist()

spark.stop()
