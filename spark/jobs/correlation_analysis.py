from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AirWatch Optimized Correlation Analysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake"

df = spark.read.format("delta").load(
    base + "/integrated/gold"
)

df = df.filter(
    (F.col("cams_n_obs") == 24) &
    (F.col("weather_n_obs") == 24)
)

pollutants = [
    "pm2_5",
    "pm10",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "us_aqi"
]

weather_fields = [
    "temperature_avg",
    "humidity_avg",
    "rainfall_total",
    "wind_speed_avg",
    "pressure_avg",
    "cloud_cover_avg"
]

pairs = [
    (p, w)
    for p in pollutants
    for w in weather_fields
]

aggregations = []

for i, (p, w) in enumerate(pairs):

    x = F.col(p)
    y = F.col(w)

    valid = (
        x.isNotNull() &
        y.isNotNull() &
        ~F.isnan(x) &
        ~F.isnan(y) &
        (F.abs(x) < float("inf")) &
        (F.abs(y) < float("inf"))
    )

    aggregations.extend([
        F.corr(
            F.when(valid, x),
            F.when(valid, y)
        ).alias(f"corr_{i}"),

        F.count(
            F.when(valid, 1)
        ).alias(f"count_{i}")
    ])

wide = df.groupBy("province").agg(*aggregations)

structures = []

for i, (p, w) in enumerate(pairs):

    structures.append(
        F.struct(
            F.lit(p).alias("pollutant"),
            F.lit(w).alias("weather_variable"),
            F.col(f"corr_{i}").alias("correlation"),
            F.col(f"count_{i}").alias("n_samples")
        )
    )

output = wide.select(
    "province",
    F.explode(F.array(*structures)).alias("result")
).select(
    "province",
    "result.*"
)

output = output.withColumn(
    "correlation",
    F.when(
        F.isnan("correlation"),
        F.lit(None).cast("double")
    ).otherwise(F.col("correlation"))
)

output = output.withColumn(
    "sample_status",
    F.when(
        F.col("n_samples") < 30,
        "Insufficient samples"
    ).when(
        F.col("correlation").isNull(),
        "Undefined correlation"
    ).otherwise("Exploratory analysis")
)

output = output.withColumn(
    "correlation",
    F.round("correlation", 4)
).cache()

total = output.count()

print("===== CORRELATION VALIDATION =====")
print("CORRELATION RECORDS:", total)

output.agg(
    F.countDistinct("province").alias("provinces"),
    F.min("n_samples").alias("min_samples"),
    F.max("n_samples").alias("max_samples")
).show()

output.groupBy("sample_status").count().show()

print("TOP PM2.5 CORRELATIONS")

output.filter(
    F.col("pollutant") == "pm2_5"
).orderBy(
    F.abs("correlation").desc_nulls_last()
).show(20, truncate=False)

assert total == 1596

output.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(base + "/integrated/correlation")

print("CORRELATION ANALYSIS SUCCESS")

output.unpersist()
spark.stop()
