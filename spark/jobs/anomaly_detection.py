from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("AirWatch Anomaly Detection") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake"

df = spark.read.format("delta").load(
    base + "/cams/gold"
)

df = df.filter(
    (F.col("n_obs") == 24) &
    F.col("pm2_5").isNotNull()
)

df = df.withColumn(
    "day_number",
    F.datediff("date", F.lit("1970-01-01"))
)

window = Window.partitionBy("province") \
    .orderBy("day_number") \
    .rangeBetween(-30, -1)

df = df.withColumn(
    "rolling_mean",
    F.avg("pm2_5").over(window)
).withColumn(
    "rolling_std",
    F.stddev_samp("pm2_5").over(window)
).withColumn(
    "baseline_count",
    F.count("pm2_5").over(window)
)

df = df.withColumn(
    "z_score",
    F.when(
        (F.col("baseline_count") >= 20) &
        (F.col("rolling_std") > 0),
        (F.col("pm2_5") - F.col("rolling_mean"))
        / F.col("rolling_std")
    )
)

df = df.withColumn(
    "anomaly_status",
    F.when(
        F.col("z_score").isNull(),
        "Insufficient baseline"
    ).when(
        F.col("z_score") >= 3,
        "Extreme spike"
    ).when(
        F.col("z_score") >= 2,
        "Significant spike"
    ).when(
        F.col("z_score") <= -2,
        "Unusual decrease"
    ).otherwise("Normal")
)

df = df.withColumn(
    "is_anomaly",
    F.when(
        F.col("z_score").isNull(), False
    ).otherwise(
        F.abs(F.col("z_score")) >= 2
    )
)

df = df.withColumn(
    "z_score", F.round("z_score", 4)
).cache()

print("TOTAL RECORDS:", df.count())

df.groupBy("anomaly_status") \
    .count().show(truncate=False)

df.filter(
    F.col("is_anomaly") == True
).select(
    "province",
    "date",
    "pm2_5",
    "rolling_mean",
    "z_score",
    "anomaly_status"
).orderBy(
    F.desc("z_score")
).show(20, truncate=False)

df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(base + "/analytics/anomaly")

print("ANOMALY RECORDS:",
      df.filter(F.col("is_anomaly")).count())

print("ANOMALY DETECTION SUCCESS")

df.unpersist()
spark.stop()
