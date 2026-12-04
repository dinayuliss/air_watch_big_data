"""Experiment E5 - export gold_city_daily to CSV (compare with the Databricks export)."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("iqair-export-gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = (spark.read.format("delta").load("hdfs://namenode:9000/datalake/gold/city_daily")
      .select("city", "obs_date", "avg_aqius", "max_aqius", "min_aqius", "n_obs").orderBy("city", "obs_date"))
df.show(50, truncate=False)
import csv
with open("/opt/jobs/gold_city_daily_docker.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(df.columns)
    w.writerows([list(r) for r in df.collect()])
print("written: spark/jobs/gold_city_daily_docker.csv")
spark.stop()
