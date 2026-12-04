"""Experiment B - scale test (identical logic on Databricks).
Replicates the silver table to 100k / 1M / 5M rows and times the gold aggregation."""
import json

from pyspark.sql import SparkSession

import iqair_transforms as T

spark = SparkSession.builder.appName("iqair-scale-test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
silver = spark.read.format("delta").load("hdfs://namenode:9000/datalake/silver/iqair_hourly")
results = T.scale_test(spark, silver)
for r in results:
    print(f"rows={r['rows']:>10,}  median={r['median_s']:>7.3f}s  runs={r['runs_s']}  rows/s={r['rows_per_s']:,}")
print("SCALE_SUMMARY " + json.dumps({"platform": "docker", "results": results}))
spark.stop()
