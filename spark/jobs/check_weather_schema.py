from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Weather Schema Validation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

base = "hdfs://namenode:9000/datalake/weather"

for layer in ["bronze", "silver", "gold"]:
    print(f"\n===== WEATHER {layer.upper()} =====")

    df = spark.read.format("delta").load(
        base + "/" + layer
    )

    df.printSchema()

    print("TOTAL RECORDS:", df.count())

spark.stop()
