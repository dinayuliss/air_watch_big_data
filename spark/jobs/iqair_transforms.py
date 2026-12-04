"""Shared, platform-neutral transformation logic for the IQAir medallion pipeline.

The SAME file is used by:
  - Docker architecture  : spark-submit --py-files /opt/jobs/iqair_transforms.py
  - Databricks           : uploaded as a workspace file next to the notebooks
so both platforms run identical bronze -> silver -> gold logic and identical
data-quality rules. Only I/O (HDFS paths vs Unity Catalog tables) differs.
"""
import getpass
import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType)

# --------------------------------------------------------------------------- schema
_POLLUTION = StructType([
    StructField("ts", StringType()), StructField("aqius", IntegerType()),
    StructField("mainus", StringType()), StructField("aqicn", IntegerType()),
    StructField("maincn", StringType()),
])
_WEATHER = StructType([
    StructField("ts", StringType()), StructField("ic", StringType()),
    StructField("hu", DoubleType()), StructField("pr", DoubleType()),
    StructField("tp", DoubleType()), StructField("wd", DoubleType()),
    StructField("ws", DoubleType()), StructField("heatIndex", DoubleType()),
])
RAW_SCHEMA = StructType([
    StructField("collect_run_id", StringType()),
    StructField("request", StructType([
        StructField("label", StringType()), StructField("lat", DoubleType()),
        StructField("lon", DoubleType()),
    ])),
    StructField("fetched_at", StringType()),
    StructField("http_status", IntegerType()),
    StructField("response", StructType([
        StructField("status", StringType()),
        StructField("data", StructType([
            StructField("city", StringType()), StructField("state", StringType()),
            StructField("country", StringType()), StructField("message", StringType()),
            StructField("location", StructType([
                StructField("type", StringType()),
                StructField("coordinates", ArrayType(DoubleType())),
            ])),
            StructField("current", StructType([
                StructField("pollution", _POLLUTION), StructField("weather", _WEATHER),
            ])),
        ])),
    ])),
])


# --------------------------------------------------------------------------- bronze
def read_landing(spark, landing_path):
    """Read raw NDJSON files with an explicit schema (schema-on-read, no inference)."""
    return (spark.read.schema(RAW_SCHEMA).json(landing_path)
            .withColumn("source_file", F.col("_metadata.file_path")))


def to_bronze(raw_df):
    """Bronze = raw record kept intact + ingestion metadata."""
    return (raw_df
            .withColumn("ingest_date", F.to_date(F.substring("collect_run_id", 1, 8), "yyyyMMdd"))
            .withColumn("bronze_loaded_at", F.current_timestamp()))


# --------------------------------------------------------------------------- silver
def aqi_category(col):
    """US EPA AQI categories."""
    c = F.col(col) if isinstance(col, str) else col
    return (F.when(c <= 50, "Good")
            .when(c <= 100, "Moderate")
            .when(c <= 150, "Unhealthy for Sensitive Groups")
            .when(c <= 200, "Unhealthy")
            .when(c <= 300, "Very Unhealthy")
            .otherwise("Hazardous"))


def flatten(bronze_df):
    d = "response.data"
    return (bronze_df.select(
        "collect_run_id", "source_file", "ingest_date",
        F.col("request.label").alias("city_label"),
        "http_status",
        F.col("response.status").alias("api_status"),
        F.col(f"{d}.message").alias("api_message"),
        F.col(f"{d}.city").alias("city"),
        F.col(f"{d}.state").alias("state"),
        F.col(f"{d}.country").alias("country"),
        F.col(f"{d}.location.coordinates").getItem(1).alias("lat"),
        F.col(f"{d}.location.coordinates").getItem(0).alias("lon"),
        F.to_timestamp(F.col(f"{d}.current.pollution.ts")).alias("ts"),
        F.col(f"{d}.current.pollution.aqius").alias("aqius"),
        F.col(f"{d}.current.pollution.mainus").alias("mainus"),
        F.col(f"{d}.current.pollution.aqicn").alias("aqicn"),
        F.col(f"{d}.current.pollution.maincn").alias("maincn"),
        F.col(f"{d}.current.weather.tp").alias("temp_c"),
        F.col(f"{d}.current.weather.hu").alias("humidity_pct"),
        F.col(f"{d}.current.weather.pr").alias("pressure_hpa"),
        F.col(f"{d}.current.weather.ws").alias("wind_ms"),
        F.col(f"{d}.current.weather.wd").alias("wind_dir_deg"),
        F.col(f"{d}.current.weather.ic").alias("weather_icon"),
        F.to_timestamp("fetched_at").alias("fetched_at"),
    )
        .withColumn("ts_wib", F.from_utc_timestamp("ts", "Asia/Jakarta"))
        .withColumn("obs_date", F.to_date("ts_wib"))
        .withColumn("aqi_category", aqi_category("aqius")))


def apply_dq(df, contract):
    """Evaluate every rule from the data contract; add array column dq_failed."""
    rules = {r["id"]: r for r in contract["dq_rules"]}
    nn = rules["DQ02_not_null"]["columns"]
    rng = rules["DQ03_aqi_range"]
    fut = rules["DQ04_ts_not_future"]["max_future_minutes"]
    box = rules["DQ05_geo_bbox_indonesia"]
    checks = {
        "DQ01_api_success": (F.col("http_status") == 200) & (F.col("api_status") == "success"),
        "DQ02_not_null": reduce(lambda a, b: a & b, [F.col(c).isNotNull() for c in nn]),
        "DQ03_aqi_range": F.col(rng["column"]).between(rng["min"], rng["max"]),
        "DQ04_ts_not_future": F.col("ts") <= F.current_timestamp() + F.expr(f"INTERVAL {fut} MINUTES"),
        "DQ05_geo_bbox_indonesia": F.col("lat").between(*box["lat"]) & F.col("lon").between(*box["lon"]),
    }
    failed = F.array(*[F.when(~F.coalesce(cond, F.lit(False)), F.lit(rid)) for rid, cond in checks.items()])
    return df.withColumn("dq_failed", F.filter(failed, lambda x: x.isNotNull())), list(checks)


def split_valid_quarantine(dq_df):
    valid = dq_df.where(F.size("dq_failed") == 0).drop("dq_failed")
    quarantine = dq_df.where(F.size("dq_failed") > 0).withColumn("quarantined_at", F.current_timestamp())
    return valid, quarantine


def dedup(valid_df):
    """One row per (city, observation hour); keep the latest collection run."""
    w = Window.partitionBy("city", "ts").orderBy(F.col("collect_run_id").desc())
    return valid_df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def dq_report_rows(dq_df, rule_ids, run_id, platform, threshold):
    total = dq_df.count()
    failed_counts = {r["rule"]: r["n"] for r in
                     dq_df.select(F.explode("dq_failed").alias("rule")).groupBy("rule")
                     .agg(F.count("*").alias("n")).collect()}
    n_valid = dq_df.where(F.size("dq_failed") == 0).count()
    pass_rate = (n_valid / total) if total else 0.0
    now = datetime.now(timezone.utc).isoformat()
    rows = [{"run_id": run_id, "platform": platform, "rule_id": rid,
             "failed_rows": int(failed_counts.get(rid, 0)), "total_rows": int(total),
             "pass_rate": float(pass_rate), "gate_threshold": float(threshold),
             "gate_passed": bool(pass_rate >= threshold), "checked_at": now} for rid in rule_ids]
    return rows, total, n_valid, pass_rate


# --------------------------------------------------------------------------- gold
def gold_city_daily(silver_df):
    return (silver_df.groupBy("city", "state", "obs_date").agg(
        F.round(F.avg("aqius"), 1).alias("avg_aqius"),
        F.max("aqius").alias("max_aqius"),
        F.min("aqius").alias("min_aqius"),
        F.count("*").alias("n_obs"),
        F.sum(F.when(F.col("aqius") > 100, 1).otherwise(0)).alias("hours_unhealthy"),
        F.mode("mainus").alias("dominant_pollutant"),
        F.round(F.avg("temp_c"), 1).alias("avg_temp_c"),
        F.round(F.avg("humidity_pct"), 1).alias("avg_humidity_pct"),
        F.round(F.avg("wind_ms"), 2).alias("avg_wind_ms"),
    ).withColumn("avg_category", aqi_category("avg_aqius")))


def gold_city_latest(silver_df):
    w = Window.partitionBy("city").orderBy(F.col("ts").desc())
    return (silver_df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
            .select("city", "state", "lat", "lon", "ts", "obs_date", "aqius", "mainus",
                    "aqi_category", "temp_c", "humidity_pct", "wind_ms"))


# --------------------------------------------------------------------------- governance: audit / lineage
AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("platform", StringType()),
    StructField("stage", StringType()), StructField("job", StringType()),
    StructField("inputs", StringType()), StructField("outputs", StringType()),
    StructField("rows_in", LongType()), StructField("rows_out", LongType()),
    StructField("status", StringType()), StructField("user", StringType()),
    StructField("started_at", StringType()), StructField("ended_at", StringType()),
    StructField("duration_s", DoubleType()), StructField("details", StringType()),
])


class Audit:
    """Collects one lineage/audit record per pipeline stage (inputs -> outputs, rows, time, user)."""

    def __init__(self, run_id, platform, user=None):
        self.run_id, self.platform = run_id, platform
        self.user = user or getpass.getuser()
        self.records = []

    @contextmanager
    def stage(self, stage, job, inputs, outputs):
        rec = {"run_id": self.run_id, "platform": self.platform, "stage": stage, "job": job,
               "inputs": ",".join(inputs), "outputs": ",".join(outputs),
               "rows_in": None, "rows_out": None, "status": "SUCCESS", "user": self.user,
               "started_at": datetime.now(timezone.utc).isoformat(), "details": ""}
        t0 = time.perf_counter()
        try:
            yield rec
        except Exception as e:
            if rec["status"] == "SUCCESS":
                rec["status"] = "FAILED"
            rec["details"] = rec["details"] or f"{type(e).__name__}: {e}"[:500]
            raise
        finally:
            rec["ended_at"] = datetime.now(timezone.utc).isoformat()
            rec["duration_s"] = round(time.perf_counter() - t0, 3)
            self.records.append(rec)

    def to_df(self, spark):
        return (spark.createDataFrame(self.records, AUDIT_SCHEMA)
                .withColumn("started_at", F.to_timestamp("started_at"))
                .withColumn("ended_at", F.to_timestamp("ended_at")))

    def summary(self, extra=None):
        out = {"run_id": self.run_id, "platform": self.platform,
               "stages": {r["stage"]: {"duration_s": r["duration_s"], "rows_in": r["rows_in"],
                                       "rows_out": r["rows_out"], "status": r["status"]}
                          for r in self.records},
               "total_duration_s": round(sum(r["duration_s"] for r in self.records), 3)}
        out.update(extra or {})
        return "EXPERIMENT_SUMMARY " + json.dumps(out, default=str)


# --------------------------------------------------------------------------- experiment B: scale test
def scale_test(spark, silver_df, target_rows=(100_000, 1_000_000, 5_000_000), repeats=3):
    """Replicate silver rows to N rows and time the gold aggregation (compute only)."""
    base = silver_df.select("city", "obs_date", "aqius")
    n_base = base.count()
    results = []
    for target in target_rows:
        k = -(-target // n_base)  # ceil
        df = (base.crossJoin(spark.range(k).withColumnRenamed("id", "rep"))
              .withColumn("city_key", F.concat_ws("#", "city", (F.col("rep") % 500).cast("string")))
              .withColumn("aqius", F.least(F.lit(500), F.greatest(
                  F.lit(0), F.col("aqius") + (F.rand(42) * 20 - 10).cast("int")))))
        times = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            rows = (df.groupBy("city_key", "obs_date")
                    .agg(F.avg("aqius"), F.max("aqius"), F.min("aqius"), F.count("*"),
                         F.percentile_approx("aqius", 0.5))
                    .collect())
            times.append(round(time.perf_counter() - t0, 3))
        times.sort()
        rows_total = n_base * k
        results.append({"rows": rows_total, "groups": len(rows), "runs_s": times,
                        "median_s": times[len(times) // 2],
                        "rows_per_s": int(rows_total / times[len(times) // 2])})
    return results
