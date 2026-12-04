"""IQAir medallion pipeline - Docker architecture (Spark + Delta Lake on HDFS -> Elasticsearch).

Stages (each one is timed and written to the audit/lineage log):
  S1_bronze   landing NDJSON (HDFS)      -> bronze Delta   (append new files only)
  S2_silver   bronze Delta               -> silver Delta + quarantine Delta (DQ gate)
  S3_gold     silver Delta               -> gold Delta (city_daily, city_latest)
  S4_serve    silver + gold Delta        -> Elasticsearch indices (iqair-*)
Governance outputs: _governance/audit_log, _governance/dq_report (Delta) + gov-audit, gov-dq (ES).
"""
import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, TimestampType

import iqair_transforms as T

PLATFORM = "docker"


def delta_exists(spark, path):
    try:
        spark.read.format("delta").load(path).limit(0).collect()
        return True
    except Exception:
        return False


def for_es(df):
    """Convert timestamps/dates to ISO strings so Elasticsearch date mapping parses them."""
    for f in df.schema.fields:
        if isinstance(f.dataType, TimestampType):
            df = df.withColumn(f.name, F.date_format(f.name, "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        elif isinstance(f.dataType, DateType):
            df = df.withColumn(f.name, F.date_format(f.name, "yyyy-MM-dd"))
    return df


def es_write(df, index, id_col=None):
    w = (for_es(df).write.format("org.elasticsearch.spark.sql")
         .option("es.nodes", os.environ.get("ES_HOST", "elasticsearch"))
         .option("es.port", "9200")
         .option("es.nodes.wan.only", "true")
         .option("es.net.http.auth.user", os.environ["ES_WRITER_USER"])
         .option("es.net.http.auth.pass", os.environ["ES_WRITER_PASSWORD"]))
    if id_col:
        w = w.option("es.mapping.id", id_col)   # same id -> document overwritten (idempotent)
        if id_col == "doc_id":
            w = w.option("es.mapping.exclude", "doc_id")
    w.mode("append").save(index)


def persist_governance(spark, audit, args, L, extra):
    """Always runs (also when the DQ gate fails): audit/lineage + DQ report to Delta and ES."""
    audit_df = audit.to_df(spark)
    audit_df.write.format("delta").mode("append").save(L["audit_log"])
    if not args.skip_es:
        es_write(audit_df.withColumn("doc_id", F.concat_ws("_", "run_id", "stage")), "gov-audit", "doc_id")
        dq = (spark.read.format("delta").load(L["dq_report"]).where(F.col("run_id") == args.run_id)
              .withColumn("doc_id", F.concat_ws("_", "run_id", "rule_id")))
        if dq.limit(1).count():
            es_write(dq, "gov-dq", "doc_id")
    print(audit.summary(extra))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%SZ"))
    ap.add_argument("--contract", default="/opt/governance/data_contract.json")
    ap.add_argument("--skip-es", action="store_true")
    args = ap.parse_args()

    contract = json.load(open(args.contract))
    L = contract["layers"]
    spark = SparkSession.builder.appName(f"iqair-pipeline-{args.run_id}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    audit = T.Audit(args.run_id, PLATFORM, user=os.environ.get("HADOOP_USER_NAME"))
    extra = {}

    try:
        # ---------------- S1: landing -> bronze (append only new files)
        with audit.stage("S1_bronze", "ingest_landing_to_bronze", [L["landing"]], [L["bronze"]]) as rec:
            raw = T.read_landing(spark, L["landing"])
            rec["rows_in"] = raw.count()
            new = T.to_bronze(raw)
            if delta_exists(spark, L["bronze"]):
                done = spark.read.format("delta").load(L["bronze"]).select("source_file").distinct()
                new = new.join(done, "source_file", "left_anti")
            rec["rows_out"] = new.count()
            new.write.format("delta").mode("append").save(L["bronze"])

        # ---------------- S2: bronze -> silver (+ DQ gate, quarantine)
        with audit.stage("S2_silver", "bronze_to_silver_dq", [L["bronze"]], [L["silver"], L["quarantine"]]) as rec:
            bronze = spark.read.format("delta").load(L["bronze"])
            dq_df, rule_ids = T.apply_dq(T.flatten(bronze), contract)
            threshold = contract["dq_gate_min_pass_rate"]
            dq_rows, total, n_valid, pass_rate = T.dq_report_rows(dq_df, rule_ids, args.run_id, PLATFORM, threshold)
            spark.createDataFrame(dq_rows).write.format("delta").mode("append").save(L["dq_report"])
            valid, quarantine = T.split_valid_quarantine(dq_df)
            quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(L["quarantine"])
            rec["rows_in"] = total
            extra.update({"dq_pass_rate": round(pass_rate, 4), "quarantined_rows": total - n_valid})
            if pass_rate < threshold:
                rec["status"] = "FAILED_DQ_GATE"
                rec["details"] = f"pass_rate {pass_rate:.3f} < {threshold}"
                raise RuntimeError(f"DQ gate failed: pass_rate={pass_rate:.3f} < {threshold}")
            silver = T.dedup(valid)
            silver.write.format("delta").mode("overwrite").save(L["silver"])
            rec["rows_out"] = spark.read.format("delta").load(L["silver"]).count()
            extra["duplicates_removed"] = n_valid - rec["rows_out"]

        # ---------------- S3: silver -> gold
        with audit.stage("S3_gold", "silver_to_gold", [L["silver"]], [L["gold_city_daily"], L["gold_latest"]]) as rec:
            silver = spark.read.format("delta").load(L["silver"])
            rec["rows_in"] = silver.count()
            daily, latest = T.gold_city_daily(silver), T.gold_city_latest(silver)
            daily.write.format("delta").mode("overwrite").save(L["gold_city_daily"])
            latest.write.format("delta").mode("overwrite").save(L["gold_latest"])
            rec["rows_out"] = spark.read.format("delta").load(L["gold_city_daily"]).count()

        # ---------------- S4: serve to Elasticsearch
        if not args.skip_es:
            with audit.stage("S4_serve", "gold_to_elasticsearch", [L["silver"], L["gold_city_daily"], L["gold_latest"]],
                             ["es:iqair-hourly", "es:iqair-city-daily", "es:iqair-latest"]) as rec:
                silver = spark.read.format("delta").load(L["silver"])
                hourly = (silver.select("city", "city_label", "state", "country", "ts", "obs_date", "aqius", "mainus",
                                        "aqicn", "maincn", "aqi_category", "temp_c", "humidity_pct", "pressure_hpa",
                                        "wind_ms", "wind_dir_deg", "weather_icon", "collect_run_id", "lat", "lon")
                          .withColumn("location", F.concat_ws(",", "lat", "lon"))
                          .withColumn("doc_id", F.concat_ws("_", "city", F.date_format("ts", "yyyyMMddHH"))))
                daily = (spark.read.format("delta").load(L["gold_city_daily"])
                         .withColumn("doc_id", F.concat_ws("_", "city", F.date_format("obs_date", "yyyyMMdd"))))
                latest = (spark.read.format("delta").load(L["gold_latest"])
                          .withColumn("location", F.concat_ws(",", "lat", "lon")))
                es_write(hourly, "iqair-hourly", "doc_id")
                es_write(daily, "iqair-city-daily", "doc_id")
                es_write(latest, "iqair-latest", "city")
                rec["rows_in"] = hourly.count() + daily.count() + latest.count()
                rec["rows_out"] = rec["rows_in"]
    finally:
        persist_governance(spark, audit, args, L, extra)
        spark.stop()


if __name__ == "__main__":
    main()
