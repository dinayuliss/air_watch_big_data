import json
import uuid
import time

from datetime import datetime, timezone

from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)


class PipelineAudit:

    def __init__(
        self,
        spark,
        dataset,
        source_files,
        run_id=None,
        base="hdfs://namenode:9000/datalake"
    ):
        self.spark = spark
        self.dataset = dataset
        self.source_files = list(source_files)
        self.run_id = run_id or str(uuid.uuid4())
        self.base = base

        self.started_at = datetime.now(timezone.utc)
        self.started_clock = time.monotonic()
        self.events = []

        print("PIPELINE RUN ID:", self.run_id, flush=True)

    def stage(self, name, status, records=None):

        event = {
            "stage": name,
            "status": status,
            "records": records,
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat()
        }

        self.events.append(event)

        print(
            "AUDIT EVENT:",
            json.dumps(event),
            flush=True
        )

    def finish(self, status, error=None):

        ended_at = datetime.now(timezone.utc)

        duration = round(
            time.monotonic() - self.started_clock, 3
        )

        schema = StructType([
            StructField("run_id", StringType(), False),
            StructField("dataset", StringType(), False),
            StructField("pipeline_version", StringType(), False),
            StructField("started_at", TimestampType(), False),
            StructField("ended_at", TimestampType(), False),
            StructField("duration_seconds", DoubleType(), False),
            StructField("source_file_count", IntegerType(), False),
            StructField("source_files", StringType(), False),
            StructField("status", StringType(), False),
            StructField("error_message", StringType(), True),
            StructField("stage_history", StringType(), False)
        ])

        row = (
            self.run_id,
            self.dataset,
            "8.0",
            self.started_at,
            ended_at,
            duration,
            len(self.source_files),
            json.dumps(self.source_files),
            status,
            str(error)[:2000] if error else None,
            json.dumps(self.events)
        )

        (
            self.spark.createDataFrame([row], schema)
            .write.format("delta")
            .mode("append")
            .save(
                self.base
                + "/_governance/pipeline_runs"
            )
        )

        print("=" * 60)
        print("PIPELINE AUDIT SAVED")
        print("RUN ID:", self.run_id)
        print("STATUS:", status)
        print("DURATION:", duration, "seconds")
        print("=" * 60, flush=True)
