"""Bronze ingestion job for `crm_events` and `employee_surveys` (JSONL batches)."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

CRM_EVENTS_RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=True),
        StructField("client_id", StringType(), nullable=True),
        StructField("event_type", StringType(), nullable=True),
        StructField("timestamp", StringType(), nullable=True),
        StructField("payload", StringType(), nullable=True),
    ]
)

EMPLOYEE_SURVEYS_RAW_SCHEMA = StructType(
    [
        StructField("survey_id", StringType(), nullable=True),
        StructField("emp_id", StringType(), nullable=True),
        StructField("submitted_at", StringType(), nullable=True),
        StructField("enps_score", StringType(), nullable=True),
        StructField("overall_comment", StringType(), nullable=True),
        StructField("answers", StringType(), nullable=True),
    ]
)


def _path_exists(spark: SparkSession, path: str) -> bool:
    """Ověří existenci souboru lokálně i na distribuovaném úložišti (S3/HDFS)."""
    if not path.startswith(("s3://", "s3a://", "hdfs://", "gs://", "abfs://")):
        return Path(path).exists()
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(path), hadoop_conf)
    return fs.exists(jvm.org.apache.hadoop.fs.Path(path))


def _write_daily_bronze(df: DataFrame, target_path: str, batch_date: str) -> None:
    """Přidá technická metadata a idempotentně přepíše pouze daný den (_batch_date)."""
    bronze_df = (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .option("mergeSchema", "true")
        .save(target_path)
    )


def ingest_crm_events(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "crm_events", f"date={batch_date}", "part-000.jsonl")
    target_path = join_path(lakehouse_root, "bronze", "crm_events")

    if not _path_exists(spark, source_path):
        print(f"[SKIP] No crm_events file found for batch_date={batch_date} at {source_path}")
        return

    raw_lines = spark.read.text(source_path)
    parsed_df = raw_lines.select(
        F.from_json(F.col("value"), CRM_EVENTS_RAW_SCHEMA).alias("data")
    ).select("data.*")

    _write_daily_bronze(parsed_df, target_path, batch_date)
    print(f"Ingested {parsed_df.count()} rows into bronze/crm_events for batch_date={batch_date}")


def ingest_employee_surveys(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "employee_surveys", f"date={batch_date}", "part-000.jsonl")
    target_path = join_path(lakehouse_root, "bronze", "employee_surveys")

    if not _path_exists(spark, source_path):
        print(f"[SKIP] No employee_surveys drop for batch_date={batch_date}")
        return

    raw_lines = spark.read.text(source_path)
    parsed_df = raw_lines.select(
        F.from_json(F.col("value"), EMPLOYEE_SURVEYS_RAW_SCHEMA).alias("data")
    ).select("data.*")

    _write_daily_bronze(parsed_df, target_path, batch_date)
    print(f"Ingested {parsed_df.count()} rows into bronze/employee_surveys for batch_date={batch_date}")


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    ingest_crm_events(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_employee_surveys(spark, batch_date, resolved_landing, resolved_lakehouse)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest CRM & Survey datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-crm-surveys")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()