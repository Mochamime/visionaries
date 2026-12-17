"""Bronze ingestion job for HR domain (`employees` CSV and `timesheets` Parquet)."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Import shared helper functions to locate folders and start/configure Spark
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

# ---------------------------------------------------------------------------
# 1. Table Schema (Column Definitions for Employees CSV)
# Every column is loaded as plain text (StringType) and allowed to be empty (nullable=True)
# so raw Bronze ingestion captures data losslessly without failing on bad formats.
# ---------------------------------------------------------------------------
EMPLOYEES_RAW_SCHEMA = StructType(
    [
        StructField("emp_id", StringType(), nullable=True),
        StructField("full_name", StringType(), nullable=True),
        StructField("department", StringType(), nullable=True),
        StructField("role", StringType(), nullable=True),
        StructField("seniority_level", StringType(), nullable=True),
        StructField("hourly_rate_eur", StringType(), nullable=True),
        StructField("hire_date", StringType(), nullable=True),
        StructField("last_promotion_date", StringType(), nullable=True),
        StructField("work_mode", StringType(), nullable=True),
        StructField("distance_km", StringType(), nullable=True),
        StructField("manager_id", StringType(), nullable=True),
        StructField("is_active", StringType(), nullable=True),
        StructField("termination_date", StringType(), nullable=True),
        StructField("churn_type", StringType(), nullable=True),
        StructField("snapshot_date", StringType(), nullable=True),
        StructField("_corrupt_record", StringType(), nullable=True),
    ]
)


# ---------------------------------------------------------------------------
# 2. Shared Helper Functions
# ---------------------------------------------------------------------------
def _path_exists(spark: SparkSession, path: str) -> bool:
    """Checks if a file exists both locally and on distributed storage (S3/HDFS)."""
    # For a normal local folder path, use standard Python to check if the file is there
    if not path.startswith(("s3://", "s3a://", "hdfs://", "gs://", "abfs://")):
        return Path(path).exists()
    # For cloud storage paths (like AWS S3 or Google Cloud), ask Spark's underlying Java engine to check
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(path), hadoop_conf)
    return fs.exists(jvm.org.apache.hadoop.fs.Path(path))


def _write_daily_bronze(df: DataFrame, target_path: str, batch_date: str) -> None:
    """Adds technical metadata and idempotently overwrites only the given day (_batch_date)."""
    # Stamp every row with 3 tracking columns (batch date, load timestamp, and source file path)
    bronze_df = (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    # Save the table in Delta format, partitioned by date (_batch_date).
    # `replaceWhere` ensures re-running this script for the same day ONLY replaces
    # that specific day's rows instead of wiping out the entire table's history.
    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .option("mergeSchema", "true")
        .save(target_path)
    )


# ---------------------------------------------------------------------------
# 3. Ingestion Functions (CSV and Parquet)
# ---------------------------------------------------------------------------
def ingest_employees(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "employees", f"date={batch_date}", "part-000.csv")
    target_path = join_path(lakehouse_root, "bronze", "employees")

    if not _path_exists(spark, source_path):
        print(f"[SKIP] No employees file found for batch_date={batch_date} at {source_path}")
        return

    # Read a standard CSV file using its first row as headers and enforcing our text-only schema
    raw_df = (
        spark.read.option("header", "true").option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(EMPLOYEES_RAW_SCHEMA)
        .csv(source_path)
    )

    _write_daily_bronze(raw_df, target_path, batch_date)
    print(f"Ingested {raw_df.count()} rows into bronze/employees for batch_date={batch_date}")


def ingest_timesheets(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "timesheets", f"date={batch_date}", "part-000.parquet")
    target_path = join_path(lakehouse_root, "bronze", "timesheets")

    if not _path_exists(spark, source_path):
        print(f"[SKIP] No timesheets file found for batch_date={batch_date} at {source_path}")
        return

    # Parquet files carry their own embedded schema and column types, so we read them directly as-is
    raw_df = spark.read.parquet(source_path).withColumn(
        "_corrupt_record", F.lit(None).cast("string")
    )

    _write_daily_bronze(raw_df, target_path, batch_date)
    print(f"Ingested {raw_df.count()} rows into bronze/timesheets for batch_date={batch_date}")


# ---------------------------------------------------------------------------
# 4. Main Runner & Command-Line Setup
# ---------------------------------------------------------------------------
def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    # Resolve default input/output root folders unless custom paths were passed in
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    # Run both HR data loaders sequentially
    ingest_employees(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_timesheets(spark, batch_date, resolved_landing, resolved_lakehouse)


def parse_args() -> argparse.Namespace:
    # Set up command-line flags (e.g., `python script.py --batch-date 2026-12-03`)
    parser = argparse.ArgumentParser(description="Ingest HR datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    # Entrypoint when the script is executed directly
    args = parse_args()
    spark = get_spark_session("bronze-ingest-hr")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        # Always shut down Spark cleanly at the end, even if an error happened
        spark.stop()