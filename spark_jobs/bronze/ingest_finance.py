"""Bronze ingestion job for Finance domain (`fx_rates`, `invoices`, `expenses`)."""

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
# 1. Table Schemas (Column Definitions)
# Every column is loaded as plain text (StringType) and allowed to be empty (nullable=True).
# In the raw "Bronze" layer, we save data safely without crashing on weird formats,
# and convert columns to proper numbers or dates later in the next pipeline stage.
# ---------------------------------------------------------------------------
FX_RATES_RAW_SCHEMA = StructType(
    [
        StructField("rate_date", StringType(), nullable=True),
        StructField("currency_from", StringType(), nullable=True),
        StructField("currency_to", StringType(), nullable=True),
        StructField("rate", StringType(), nullable=True),
        StructField("_corrupt_record", StringType(), nullable=True),
    ]
)

INVOICES_RAW_SCHEMA = StructType(
    [
        StructField("inv_id", StringType(), nullable=True),
        StructField("client_id", StringType(), nullable=True),
        StructField("project_id", StringType(), nullable=True),
        StructField("amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("issued_at", StringType(), nullable=True),
        StructField("paid_at", StringType(), nullable=True),
        StructField("_corrupt_record", StringType(), nullable=True),
    ]
)

EXPENSES_RAW_SCHEMA = StructType(
    [
        StructField("exp_id", StringType(), nullable=True),
        StructField("department", StringType(), nullable=True),
        StructField("category", StringType(), nullable=True),
        StructField("amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("expense_date", StringType(), nullable=True),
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
    # Add 3 tracking columns so we always know which date batch a row came from, when it loaded, and from which file
    bronze_df = (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    # Save the table in Delta format, organized into folders by date (_batch_date).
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
# 3. Ingestion Functions (One per file format: JSON, JSONL, and CSV)
# ---------------------------------------------------------------------------
def ingest_fx_rates(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    # Build the input file path and output Delta table path
    source_path = join_path(landing_root, "fx_rates", f"date={batch_date}", "part-000.json")
    target_path = join_path(lakehouse_root, "bronze", "fx_rates")

    # Exchange rates arrive only on business days -> skip weekends without error
    if not _path_exists(spark, source_path):
        print(f"[SKIP] No fx_rates file found for batch_date={batch_date} (expected on weekends).")
        return

    # Read a standard multi-line JSON file using our predefined column schema
    raw_df = (
        spark.read.option("multiLine", "true").option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(FX_RATES_RAW_SCHEMA)
        .json(source_path)
    )

    _write_daily_bronze(raw_df, target_path, batch_date)
    print(f"Ingested {raw_df.count()} rows into bronze/fx_rates for batch_date={batch_date}")


def ingest_invoices(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "invoices", f"date={batch_date}", "part-000.jsonl")
    target_path = join_path(lakehouse_root, "bronze", "invoices")

    if not _path_exists(spark, source_path):
        print(f"[SKIP] No invoices file found for batch_date={batch_date} at {source_path}")
        return

    # Read JSONL (one JSON object per line); malformed lines are kept in _corrupt_record
    parsed_df = (
        spark.read.option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(INVOICES_RAW_SCHEMA)
        .json(source_path)
    )

    _write_daily_bronze(parsed_df, target_path, batch_date)
    print(f"Ingested {parsed_df.count()} rows into bronze/invoices for batch_date={batch_date}")


def ingest_expenses(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "expenses", f"date={batch_date}", "part-000.csv")
    target_path = join_path(lakehouse_root, "bronze", "expenses")

    if not _path_exists(spark, source_path):
        print(f"[SKIP] No expenses file found for batch_date={batch_date} at {source_path}")
        return

    # Read a standard comma-separated file (CSV) where the first row contains column headers
    raw_df = (
        spark.read.option("header", "true").option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(EXPENSES_RAW_SCHEMA)
        .csv(source_path)
    )

    _write_daily_bronze(raw_df, target_path, batch_date)
    print(f"Ingested {raw_df.count()} rows into bronze/expenses for batch_date={batch_date}")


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

    # Run all three data loaders one after another
    ingest_fx_rates(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_invoices(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_expenses(spark, batch_date, resolved_landing, resolved_lakehouse)


def parse_args() -> argparse.Namespace:
    # Set up command-line flags (e.g., `python script.py --batch-date 2026-12-03`)
    parser = argparse.ArgumentParser(description="Ingest Finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    # Entrypoint when the script is executed directly
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        # Always shut down Spark cleanly at the end, even if an error happened
        spark.stop()