"""Reference Bronze ingestion job for the `clients` full-load dataset.

This module serves as the canonical reference pattern for Bronze ingestion:
- Explicit raw schema (no silent lossy casting)
- Standardized technical metadata (`_batch_date`, `_ingested_at`, `_source_file`)
- Idempotent Delta write

Note: `clients` is a full-load table so overwriting the Delta table is
idempotent. For daily partitioned tables (`employees`, `timesheets`,
`fx_rates`, `invoices`, `expenses`, `crm_events`, `employee_surveys`),
partition by `_batch_date` and replace only the target `_batch_date`
(e.g., via `option("replaceWhere", f"_batch_date = '{batch_date}'")` or
`DeltaTable.delete(...)` followed by `append`).
"""

from __future__ import annotations

import argparse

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
# 1. Table Schema (Column Definitions)
# Every column is loaded as plain text (StringType) and allowed to be empty (nullable=True).
# In the raw "Bronze" layer, we save data safely without crashing on weird formats,
# and convert columns to proper types later in the next pipeline stage.
# ---------------------------------------------------------------------------
CLIENTS_RAW_SCHEMA = StructType(
    [
        StructField("client_id", StringType(), nullable=True),
        StructField("client_name", StringType(), nullable=True),
        StructField("tier", StringType(), nullable=True),
        StructField("_corrupt_record", StringType(), nullable=True),
    ]
)


# ---------------------------------------------------------------------------
# 2. Full-Load Ingestion Function
# ---------------------------------------------------------------------------
def ingest_clients(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> DataFrame:
    """Read raw `clients.csv` and write idempotently to `bronze/clients` Delta."""
    # Resolve default input/output root folders unless custom paths were passed in
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    # Build the input CSV path and output Delta table path
    source_path = join_path(resolved_landing, "clients", "clients.csv")
    target_path = join_path(resolved_lakehouse, "bronze", "clients")

    # Read the CSV file using its first row as headers and enforcing our text-only schema
    raw_df = spark.read.option("header", "true").option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record").schema(CLIENTS_RAW_SCHEMA).csv(source_path)

    # Stamp every row with 3 tracking columns (batch date, load timestamp, and source file path)
    bronze_df = (
        raw_df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    # Save the table in Delta format. Because `clients.csv` contains the entire client list
    # every time (a "full load"), overwriting the whole table is completely safe to re-run.
    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )
    return bronze_df


# ---------------------------------------------------------------------------
# 3. Command-Line Setup & Main Entrypoint
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    # Set up command-line flags (e.g., `python script.py --batch-date 2026-12-03`)
    parser = argparse.ArgumentParser(description="Ingest raw clients.csv into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


def main() -> None:
    # Parse command-line arguments and start a Spark session
    args = parse_args()
    spark = get_spark_session("bronze-ingest-clients")
    try:
        # Run the ingestion and print how many rows were loaded
        df = ingest_clients(
            spark,
            batch_date=args.batch_date,
            landing_root=args.landing_root,
            lakehouse_root=args.lakehouse_root,
        )
        print(f"Ingested {df.count()} rows into bronze/clients for batch_date={args.batch_date}")
    finally:
        # Always shut down Spark cleanly at the end, even if an error happened
        spark.stop()


if __name__ == "__main__":
    main()