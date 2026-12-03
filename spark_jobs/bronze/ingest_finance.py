"""Bronze ingestion job for Finance domain (`fx_rates`, `invoices`, `expenses`)."""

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

FX_RATES_RAW_SCHEMA = StructType(
    [
        StructField("rate_date", StringType(), nullable=True),
        StructField("currency_from", StringType(), nullable=True),
        StructField("currency_to", StringType(), nullable=True),
        StructField("rate", StringType(), nullable=True),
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


def ingest_fx_rates(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "fx_rates", f"date={batch_date}", "part-000.json")
    target_path = join_path(lakehouse_root, "bronze", "fx_rates")

    # Kurzy měn chodí jen v pracovní dny -> víkendy přeskočíme bez chyby
    if not _path_exists(spark, source_path):
        print(f"[SKIP] No fx_rates file found for batch_date={batch_date} (expected on weekends).")
        return

    raw_df = (
        spark.read.option("multiLine", "true")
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

    raw_lines = spark.read.text(source_path)
    parsed_df = raw_lines.select(
        F.from_json(F.col("value"), INVOICES_RAW_SCHEMA).alias("data")
    ).select("data.*")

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

    raw_df = (
        spark.read.option("header", "true")
        .schema(EXPENSES_RAW_SCHEMA)
        .csv(source_path)
    )

    _write_daily_bronze(raw_df, target_path, batch_date)
    print(f"Ingested {raw_df.count()} rows into bronze/expenses for batch_date={batch_date}")


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    ingest_fx_rates(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_invoices(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_expenses(spark, batch_date, resolved_landing, resolved_lakehouse)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest Finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()