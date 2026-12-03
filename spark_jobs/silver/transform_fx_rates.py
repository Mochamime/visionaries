"""Silver FX calendar spine & LOCF forward-fill for `silver_fx_rates_daily`."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

# All 6 directed currency pairs across (EUR, USD, CZK)
CURRENCY_PAIRS: list[tuple[str, str]] = [
    ("EUR", "USD"),
    ("USD", "EUR"),
    ("EUR", "CZK"),
    ("CZK", "EUR"),
    ("USD", "CZK"),
    ("CZK", "USD"),
]


def build_fx_rates_daily(
    bronze_fx_df: DataFrame,
    batch_date: str,
    start_date: str = "2026-01-01",
) -> DataFrame:
    """Build a complete daily FX calendar spine and forward-fill missing weekend/holiday rates."""
    spark = bronze_fx_df.sparkSession

    # 1. Clean & deduplicate Bronze FX rates up to `batch_date`
    cleaned_fx = (
        bronze_fx_df.select(
            F.to_date(F.trim(F.col("rate_date"))).alias("rate_date"),
            F.upper(F.trim(F.col("currency_from"))).alias("currency_from"),
            F.upper(F.trim(F.col("currency_to"))).alias("currency_to"),
            F.col("rate").cast(DoubleType()).alias("raw_rate"),
            F.col("_ingested_at"),
        )
        .filter(
            F.col("rate_date").isNotNull()
            & (F.col("rate_date") >= F.to_date(F.lit(start_date)))
            & (F.col("rate_date") <= F.to_date(F.lit(batch_date)))
            & F.col("raw_rate").isNotNull()
        )
    )

    # Deterministic deduplication per (rate_date, currency_from, currency_to)
    dedup_w = Window.partitionBy("rate_date", "currency_from", "currency_to").orderBy(
        F.col("_ingested_at").desc()
    )
    deduped_fx = (
        cleaned_fx.withColumn("_rn", F.row_number().over(dedup_w))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_ingested_at")
    )

    # 2. Generate complete calendar spine (start_date .. batch_date) x 6 currency pairs
    calendar_df = spark.sql(
        f"SELECT explode(sequence(to_date('{start_date}'), to_date('{batch_date}'), interval 1 day)) AS rate_date"
    )
    pairs_df = spark.createDataFrame(CURRENCY_PAIRS, ["currency_from", "currency_to"])
    spine_df = calendar_df.crossJoin(pairs_df)

    # 3. Left-join Bronze rates onto spine & forward-fill (LOCF) missing weekend/holiday rates
    joined_df = spine_df.join(
        deduped_fx,
        on=["rate_date", "currency_from", "currency_to"],
        how="left",
    )

    locf_w = (
        Window.partitionBy("currency_from", "currency_to")
        .orderBy(F.col("rate_date").asc())
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    silver_df = (
        joined_df.withColumn("rate", F.last("raw_rate", ignorenulls=True).over(locf_w))
        .withColumn("is_forward_filled", F.col("raw_rate").isNull() & F.col("rate").isNotNull())
        .drop("raw_rate")
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_processed_at", F.current_timestamp())
    )

    return silver_df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Build and write `silver/silver_fx_rates_daily` idempotently."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    bronze_path = join_path(resolved_lakehouse, "bronze", "fx_rates")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_fx_rates_daily")

    bronze_fx_df = spark.read.format("delta").load(bronze_path)
    silver_df = build_fx_rates_daily(bronze_fx_df, batch_date=batch_date)

    # Guardrail check: ensure 0 NULL rates remain after LOCF forward-fill
    null_count = silver_df.filter(F.col("rate").isNull()).count()
    if null_count > 0:
        raise ValueError(
            f"silver_fx_rates_daily contains {null_count} NULL rates up to batch_date={batch_date}."
        )

    (
        silver_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )
    print(
        f"Wrote {silver_df.count()} rows to silver/silver_fx_rates_daily "
        f"(2026-01-01..{batch_date}, run_id={run_id})."
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_fx_rates_daily.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()