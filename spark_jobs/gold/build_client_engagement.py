"""Gold mart for `gold_client_engagement`.

Requirements:
- Grain: `(client_id, client_tier, event_type, event_date)`.
- Metrics (see `docs/STUDENT_ASSIGNMENT.md` Section 4.2.C):
  - `event_count`
  - `avg_api_latency_ms`
  - `critical_ticket_count`
  - `pipeline_arr_delta_eur`
- Write idempotently to `gold/gold_client_engagement` (Delta).
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Rebuild the Gold mart from Silver data through the logical batch date."""
    root = get_lakehouse_root(lakehouse_root)
    day = F.lit(batch_date).cast("date")

    # Use only data available through the requested logical date.
    events = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_crm_events"))
        .filter(F.col("_batch_date") <= day)
        .withColumn("event_date", F.to_date("event_ts_utc"))
        .withColumnRenamed("tier", "client_tier")
        .filter(F.col("event_date") <= day)
    )

    # Aggregate independently for each event type and client per day.
    result = events.groupBy("client_id", "client_tier", "event_type", "event_date").agg(
        F.count("*").alias("event_count"),
        F.avg(F.when(F.col("event_type") == "api_call", F.col("latency_ms"))).alias(
            "avg_api_latency_ms"
        ),
        F.sum(
            F.when((F.col("event_type") == "support_ticket") & F.col("is_critical"), 1).otherwise(0)
        ).alias("critical_ticket_count"),
        F.sum(
            F.when(
                F.col("event_type") == "contract_renewal",
                F.coalesce(F.col("arr_delta_eur"), F.lit(0.0)),
            ).otherwise(0.0)
        ).alias("pipeline_arr_delta_eur"),
    )

    # Replace the complete result, so rerunning the same date does not duplicate rows.
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(root, "gold", "gold_client_engagement"))
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
