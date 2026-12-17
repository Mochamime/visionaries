"""Transform full-load Bronze projects into the Silver projects dimension."""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_unique_key
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

VALID_PROJECT_STATUSES = ("Planned", "Active", "Completed", "OnHold")


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    root = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    bronze_path = join_path(root, "bronze", "projects")
    silver_path = join_path(root, "silver", "silver_projects")
    quarantine_path = join_path(root, "silver_quarantine", "projects")
    audit_path = join_path(root, "dq", "dq_audit_results")

    # Normalize identifiers and convert the raw budget string to a number.
    projects = (
        spark.read.format("delta")
        .load(bronze_path)
        .withColumn("project_id", _clean_str("project_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("status", _clean_str("status"))
        .withColumn("_budget_raw", F.col("budget_eur"))
        .withColumn("budget_eur", F.expr("try_cast(trim(budget_eur) AS DOUBLE)"))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    # Check that every project refers to an existing Silver client.
    clients = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_clients"))
        .select("client_id")
        .distinct()
        .withColumn("_known_client", F.lit(True))
    )
    checked = projects.join(clients, "client_id", "left")
    reasons = F.array(
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(
            F.col("client_id").isNotNull() & F.col("_known_client").isNull(),
            F.lit("orphan_client_id"),
        ),
        F.when(
            F.col("budget_eur").isNull()
            | F.isnan("budget_eur")
            | (F.col("budget_eur") < 0)
            | (F.col("budget_eur") == float("inf")),
            F.lit("invalid_budget_eur"),
        ),
        F.when(
            F.col("status").isNull() | ~F.col("status").isin(*VALID_PROJECT_STATUSES),
            F.lit("invalid_project_status"),
        ),
    )
    evaluated = checked.withColumn(
        "dq_reasons", F.filter(reasons, lambda reason: reason.isNotNull())
    ).drop("_known_client")
    quarantine = evaluated.filter(F.size("dq_reasons") > 0)

    # Keep one valid record per project using a deterministic tie-breaker.
    dedup_window = Window.partitionBy("project_id").orderBy(
        F.col("_ingested_at").desc(),
        F.col("client_id").asc(),
        F.col("budget_eur").asc(),
        F.col("status").asc(),
        F.col("_source_file").asc(),
    )
    valid = (
        evaluated.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons", "_budget_raw")
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    # A full-load dimension is overwritten, so reruns do not append duplicates.
    (
        valid.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )

    # Replace the quarantine records for this batch, retaining other batches.
    if DeltaTable.isDeltaTable(spark, quarantine_path):
        DeltaTable.forPath(spark, quarantine_path).delete(f"_batch_date = DATE '{batch_date}'")
        if not quarantine.isEmpty():
            quarantine.write.format("delta").mode("append").partitionBy("_batch_date").save(
                quarantine_path
            )
    else:
        quarantine.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(
            quarantine_path
        )

    # Record the same key checks used by the existing Silver jobs.
    dq_results = [
        check_not_null(
            valid,
            "project_id",
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_projects",
        ),
        check_unique_key(
            valid,
            ["project_id"],
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_projects",
        ),
    ]
    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)
    print(
        f"Silver projects complete for batch_date={batch_date}: "
        f"valid={valid.count()}, quarantined={quarantine.count()}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_projects.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-projects")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
