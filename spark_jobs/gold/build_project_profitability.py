"""Gold mart for `gold_project_profitability`.

Requirements:
- Grain: `(project_id, year_month)` (plus optional overall project summary view).
- Metrics (see `docs/STUDENT_ASSIGNMENT.md` Section 4.2.C & `docs/SANITY_CHECKS.md`):
  - `invoiced_revenue_eur`, `credit_notes_eur`, `net_revenue_eur`
  - `billable_hours`
  - `labor_cost_eur`: join `silver_timesheets` to `silver_employees_scd2` using the
    employee's point-in-time `hourly_rate_eur` valid on `work_date`
  - `gross_margin_eur`, `gross_margin_pct` (safe division -> NULL when net_revenue_eur = 0)
  - `budget_utilization_pct`
- Write idempotently to `gold/gold_project_profitability` (Delta).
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

    employees = spark.read.format("delta").load(join_path(root, "silver", "silver_employees_scd2"))
    timesheets = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_timesheets"))
        .filter((F.col("_batch_date") <= day) & (F.col("work_date") <= day))
    )
    invoices = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_invoices"))
        .filter((F.col("_batch_date") <= day) & (F.col("issued_date") <= day))
    )
    projects = spark.read.format("delta").load(join_path(root, "silver", "silver_projects"))
    projects = projects.select("project_id", F.col("budget_eur").cast("double"))

    # SCD2 intervals are half-open in the team's Silver employee transformation.
    ts = timesheets.alias("ts")
    emp = employees.alias("emp")
    matched = ts.join(
        emp,
        (F.col("ts.emp_id") == F.col("emp.emp_id"))
        & (F.col("ts.work_date") >= F.col("emp.valid_from"))
        & (F.col("ts.work_date") < F.col("emp.valid_to")),
        "left",
    ).select("ts.*", F.col("emp.hourly_rate_eur").alias("hourly_rate_eur"))
    if matched.filter(F.col("hourly_rate_eur").isNull()).limit(1).count():
        raise ValueError("Missing historical employee rate for a valid timesheet")

    # No separate billable flag exists; project-linked hours are the proxy.
    labor = (
        matched.withColumn("year_month", F.date_format("work_date", "yyyy-MM"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum(F.when(F.col("project_id").isNotNull(), F.col("hours")).otherwise(0.0)).alias(
                "billable_hours"
            ),
            F.sum(F.col("hours") * F.col("hourly_rate_eur")).alias("labor_cost_eur"),
        )
    )
    revenue = (
        invoices.withColumn("year_month", F.date_format("issued_date", "yyyy-MM"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum(F.when(F.col("amount_eur") >= 0, F.col("amount_eur")).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(F.col("amount_eur") < 0, F.col("amount_eur")).otherwise(0.0)).alias(
                "credit_notes_eur"
            ),
        )
    )
    # Aggregate before joining, preventing an invoice × timesheet fan-out.
    additive = ["invoiced_revenue_eur", "credit_notes_eur", "billable_hours", "labor_cost_eur"]
    base = revenue.join(labor, ["project_id", "year_month"], "full").fillna(0, subset=additive)

    # Use the same KPI formulas for monthly results and the project summary.
    for frame, table in (
        (base, "gold_project_profitability"),
        (
            base.groupBy("project_id").agg(*[F.sum(c).alias(c) for c in additive]),
            "gold_project_profitability_summary",
        ),
    ):
        result = (
            frame.join(projects, "project_id", "left")
            .withColumn(
                "net_revenue_eur", F.col("invoiced_revenue_eur") + F.col("credit_notes_eur")
            )
            .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
            .withColumn(
                "gross_margin_pct",
                F.when(
                    F.col("net_revenue_eur") != 0,
                    100 * F.col("gross_margin_eur") / F.col("net_revenue_eur"),
                ),
            )
            .withColumn(
                "budget_utilization_pct",
                F.when(
                    F.col("budget_eur") != 0, 100 * F.col("labor_cost_eur") / F.col("budget_eur")
                ),
            )
        )
        (
            result.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(join_path(root, "gold", table))
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
