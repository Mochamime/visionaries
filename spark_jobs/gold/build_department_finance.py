"""Gold mart for `gold_department_finance`.

Requirements:
- Grain: `(department, category, year_month)`.
- Metrics (see `docs/STUDENT_ASSIGNMENT.md` Section 4.2.C):
  - `total_expense_eur`
  - `expense_count`
  - Departmental headcount & billable utilization
- Write idempotently to `gold/gold_department_finance` (Delta).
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
    expenses = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_expenses"))
        .filter((F.col("_batch_date") <= day) & (F.col("expense_date") <= day))
        .withColumn("year_month", F.date_format("expense_date", "yyyy-MM"))
        .groupBy("department", "category", "year_month")
        .agg(F.sum("amount_eur").alias("total_expense_eur"), F.count("*").alias("expense_count"))
    )
    timesheets = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_timesheets"))
        .filter((F.col("_batch_date") <= day) & (F.col("work_date") <= day))
    )

    # Attribute hours to the department valid when the work occurred.
    matched = (
        timesheets.alias("ts")
        .join(
            employees.alias("emp"),
            (F.col("ts.emp_id") == F.col("emp.emp_id"))
            & (F.col("ts.work_date") >= F.col("emp.valid_from"))
            & (F.col("ts.work_date") < F.col("emp.valid_to")),
            "left",
        )
        .select("ts.*", F.col("emp.department").alias("department"))
    )
    if matched.filter(F.col("department").isNull()).limit(1).count():
        raise ValueError("Missing historical employee department for a valid timesheet")
    hours = (
        matched.withColumn("year_month", F.date_format("work_date", "yyyy-MM"))
        .groupBy("department", "year_month")
        .agg(
            F.sum("hours").alias("total_hours"),
            # Project-linked hours are the available proxy for billable hours.
            F.sum(F.when(F.col("project_id").isNotNull(), F.col("hours")).otherwise(0.0)).alias(
                "billable_hours"
            ),
        )
    )

    # Headcount is measured at month-end (or the batch date in an incomplete month).
    months = (
        expenses.select("year_month")
        .union(hours.select("year_month"))
        .distinct()
        .withColumn(
            "month_end",
            F.least(F.last_day(F.to_date(F.concat(F.col("year_month"), F.lit("-01")))), day),
        )
    )
    headcount = (
        months.join(
            employees,
            (F.col("month_end") >= F.col("valid_from"))
            & (F.col("month_end") < F.col("valid_to"))
            & F.col("is_active"),
            "inner",
        )
        .groupBy("department", "year_month")
        .agg(F.countDistinct("emp_id").alias("headcount"))
    )

    # Department-level HR metrics repeat across categories; they are not additive by category.
    result = (
        expenses.join(headcount, ["department", "year_month"], "left")
        .join(hours, ["department", "year_month"], "left")
        .fillna(0, subset=["headcount", "total_hours", "billable_hours"])
        .withColumn(
            "billable_utilization_pct",
            F.when(F.col("total_hours") > 0, 100 * F.col("billable_hours") / F.col("total_hours")),
        )
    )
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(root, "gold", "gold_department_finance"))
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
