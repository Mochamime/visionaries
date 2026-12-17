"""Gold point-in-time ML feature table for `gold_employee_churn_features`.

Requirements:
- Grain: `emp_id` (leak-free snapshot cut at day 17 / Wave 1 so features can be trained/validated
  on the 200-day student dataset and evaluated out-of-time on the 70-day holdout).
- Features (see `docs/STUDENT_ASSIGNMENT.md` Section 4.2.C & `docs/SANITY_CHECKS.md`):
  - `compa_ratio` (employee hourly rate / `(department, seniority_level)` peer median)
  - `tenure_years`, `months_since_promotion`, `work_mode`, `distance_km`, `manager_id`
  - Early average daily hours & weekend work counts from `silver_timesheets`
  - Wave 1 `enps_score` & `Q02`–`Q10` numeric scores
  - Target `churned_within_quarter` (`0`/`1`, churn label in the prediction horizon)
- Write idempotently to `gold/gold_employee_churn_features` (Delta).
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

    # All features are frozen at day 17. Only future labels may use later data.
    cutoff = "2026-01-17"
    horizon = "2026-04-17"  # Provisional 90-day prediction horizon.
    if batch_date < cutoff:
        print("Skipping churn features before day 17")
        return
    cutoff_day = F.lit(cutoff).cast("date")
    employees = spark.read.format("delta").load(join_path(root, "silver", "silver_employees_scd2"))
    cohort = employees.filter(
        (F.col("valid_from") <= cutoff_day) & (F.col("valid_to") > cutoff_day) & F.col("is_active")
    )
    peers = cohort.groupBy("department", "seniority_level").agg(
        F.expr("percentile(hourly_rate_eur, 0.5)").alias("peer_median")
    )
    features = cohort.join(peers, ["department", "seniority_level"], "left").select(
        "emp_id",
        "department",
        "seniority_level",
        "work_mode",
        "distance_km",
        "manager_id",
        F.when(F.col("peer_median") != 0, F.col("hourly_rate_eur") / F.col("peer_median")).alias(
            "compa_ratio"
        ),
        (F.months_between(cutoff_day, F.col("hire_date")) / 12).alias("tenure_years"),
        F.floor(F.months_between(cutoff_day, F.col("last_promotion_date"))).alias(
            "months_since_promotion"
        ),
    )

    # Average hours on recorded workdays, and number of distinct weekend workdays.
    timesheets = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_timesheets"))
        .filter(F.col("_batch_date") <= cutoff_day)
        .filter(F.col("work_date").between("2026-01-01", cutoff))
    )
    daily = timesheets.groupBy("emp_id", "work_date").agg(F.sum("hours").alias("daily_hours"))
    hours = daily.groupBy("emp_id").agg(
        F.avg("daily_hours").alias("avg_daily_hours"),
        F.sum(F.when(F.dayofweek("work_date").isin(1, 7), 1).otherwise(0)).alias(
            "weekend_work_count"
        ),
    )
    responses = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_survey_responses"))
        .filter(F.col("_batch_date") <= cutoff_day)
        .filter(F.to_date("submitted_at_utc").between("2026-01-09", "2026-01-16"))
    )
    window = Window.partitionBy("emp_id").orderBy(
        F.col("submitted_at_utc").desc(), F.col("survey_id").desc()
    )
    responses = (
        responses.withColumn("_rn", F.row_number().over(window))
        .filter("_rn = 1")
        .select(
            "emp_id",
            "survey_id",
            F.when(F.col("enps_score").between(0, 10), F.col("enps_score")).alias("enps_score"),
        )
    )
    answers = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_survey_answers"))
        .filter(F.col("_batch_date") <= cutoff_day)
        .join(responses.select("survey_id"), "survey_id")
        .groupBy("survey_id")
        .pivot("question_id", [f"Q{i:02}" for i in range(2, 11)])
        .avg("numeric_score")
    )
    result = (
        features.join(hours, "emp_id", "left")
        .join(responses.join(answers, "survey_id", "left").drop("survey_id"), "emp_id", "left")
        .fillna(0, subset=["weekend_work_count"])
    )

    # Labels use departures after the feature cutoff; never use future outcomes as features.
    departures = (
        employees.filter(
            (F.col("termination_date") > cutoff_day)
            & (F.col("termination_date") <= F.lit(min(batch_date, horizon)).cast("date"))
            & (F.col("valid_from") <= day)
        )
        .select("emp_id")
        .distinct()
        .withColumn("_churn", F.lit(1))
    )
    # The orchestrator must finish all daily Silver snapshots through batch_date.
    # SCD2 open-ended validity intervals alone cannot prove observation coverage.
    result = (
        result.join(departures, "emp_id", "left")
        .withColumn(
            "churned_within_quarter",
            F.when(F.col("_churn") == 1, 1)
            .when(day >= F.lit(horizon).cast("date"), 0)
            .otherwise(F.lit(None).cast("int")),
        )
        .drop("_churn")
    )
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(root, "gold", "gold_employee_churn_features"))
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
