"""Gold mart for `gold_hr_enps_analytics`.

Requirements:
- Grain: `(department, seniority_level, work_mode, survey_wave)`.
- Metrics (see `docs/STUDENT_ASSIGNMENT.md` Section 4.2.C & `docs/SANITY_CHECKS.md`):
  - `respondent_count`
  - `enps_score`: (% Promoters - % Detractors) * 100
  - Average score per driver (`Q02`–`Q10`)
  - `voluntary_attrition_rate` & `involuntary_attrition_rate`
- Write idempotently to `gold/gold_hr_enps_analytics` (Delta).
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

    employees = spark.read.format("delta").load(join_path(root, "silver", "silver_employees_scd2"))
    responses = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_survey_responses"))
        .withColumn("survey_date", F.to_date("submitted_at_utc"))
        .filter((F.col("_batch_date") <= day) & (F.col("survey_date") <= day))
        .filter(F.col("enps_score").between(0, 10))
    )
    # Wave 1 dates are specified. Later waves provisionally use calendar months.
    responses = responses.withColumn(
        "survey_wave",
        F.when(F.col("survey_date").between("2026-01-09", "2026-01-16"), "Wave 1").otherwise(
            F.date_format("survey_date", "yyyy-MM")
        ),
    )
    responses = (
        responses.alias("s")
        .join(
            employees.alias("e"),
            (F.col("s.emp_id") == F.col("e.emp_id"))
            & (F.col("s.survey_date") >= F.col("e.valid_from"))
            & (F.col("s.survey_date") < F.col("e.valid_to")),
            "left",
        )
        .select("s.*", "e.department", "e.seniority_level", "e.work_mode")
    )
    keys = ["department", "seniority_level", "work_mode", "survey_wave"]
    if (
        responses.filter(
            F.col("department").isNull()
            | F.col("seniority_level").isNull()
            | F.col("work_mode").isNull()
        )
        .limit(1)
        .count()
    ):
        raise ValueError("Missing historical employee attributes for a survey response")

    # One response per employee per wave (most recent, with a deterministic tie-breaker).
    window = Window.partitionBy("emp_id", "survey_wave").orderBy(
        F.col("submitted_at_utc").desc(), F.col("survey_id").desc()
    )
    responses = responses.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1")
    responses = responses.drop("_rn")
    scores = (
        responses.groupBy(*keys)
        .agg(
            F.countDistinct("emp_id").alias("respondent_count"),
            F.sum(F.when(F.col("enps_score") >= 9, 1).otherwise(0)).alias("promoter_count"),
            F.sum(F.when(F.col("enps_score") <= 6, 1).otherwise(0)).alias("detractor_count"),
        )
        .withColumn(
            "enps_score",
            100 * (F.col("promoter_count") - F.col("detractor_count")) / F.col("respondent_count"),
        )
    )
    answers = (
        spark.read.format("delta")
        .load(join_path(root, "silver", "silver_survey_answers"))
        .filter(F.col("_batch_date") <= day)
    )
    drivers = (
        answers.join(responses.select("survey_id", *keys), "survey_id")
        .groupBy(*keys)
        .pivot("question_id", [f"Q{i:02}" for i in range(2, 11)])
        .avg("numeric_score")
    )

    # Attrition: employees active at wave start who leave by the batch cutoff.
    # Later wave start is the first day of its provisional calendar month.
    waves = (
        responses.select("survey_wave")
        .distinct()
        .withColumn(
            "wave_start",
            F.when(F.col("survey_wave") == "Wave 1", F.lit("2026-01-09").cast("date")).otherwise(
                F.to_date(F.concat(F.col("survey_wave"), F.lit("-01")))
            ),
        )
    )
    cohort = waves.join(
        employees,
        (F.col("wave_start") >= F.col("valid_from"))
        & (F.col("wave_start") < F.col("valid_to"))
        & F.col("is_active"),
        "inner",
    ).select("emp_id", *keys, "wave_start")
    departures = (
        employees.filter((F.col("termination_date") <= day) & (F.col("valid_from") <= day))
        .groupBy("emp_id")
        .agg(F.min(F.struct("termination_date", "churn_type")).alias("departure"))
    )
    attrition = (
        cohort.join(departures, "emp_id", "left")
        .groupBy(*keys)
        .agg(
            *[
                (
                    100
                    * F.avg(
                        F.when(
                            (F.col("departure.termination_date") >= F.col("wave_start"))
                            & (F.col("departure.churn_type") == kind),
                            1.0,
                        ).otherwise(0.0)
                    )
                ).alias(f"{kind}_attrition_rate")
                for kind in ("voluntary", "involuntary")
            ]
        )
    )
    result = scores.join(drivers, keys, "left").join(attrition, keys, "left")
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(root, "gold", "gold_hr_enps_analytics"))
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-enps-analytics")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
