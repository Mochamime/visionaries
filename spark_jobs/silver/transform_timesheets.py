"""Silver transformation & quarantine job for `silver_timesheets`."""

from __future__ import annotations

import argparse
import uuid
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_quarantine_ratio, check_unique_key
from dq.framework import (
    DQCheckResult,
    _parse_batch_date,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _parse_mixed_date(column_name: str) -> Column:
    cleaned = _clean_str(column_name)
    return F.coalesce(
        F.to_date(cleaned, "yyyy-MM-dd"),
        F.to_date(cleaned, "dd.MM.yyyy"),
    )


def _load_employee_terminations(spark: SparkSession, lakehouse_root: str) -> DataFrame:
    """Načte datum ukončení pracovního poměru (`termination_date`) pro každého zaměstnance."""
    silver_emp_path = join_path(lakehouse_root, "silver", "silver_employees_scd2")
    bronze_emp_path = join_path(lakehouse_root, "bronze", "employees")

    if DeltaTable.isDeltaTable(spark, silver_emp_path):
        emp_df = spark.read.format("delta").load(silver_emp_path)
        return (
            emp_df.filter(F.col("termination_date").isNotNull())
            .groupBy("emp_id")
            .agg(F.min("termination_date").alias("_emp_termination_date"))
        )

    bronze_emp_df = spark.read.format("delta").load(bronze_emp_path)
    return (
        bronze_emp_df.withColumn("emp_id", _clean_str("emp_id"))
        .withColumn("_term_dt", _parse_mixed_date("termination_date"))
        .filter(F.col("emp_id").isNotNull() & F.col("_term_dt").isNotNull())
        .groupBy("emp_id")
        .agg(F.min("_term_dt").alias("_emp_termination_date"))
    )


def _write_daily_silver(df: DataFrame, target_path: str, batch_date: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .option("mergeSchema", "true")
        .save(target_path)
    )


def _write_daily_quarantine(
    spark: SparkSession,
    quarantine_df: DataFrame,
    quarantine_path: str,
    batch_date: str,
) -> None:
    if DeltaTable.isDeltaTable(spark, quarantine_path):
        DeltaTable.forPath(spark, quarantine_path).delete(f"_batch_date = DATE '{batch_date}'")
        if not quarantine_df.isEmpty():
            (
                quarantine_df.write.format("delta")
                .mode("append")
                .partitionBy("_batch_date")
                .save(quarantine_path)
            )
    else:
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .save(quarantine_path)
        )


def transform_timesheets(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "timesheets")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_timesheets")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "timesheets")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    bronze_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )

    # 1. Normalizace sloupců a datových typů
    parsed_df = (
        bronze_df.withColumn("ts_id", _clean_str("ts_id"))
        .withColumn("emp_id", _clean_str("emp_id"))
        .withColumn("project_id", _clean_str("project_id"))
        .withColumn("work_date", _parse_mixed_date("work_date"))
        .withColumn("hours_num", F.col("hours").cast("double"))
    )

    # 2. Deterministická deduplikace (exact + near-duplicates) dle Tie-Breaker politiky
    dedup_window = Window.partitionBy("ts_id").orderBy(
        F.col("_batch_date").desc(),
        F.col("_ingested_at").desc(),
        F.col("hours_num").desc_nulls_last(),
        F.col("emp_id").asc_nulls_last(),
        F.col("project_id").asc_nulls_last(),
    )

    dedup_df = (
        parsed_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("ts_id").isNull() | (F.col("_rn") == 1))
        .drop("_rn")
    )

    # 3. Napojení termination_date zaměstnanců pro zachycení zombie timesheetů
    emp_term_df = _load_employee_terminations(spark, resolved_lakehouse)
    joined_df = dedup_df.join(emp_term_df, on="emp_id", how="left")

    is_zombie = (
        F.col("_emp_termination_date").isNotNull()
        & F.col("work_date").isNotNull()
        & (F.col("work_date") >= F.col("_emp_termination_date"))
    )

    reason_exprs = F.array(
        F.when(F.col("ts_id").isNull(), F.lit("missing_ts_id")),
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("work_date").isNull(), F.lit("invalid_work_date")),
        F.when(
            F.col("hours_num").isNull() | (F.col("hours_num") <= 0.0) | (F.col("hours_num") > 24.0),
            F.lit("invalid_hours_range"),
        ),
        F.when(is_zombie, F.lit("post_termination_timesheet")),
    )

    evaluated_df = joined_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda r: r.isNotNull())
    ).drop("_emp_termination_date")

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0).drop("hours_num")

    valid_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons")
        .withColumn("hours", F.col("hours_num"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .drop("hours_num")
    )

    # 4. Idempotentní zápis do Silver a karantény
    _write_daily_silver(valid_df, silver_path, batch_date)
    _write_daily_quarantine(spark, quarantine_df, quarantine_path, batch_date)

    valid_count = valid_df.count()
    quarantined_count = quarantine_df.count()
    zombie_count = quarantine_df.filter(
        F.array_contains(F.col("dq_reasons"), "post_termination_timesheet")
    ).count()

    print(
        f"Silver timesheets complete for batch_date={batch_date}: "
        f"valid={valid_count}, quarantined={quarantined_count}, zombies={zombie_count}"
    )

    # 5. Data Quality kontroly a zápis do auditu
    parsed_batch_date = _parse_batch_date(batch_date)
    zombie_warn_check = DQCheckResult(
        run_id=resolved_run_id,
        batch_date=parsed_batch_date,
        layer="silver",
        table_name="silver_timesheets",
        check_name="zombie_timesheets_detected",
        severity="WARN",
        status="WARN" if zombie_count > 0 else "PASS",
        failed_count=zombie_count,
        total_count=valid_count + quarantined_count,
        checked_at=datetime.now(timezone.utc),
    )

    dq_results = [
        check_not_null(
            valid_df,
            "ts_id",
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_timesheets",
            severity="ERROR",
        ),
        check_unique_key(
            valid_df,
            ["ts_id"],
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_timesheets",
            severity="ERROR",
        ),
        check_quarantine_ratio(
            valid_count=valid_count,
            quarantined_count=quarantined_count,
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_timesheets",
            severity="WARN",
        ),
        zombie_warn_check,
    ]

    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)

    return valid_df, quarantine_df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    transform_timesheets(spark, batch_date, lakehouse_root, run_id)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transform bronze/timesheets into silver_timesheets."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-timesheets")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()