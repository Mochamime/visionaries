"""Silver SCD Type 2 transformation for employee snapshots."""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import (
    DQCheckResult,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

TABLE_NAME = "silver_employees_scd2"
OPEN_END_DATE = "9999-12-31"

VALID_DEPARTMENTS = (
    "Engineering",
    "Data",
    "Consulting",
    "Sales",
    "Finance",
    "Operations",
)

VALID_SENIORITY_LEVELS = (
    "Junior",
    "Mid",
    "Senior",
    "Lead",
    "Principal",
)

VALID_WORK_MODES = ("Remote", "Hybrid", "Onsite")
VALID_CHURN_TYPES = ("voluntary", "involuntary")

# Mandatory SCD2 attributes from the assignment.
TRACKED_ATTRIBUTES = (
    "department",
    "role",
    "hourly_rate_eur",
    "is_active",
    "termination_date",
    "churn_type",
    # Additional attributes for point-in-time HR analytics.
    "full_name",
    "seniority_level",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
)

STRING_COLUMNS = (
    "emp_id",
    "full_name",
    "department",
    "role",
    "seniority_level",
    "work_mode",
    "manager_id",
    "churn_type",
)

CAST_COLUMNS = {
    "hourly_rate_eur": "double",
    "distance_km": "double",
    "hire_date": "date",
    "last_promotion_date": "date",
    "termination_date": "date",
    "snapshot_date": "date",
    "is_active": "boolean",
}


def normalize_employees(df: DataFrame) -> DataFrame:
    """Clean strings and safely convert raw Bronze values."""

    for column in (*STRING_COLUMNS, *CAST_COLUMNS):
        cleaned = F.trim(F.col(column))

        df = df.withColumn(
            column,
            F.when(F.length(cleaned) == 0, F.lit(None))
            .otherwise(cleaned),
        )

    # Preserve malformed non-null values as validation errors.
    cast_errors = []

    for column, data_type in CAST_COLUMNS.items():
        parsed = F.expr(f"try_cast(`{column}` AS {data_type})")

        cast_errors.append(
            F.when(
                F.col(column).isNotNull() & parsed.isNull(),
                F.lit(f"invalid_{column}_format"),
            )
        )

    df = df.withColumn(
        "_cast_errors",
        F.filter(F.array(*cast_errors), lambda x: x.isNotNull()),
    )

    for column, data_type in CAST_COLUMNS.items():
        df = df.withColumn(
            column,
            F.expr(f"try_cast(`{column}` AS {data_type})"),
        )

    return df


def validate_employees(df: DataFrame) -> DataFrame:
    """Attach data quality rejection reasons to employee snapshots."""

    reasons = F.array(
        F.when(
            F.col("emp_id").isNull(),
            F.lit("missing_emp_id"),
        ),
        F.when(
            F.col("full_name").isNull(),
            F.lit("missing_full_name"),
        ),
        F.when(
            F.col("role").isNull(),
            F.lit("missing_role"),
        ),
        F.when(
            F.col("department").isNull()
            | ~F.col("department").isin(*VALID_DEPARTMENTS),
            F.lit("invalid_department"),
        ),
        F.when(
            F.col("seniority_level").isNull()
            | ~F.col("seniority_level").isin(*VALID_SENIORITY_LEVELS),
            F.lit("invalid_seniority_level"),
        ),
        F.when(
            F.col("work_mode").isNull()
            | ~F.col("work_mode").isin(*VALID_WORK_MODES),
            F.lit("invalid_work_mode"),
        ),
        F.when(
            F.col("hourly_rate_eur").isNull()
            | F.isnan("hourly_rate_eur")
            | (F.col("hourly_rate_eur") <= 0)
            | (F.col("hourly_rate_eur") == float("inf")),
            F.lit("invalid_hourly_rate"),
        ),
        F.when(
            F.col("distance_km").isNull()
            | F.isnan("distance_km")
            | (F.col("distance_km") < 0)
            | (F.col("distance_km") == float("inf")),
            F.lit("invalid_distance_km"),
        ),
        F.when(
            F.col("snapshot_date").isNull()
            | (F.col("snapshot_date") != F.col("_batch_date")),
            F.lit("invalid_snapshot_date"),
        ),
        F.when(
            F.col("hire_date").isNull()
            | (F.col("hire_date") > F.col("snapshot_date")),
            F.lit("invalid_hire_date"),
        ),
        F.when(
            F.col("is_active").isNull(),
            F.lit("invalid_is_active"),
        ),
        F.when(
            F.col("churn_type").isNotNull()
            & ~F.col("churn_type").isin(*VALID_CHURN_TYPES),
            F.lit("invalid_churn_type"),
        ),
        F.when(
            (~F.col("is_active"))
            & F.col("termination_date").isNull(),
            F.lit("missing_termination_date"),
        ),
        F.when(
            F.col("termination_date").isNotNull()
            & (F.col("termination_date") < F.col("hire_date")),
            F.lit("invalid_termination_date"),
        ),
    )

    return (
        df.withColumn(
            "dq_reasons",
            F.concat(
                F.col("_cast_errors"),
                F.filter(reasons, lambda reason: reason.isNotNull()),
            ),
        )
        .drop("_cast_errors")
    )


def build_scd2(df: DataFrame) -> DataFrame:
    """Collapse unchanged snapshots and construct SCD2 intervals."""

    # Deterministic tie-breaker for duplicate daily snapshots.
    payload_columns = ["emp_id", "snapshot_date", *TRACKED_ATTRIBUTES]

    df = df.withColumn(
        "_payload",
        F.to_json(
            F.struct(*payload_columns),
            options={"ignoreNullFields": "false"},
        ),
    )

    duplicate_window = Window.partitionBy(
        "emp_id", "snapshot_date"
    ).orderBy(
        F.col("_payload").asc(),
        F.col("_source_file").asc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )

    df = (
        df.withColumn("_rn", F.row_number().over(duplicate_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_payload")
    )

    history_window = Window.partitionBy("emp_id").orderBy(
        "snapshot_date"
    )

    df = df.withColumn(
        "_previous_snapshot",
        F.lag("snapshot_date").over(history_window),
    )

    # The first snapshot always creates a version.
    changed = F.col("_previous_snapshot").isNull()

    # Null-safe comparison detects changes from/to NULL.
    for attribute in TRACKED_ATTRIBUTES:
        previous_value = F.lag(attribute).over(history_window)

        changed = changed | (
            ~F.col(attribute).eqNullSafe(previous_value)
        )

    versions = (
        df.withColumn("_changed", changed)
        .filter(F.col("_changed"))
        .drop("_changed", "_previous_snapshot")
        .withColumn("valid_from", F.col("snapshot_date"))
    )

    version_window = Window.partitionBy("emp_id").orderBy(
        "valid_from"
    )

    return (
        versions.withColumn(
            "_next_valid_from",
            F.lead("valid_from").over(version_window),
        )
        .withColumn(
            "is_current",
            F.col("_next_valid_from").isNull(),
        )
        .withColumn(
            "valid_to",
            F.coalesce(
                F.col("_next_valid_from"),
                F.lit(OPEN_END_DATE).cast("date"),
            ),
        )
        .drop("_next_valid_from")
        .withColumn(
            "_silver_updated_at",
            F.current_timestamp(),
        )
    )


def make_dq_result(
    check_name: str,
    failed_count: int,
    total_count: int,
    batch_date: str,
    run_id: str,
    severity: str = "ERROR",
    passed: bool | None = None,
) -> DQCheckResult:
    """Create a result compatible with the shared DQ framework."""

    if passed is None:
        passed = failed_count == 0

    status = (
        "PASS" if passed
        else "WARN" if severity == "WARN"
        else "FAIL"
    )

    return DQCheckResult(
        run_id=run_id,
        batch_date=date.fromisoformat(batch_date),
        layer="silver",
        table_name=TABLE_NAME,
        check_name=check_name,
        severity=severity,
        status=status,
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def validate_scd2(
    df: DataFrame,
    batch_date: str,
    run_id: str,
) -> list[DQCheckResult]:
    """Verify SCD2 schema, keys and temporal integrity."""

    total = df.count()

    results = [
        check_not_null(
            df,
            "emp_id",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=TABLE_NAME,
            severity="ERROR",
        )
    ]

    expected_schema = {
        **{column: "string" for column in STRING_COLUMNS},
        **CAST_COLUMNS,
        "valid_from": "date",
        "valid_to": "date",
        "is_current": "boolean",
        "_batch_date": "date",
        "_ingested_at": "timestamp",
        "_source_file": "string",
        "_silver_updated_at": "timestamp",
    }

    actual_schema = dict(df.dtypes)

    schema_errors = sum(
        actual_schema.get(column) != expected_type
        for column, expected_type in expected_schema.items()
    )

    duplicate_keys = (
        df.groupBy("emp_id", "valid_from")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    invalid_intervals = df.filter(
        F.col("valid_from").isNull()
        | F.col("valid_to").isNull()
        | (F.col("valid_from") >= F.col("valid_to"))
    ).count()

    # Compare each interval with the maximum end date of all
    # preceding intervals, detecting even nested overlaps.
    overlap_window = (
        Window.partitionBy("emp_id")
        .orderBy("valid_from")
        .rowsBetween(Window.unboundedPreceding, -1)
    )

    overlapping_intervals = (
        df.withColumn(
            "_previous_max_end",
            F.max("valid_to").over(overlap_window),
        )
        .filter(
            F.col("valid_from") < F.col("_previous_max_end")
        )
        .count()
    )

    invalid_current_versions = (
        df.groupBy("emp_id")
        .agg(
            F.sum(
                F.when(F.col("is_current"), 1).otherwise(0)
            ).alias("current_count")
        )
        .filter(F.col("current_count") != 1)
        .count()
    )

    invalid_sentinel = df.filter(
        F.col("is_current").isNull()
        | (
            F.col("is_current")
            != (F.col("valid_to") == F.lit(OPEN_END_DATE).cast("date"))
        )
    ).count()

    checks = [
        ("expected_schema", schema_errors, len(expected_schema)),
        ("unique_emp_id_valid_from", duplicate_keys, total),
        ("valid_intervals", invalid_intervals, total),
        ("no_overlapping_intervals", overlapping_intervals, total),
        ("one_current_version", invalid_current_versions, total),
        ("valid_current_sentinel", invalid_sentinel, total),
        ("non_empty_silver", int(total == 0), total),
    ]

    for name, failures, count in checks:
        results.append(
            make_dq_result(
                name,
                failures,
                count,
                batch_date,
                run_id,
            )
        )

    return results


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Build employee SCD2 history from Bronze snapshots."""

    date.fromisoformat(batch_date)

    root = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or (
        f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    )

    bronze_path = join_path(root, "bronze", "employees")
    silver_path = join_path(root, "silver", TABLE_NAME)
    quarantine_path = join_path(
        root, "silver_quarantine", "employees"
    )
    audit_path = join_path(root, "dq", "dq_audit_results")

    bronze_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(
            F.col("_batch_date") <= F.lit(batch_date).cast("date")
        )
    )

    current_batch = F.col("_batch_date") == F.lit(batch_date).cast(
        "date"
    )

    raw_count = bronze_df.filter(current_batch).count()

    partition_result = make_dq_result(
        "non_empty_daily_partition",
        int(raw_count == 0),
        raw_count,
        batch_date,
        resolved_run_id,
    )

    if raw_count == 0:
        write_audit_results(spark, [partition_result], audit_path)
        enforce_dq_gate([partition_result])

    # Preserve the original Bronze payload for rejected records.
    raw_columns = bronze_df.columns

    source_df = bronze_df.withColumn(
        "_raw_record",
        F.to_json(
            F.struct(*raw_columns),
            options={"ignoreNullFields": "false"},
        ),
    )

    evaluated_df = validate_employees(
        normalize_employees(source_df)
    ).cache()

    scd2_df = None

    try:
        quarantine_df = evaluated_df.filter(
            F.size("dq_reasons") > 0
        )

        valid_df = (
            evaluated_df.filter(F.size("dq_reasons") == 0)
            .drop("dq_reasons", "_raw_record")
        )

        scd2_df = build_scd2(valid_df).cache()

        quarantine_count = quarantine_df.filter(
            current_batch
        ).count()

        valid_batch_count = valid_df.filter(current_batch).count()

        quarantine_ratio = quarantine_count / raw_count

        results = [
            partition_result,
            make_dq_result(
                "non_empty_valid_daily_snapshot",
                int(valid_batch_count == 0),
                valid_batch_count,
                batch_date,
                resolved_run_id,
            ),
            make_dq_result(
                "quarantine_ratio",
                quarantine_count,
                raw_count,
                batch_date,
                resolved_run_id,
                severity="WARN",
                passed=quarantine_ratio <= 0.08,
            ),
        ]

        results.extend(
            validate_scd2(scd2_df, batch_date, resolved_run_id)
        )

        # Rebuild quarantine history through the requested date.
        # Preserve any quarantine partitions after batch_date.
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .option(
                "replaceWhere",
                f"_batch_date <= '{batch_date}'",
            )
            .save(quarantine_path)
        )

        # Persist audit results even when a hard check fails.
        write_audit_results(spark, results, audit_path)

        # Do not publish Silver when hard DQ checks fail.
        enforce_dq_gate(results)

        (
            scd2_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(silver_path)
        )

        print(
            f"Silver employees SCD2 complete: "
            f"batch_date={batch_date}, "
            f"versions={scd2_df.count()}, "
            f"quarantined_today={quarantine_count}"
        )

    finally:
        evaluated_df.unpersist()

        if scd2_df is not None:
            scd2_df.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build silver_employees_scd2."
    )

    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    spark = get_spark_session(
        "silver-transform-employees-scd2"
    )

    try:
        run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
        )
    finally:
        spark.stop()
