"""Data Quality checks for Bronze, Silver, and Gold layers."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Import the standard result object and date-parsing helper from the DQ framework
from dq.framework import DQCheckResult, _parse_batch_date


# ---------------------------------------------------------------------------
# 1. Status Helper
# ---------------------------------------------------------------------------
def _resolve_status(failed_count: int, severity: str) -> str:
    """Converts failure count and severity into a standard framework status (PASS/WARN/FAIL)."""
    # Zero errors always means the check passed
    if failed_count == 0:
        return "PASS"
    # If errors exist, decide whether to only warn or fail the pipeline based on severity
    if severity.upper() == "WARN":
        return "WARN"
    return "FAIL"


# ---------------------------------------------------------------------------
# 2. Primary / Composite Key Uniqueness Check
# ---------------------------------------------------------------------------
def check_unique_key(
    df: DataFrame,
    key_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verifies uniqueness of a primary or composite key (e.g., `(emp_id, valid_from)`)."""
    parsed_date = _parse_batch_date(batch_date)
    # Compare total row count against distinct key combinations; any difference = duplicate rows
    total_count = df.count()
    distinct_count = df.select(*key_columns).distinct().count()
    failed_count = max(0, total_count - distinct_count)

    key_label = "_".join(key_columns)
    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name=f"unique_key_{key_label}",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# 3. Non-Empty Daily Batch Check
# ---------------------------------------------------------------------------
def check_non_empty_partition(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    allow_weekends_empty: bool = False,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verifies that a daily batch contains at least 1 row (with weekend exceptions for fx_rates)."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()

    # Saturday (5) and Sunday (6) can have 0 rows if allowed (e.g., fx_rates)
    is_weekend = parsed_date.weekday() >= 5
    if total_count > 0 or (allow_weekends_empty and is_weekend):
        failed_count = 0
    else:
        failed_count = 1

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="non_empty_partition",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# 4. Historical Timeline Overlap Check (SCD Type 2)
# ---------------------------------------------------------------------------
def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verifies that employee validity intervals [valid_from, valid_to] do not overlap."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()

    # Group rows by employee, sort chronologically, and look at the previous record's end date (`prev_valid_to`)
    w = Window.partitionBy("emp_id").orderBy(F.col("valid_from").asc())
    checked_df = df.withColumn("prev_valid_to", F.lag("valid_to").over(w))

    # An overlap occurs if a new period starts before the previous one ended (`valid_from < prev_valid_to`)
    overlaps_df = checked_df.filter(
        F.col("prev_valid_to").isNotNull() & (F.col("valid_from") < F.col("prev_valid_to"))
    )
    failed_count = overlaps_df.count()

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="scd2_no_overlaps",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# 5. Currency Conversion Completeness Check (No NULL EUR Values)
# ---------------------------------------------------------------------------
def check_zero_null_eur(
    df: DataFrame,
    eur_column: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verifies that no empty (NULL) values remain in the EUR column after currency conversion."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()
    # Count rows where currency conversion failed and left a NULL value
    failed_count = df.filter(F.col(eur_column).isNull()).count()

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name=f"zero_null_{eur_column}",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# 6. Quarantine Threshold Check
# ---------------------------------------------------------------------------
def check_quarantine_ratio(
    valid_count: int,
    quarantined_count: int,
    *,
    max_ratio: float = 0.08,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Triggers a warning (WARN) if the ratio of quarantined rows exceeds the threshold (default 8%)."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = int(valid_count) + int(quarantined_count)

    # Calculate what percentage of incoming rows were rejected into quarantine
    if total_count == 0:
        ratio = 0.0
    else:
        ratio = int(quarantined_count) / total_count

    # Flag as failed only if the rejection rate exceeds the allowed threshold (default 8%)
    failed_count = int(quarantined_count) if ratio > max_ratio else 0

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="quarantine_ratio",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )