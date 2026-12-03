"""Data Quality checks for Bronze, Silver, and Gold layers."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, _parse_batch_date


def _resolve_status(failed_count: int, severity: str) -> str:
    """Převede počet chyb a závažnost na standardní status frameworku (PASS/WARN/FAIL)."""
    if failed_count == 0:
        return "PASS"
    if severity.upper() == "WARN":
        return "WARN"
    return "FAIL"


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
    """Ověří jedinečnost primárního nebo složeného klíče (např. `(emp_id, valid_from)`)."""
    parsed_date = _parse_batch_date(batch_date)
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
    """Ověří, že denní dávka obsahuje alespoň 1 řádek (s výjimkou víkendů pro fx_rates)."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()

    # Sobota (5) a neděle (6) mohou mít 0 řádků, pokud je to povolené (např. fx_rates)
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


def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
) -> DQCheckResult:
    """Ověří, že se u zaměstnanců nepřekrývají časové intervaly [valid_from, valid_to]."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()

    w = Window.partitionBy("emp_id").orderBy(F.col("valid_from").asc())
    checked_df = df.withColumn("prev_valid_to", F.lag("valid_to").over(w))

    # Překryv nastane, pokud předchozí záznam nemá ukončenou platnost (NULL)
    # nebo pokud nový interval začíná dříve, než skončil předchozí (valid_from < prev_valid_to)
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
    """Ověří, že po přepočtu měn nezůstala ve sloupci EUR žádná prázdná hodnota (NULL)."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()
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
    """Vyvolá varování (WARN), pokud podíl vyřazených řádků do karantény překročí limit (default 8 %)."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = int(valid_count) + int(quarantined_count)

    if total_count == 0:
        ratio = 0.0
    else:
        ratio = int(quarantined_count) / total_count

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