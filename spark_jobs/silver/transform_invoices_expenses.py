"""Silver transformation & quarantine job for `silver_invoices` and `silver_expenses`."""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_quarantine_ratio, check_unique_key, check_zero_null_eur
from dq.framework import enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _parse_mixed_date(column_name: str) -> Column:
    """Převede jak ISO (YYYY-MM-DD), tak evropský formát (DD.MM.YYYY) na DATE."""
    cleaned = _clean_str(column_name)
    return F.coalesce(
        F.to_date(cleaned, "yyyy-MM-dd"),
        F.to_date(cleaned, "dd.MM.yyyy"),
    )


def _write_daily_silver(df: DataFrame, target_path: str, batch_date: str) -> None:
    """Idempotentně zapíše denní dávku do Silver tabulky podle `_batch_date`."""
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
    """Idempotentně přepíše karanténu pouze pro daný `_batch_date`."""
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


def _join_fx_to_eur(
    df: DataFrame,
    fx_df: DataFrame,
    date_col: str,
    amount_col: str = "amount_num",
    currency_col: str = "currency",
) -> DataFrame:
    """Napojí denní kurzy měn (`silver_fx_rates_daily`) a vypočítá `amount_eur`."""
    fx_lookup = fx_df.select(
        F.col("rate_date").alias("_fx_date"),
        F.upper(F.trim(F.col("currency_from"))).alias("_fx_curr"),
        F.col("rate").cast("double").alias("_fx_rate"),
    ).dropDuplicates(["_fx_date", "_fx_curr"])

    joined = df.join(
        fx_lookup,
        on=(F.col(date_col) == F.col("_fx_date")) & (F.col(currency_col) == F.col("_fx_curr")),
        how="left",
    )

    effective_rate = F.when(F.col(currency_col) == F.lit("EUR"), F.lit(1.0)).otherwise(
        F.col("_fx_rate")
    )

    return (
        joined.withColumn("fx_rate_applied", effective_rate)
        .withColumn("amount_eur", F.round(F.col(amount_col) * effective_rate, 2))
        .drop("_fx_date", "_fx_curr", "_fx_rate")
    )


def transform_invoices(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str,
    run_id: str,
) -> list:
    bronze_path = join_path(lakehouse_root, "bronze", "invoices")
    projects_path = join_path(lakehouse_root, "silver", "silver_projects")
    fx_path = join_path(lakehouse_root, "silver", "silver_fx_rates_daily")
    silver_path = join_path(lakehouse_root, "silver", "silver_invoices")
    quarantine_path = join_path(lakehouse_root, "silver_quarantine", "invoices")

    bronze_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    projects_df = spark.read.format("delta").load(projects_path).select("project_id").distinct()
    fx_df = spark.read.format("delta").load(fx_path)

    parsed_df = (
        bronze_df.withColumn("inv_id", _clean_str("inv_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("project_id", _clean_str("project_id"))
        .withColumn("currency", F.upper(_clean_str("currency")))
        .withColumn("amount_num", F.col("amount").cast("double"))
        .withColumn("issued_date", _parse_mixed_date("issued_at"))
        .withColumn("paid_date", _parse_mixed_date("paid_at"))
    )

    # Identifikace sirotčích project_id (např. PRJ_ORPHAN_*) přes left_anti proti silver_projects
    orphan_ids_df = (
        parsed_df.filter(F.col("project_id").isNotNull())
        .select("project_id")
        .distinct()
        .join(projects_df, on="project_id", how="left_anti")
        .withColumn("_is_orphan_project", F.lit(True))
    )

    checked_df = parsed_df.join(orphan_ids_df, on="project_id", how="left")

    reason_exprs = F.array(
        F.when(F.col("inv_id").isNull(), F.lit("missing_inv_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("_is_orphan_project") == F.lit(True), F.lit("orphan_project_id")), 
        F.when(
            F.col("amount_num").isNull() | (F.col("amount_num") == 0.0),
            F.lit("invalid_or_zero_amount"),
        ),
        F.when(F.col("currency").isNull(), F.lit("missing_currency")),
        F.when(F.col("issued_date").isNull(), F.lit("invalid_issued_date")),
        F.when(
            _clean_str("paid_at").isNotNull() & F.col("paid_date").isNull(),
            F.lit("invalid_paid_date"),
        ),
    )

    evaluated_df = checked_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda r: r.isNotNull())
    ).drop("_is_orphan_project")

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0).drop("amount_num")

    dedup_window = Window.partitionBy("inv_id").orderBy(
        F.col("_batch_date").desc(),
        F.col("_ingested_at").desc(),
        F.col("issued_date").desc(),
        F.col("amount_num").desc(),
    )

    clean_base_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons")
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    with_eur_df = _join_fx_to_eur(clean_base_df, fx_df, date_col="issued_date")

    valid_df = (
        with_eur_df.withColumn("amount", F.col("amount_num"))
        .withColumn("is_credit_note", F.col("amount_num") < F.lit(0.0))
        .withColumn("net_amount_eur", F.col("amount_eur"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .drop("amount_num")
    )

    _write_daily_silver(valid_df, silver_path, batch_date)
    _write_daily_quarantine(spark, quarantine_df, quarantine_path, batch_date)

    valid_count = valid_df.count()
    quarantined_count = quarantine_df.count()
    print(
        f"Silver invoices complete for batch_date={batch_date}: "
        f"valid={valid_count}, quarantined={quarantined_count}"
    )

    return [
        check_unique_key(
            valid_df,
            ["inv_id"],
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_invoices",
        ),
        check_zero_null_eur(
            valid_df,
            "amount_eur",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_invoices",
        ),
        check_quarantine_ratio(
            valid_count=valid_count,
            quarantined_count=quarantined_count,
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_invoices",
        ),
    ]


def transform_expenses(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str,
    run_id: str,
) -> list:
    bronze_path = join_path(lakehouse_root, "bronze", "expenses")
    fx_path = join_path(lakehouse_root, "silver", "silver_fx_rates_daily")
    silver_path = join_path(lakehouse_root, "silver", "silver_expenses")
    quarantine_path = join_path(lakehouse_root, "silver_quarantine", "expenses")

    bronze_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    fx_df = spark.read.format("delta").load(fx_path)

    parsed_df = (
        bronze_df.withColumn("exp_id", _clean_str("exp_id"))
        .withColumn("department", _clean_str("department"))
        .withColumn("category", _clean_str("category"))
        .withColumn("currency", F.upper(_clean_str("currency")))
        .withColumn("amount_num", F.col("amount").cast("double"))
        .withColumn("expense_date", _parse_mixed_date("expense_date"))
    )

    reason_exprs = F.array(
        F.when(F.col("exp_id").isNull(), F.lit("missing_exp_id")),
        F.when(F.col("department").isNull(), F.lit("missing_department")),
        F.when(F.col("category").isNull(), F.lit("missing_category")),
        F.when(
            F.col("amount_num").isNull() | (F.col("amount_num") <= 0.0),
            F.lit("invalid_or_non_positive_amount"),
        ),
        F.when(F.col("currency").isNull(), F.lit("missing_currency")),
        F.when(F.col("expense_date").isNull(), F.lit("invalid_expense_date")),
    )

    evaluated_df = parsed_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda r: r.isNotNull())
    )

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0).drop("amount_num")

    # Deterministické odstranění duplicit a near-duplicit dle Tie-Breaker politiky
    dedup_window = Window.partitionBy("exp_id").orderBy(
        F.col("_batch_date").desc(),
        F.col("_ingested_at").desc(),
        F.col("expense_date").desc(),
        F.col("amount_num").desc(),
        F.col("category").asc(),
    )

    clean_base_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons")
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    with_eur_df = _join_fx_to_eur(clean_base_df, fx_df, date_col="expense_date")

    valid_df = (
        with_eur_df.withColumn("amount", F.col("amount_num"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .drop("amount_num")
    )

    _write_daily_silver(valid_df, silver_path, batch_date)
    _write_daily_quarantine(spark, quarantine_df, quarantine_path, batch_date)

    valid_count = valid_df.count()
    quarantined_count = quarantine_df.count()
    print(
        f"Silver expenses complete for batch_date={batch_date}: "
        f"valid={valid_count}, quarantined={quarantined_count}"
    )

    return [
        check_unique_key(
            valid_df,
            ["exp_id"],
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_expenses",
        ),
        check_zero_null_eur(
            valid_df,
            "amount_eur",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_expenses",
        ),
        check_quarantine_ratio(
            valid_count=valid_count,
            quarantined_count=quarantined_count,
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_expenses",
        ),
    ]


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    dq_results = []
    dq_results.extend(transform_invoices(spark, batch_date, resolved_lakehouse, resolved_run_id))
    dq_results.extend(transform_expenses(spark, batch_date, resolved_lakehouse, resolved_run_id))

    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_invoices and silver_expenses.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-invoices-expenses")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()