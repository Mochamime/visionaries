"""Silver transformace pro odpovědi z eNPS dotazníků a jejich rozpad na jednotlivé otázky."""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    StringType,
    StructField,
    StructType,
)

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

# V Bronze je sloupec `answers` uložen jako JSON string, tady ho rozparsujeme
ANSWERS_SCHEMA = ArrayType(
    StructType(
        [
            StructField("question_id", StringType(), nullable=True),
            StructField("dimension", StringType(), nullable=True),
            StructField("numeric_score", StringType(), nullable=True),
            StructField("written_answer", StringType(), nullable=True),
        ]
    )
)


def _clean_str(column: Column) -> Column:
    """Ořízne mezery, prázdný řetězec převede na NULL."""
    trimmed = F.trim(column)
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _write_partition(df: DataFrame, path: str, batch_date: str) -> None:
    """Idempotentní zápis: přepíše pouze cílové _batch_date."""
    if DeltaTable.isDeltaTable(df.sparkSession, path):
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .option("replaceWhere", f"_batch_date = '{batch_date}'")
            .option("mergeSchema", "true")
            .save(path)
        )
    else:
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .save(path)
        )


def transform_surveys(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Postaví silver_survey_responses, silver_survey_answers a karanténu."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "employee_surveys")
    questions_path = join_path(resolved_lakehouse, "bronze", "survey_questions")
    responses_path = join_path(resolved_lakehouse, "silver", "silver_survey_responses")
    answers_path = join_path(resolved_lakehouse, "silver", "silver_survey_answers")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "survey_answers")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    bronze_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.lit(batch_date))
    )

    # --- 1. Deduplikace podle survey_id ---
    # Deterministické pravidlo: ponecháme nejnovější odeslání, při shodě
    # rozhodne _source_file, aby výsledek byl stejný i při opakovaném běhu.
    dedup_window = Window.partitionBy("survey_id").orderBy(
        F.col("submitted_at").desc(),
        F.col("_source_file").asc(),
    )
    responses_df = (
        bronze_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # --- 2. eNPS kategorie podle skóre otázky Q01 ---
    responses_df = (
        responses_df.withColumn("submitted_at_utc", F.to_timestamp("submitted_at"))
        .withColumn("enps_score", F.col("enps_score").cast("int"))
        .withColumn("overall_comment", _clean_str(F.col("overall_comment")))
        .withColumn(
            "enps_category",
            F.when(F.col("enps_score") >= 9, F.lit("Promoter"))
            .when(F.col("enps_score") >= 7, F.lit("Passive"))
            .when(F.col("enps_score") >= 0, F.lit("Detractor"))
            .otherwise(F.lit(None).cast("string")),
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    responses_out = responses_df.drop("answers")
    _write_partition(responses_out, responses_path, batch_date)

    # --- 3. Rozpad pole `answers` na jednotlivé řádky ---
    exploded_df = (
        responses_df.withColumn("answers_parsed", F.from_json("answers", ANSWERS_SCHEMA))
        .withColumn("answer", F.explode("answers_parsed"))
        .select(
            "survey_id",
            "emp_id",
            "submitted_at_utc",
            "_batch_date",
            F.col("answer.question_id").alias("question_id"),
            F.col("answer.dimension").alias("dimension"),
            F.col("answer.numeric_score").cast("int").alias("numeric_score"),
            _clean_str(F.col("answer.written_answer")).alias("written_answer"),
        )
        .withColumn("has_written_comment", F.col("written_answer").isNotNull())
    )

    # --- 4. Připojení katalogu otázek kvůli mezím platného rozsahu ---
    questions_df = spark.read.format("delta").load(questions_path).select(
        F.col("question_id"),
        F.col("scale_min").cast("int").alias("scale_min"),
        F.col("scale_max").cast("int").alias("scale_max"),
        F.col("prompt_text"),
    )
    joined_df = exploded_df.join(F.broadcast(questions_df), on="question_id", how="left")

    # --- 5. Karanténa odpovědí mimo povolený rozsah ---
    reason_exprs = F.array(
        F.when(F.col("numeric_score").isNull(), F.lit("missing_numeric_score")),
        F.when(
            F.col("numeric_score") < F.col("scale_min"),
            F.lit("score_below_scale_min"),
        ),
        F.when(
            F.col("numeric_score") > F.col("scale_max"),
            F.lit("score_above_scale_max"),
        ),
        F.when(F.col("scale_min").isNull(), F.lit("unknown_question_id")),
    )
    evaluated_df = joined_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda reason: reason.isNotNull())
    )

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0)
    valid_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    _write_partition(valid_df, answers_path, batch_date)
    _write_partition(quarantine_df, quarantine_path, batch_date)

    # --- 6. Tvrdá DQ kontrola na primární klíče ---
    dq_results = [
        check_not_null(
            responses_out,
            "survey_id",
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_survey_responses",
            severity="ERROR",
        ),
        check_not_null(
            valid_df,
            "question_id",
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_survey_answers",
            severity="ERROR",
        ),
    ]
    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)

    return responses_out, valid_df, quarantine_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build silver_survey_responses and silver_survey_answers."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    responses, answers, quarantine = transform_surveys(
        spark, batch_date, lakehouse_root, run_id
    )
    print(
        f"Silver surveys for {batch_date}: responses={responses.count()}, "
        f"answers={answers.count()}, quarantined={quarantine.count()}"
    )


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-surveys")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()