"""Bronze ingestion job for `projects` and `survey_questions` (full-load reference datasets)."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

PROJECTS_RAW_SCHEMA = StructType(
    [
        StructField("project_id", StringType(), nullable=True),
        StructField("client_id", StringType(), nullable=True),
        StructField("budget_eur", StringType(), nullable=True),
        StructField("status", StringType(), nullable=True),
    ]
)

SURVEY_QUESTIONS_RAW_SCHEMA = StructType(
    [
        StructField("question_id", StringType(), nullable=True),
        StructField("dimension", StringType(), nullable=True),
        StructField("scale_min", StringType(), nullable=True),
        StructField("scale_max", StringType(), nullable=True),
        StructField("prompt_text", StringType(), nullable=True),
    ]
)


def _write_full_load_bronze(df: DataFrame, target_path: str, batch_date: str) -> None:
    """Přidá technická metadata a idempotentně přepíše celou referenční tabulku."""
    bronze_df = (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )


def ingest_projects(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "projects", "projects.csv")
    target_path = join_path(lakehouse_root, "bronze", "projects")

    raw_df = (
        spark.read.option("header", "true")
        .schema(PROJECTS_RAW_SCHEMA)
        .csv(source_path)
    )

    _write_full_load_bronze(raw_df, target_path, batch_date)
    print(f"Ingested {raw_df.count()} rows into bronze/projects for batch_date={batch_date}")


def ingest_survey_questions(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source_path = join_path(landing_root, "survey_questions", "survey_questions.json")
    target_path = join_path(lakehouse_root, "bronze", "survey_questions")

    raw_df = (
        spark.read.option("multiLine", "true")
        .schema(SURVEY_QUESTIONS_RAW_SCHEMA)
        .json(source_path)
    )

    _write_full_load_bronze(raw_df, target_path, batch_date)
    print(f"Ingested {raw_df.count()} rows into bronze/survey_questions for batch_date={batch_date}")


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    ingest_projects(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_survey_questions(spark, batch_date, resolved_landing, resolved_lakehouse)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest reference datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-reference")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
