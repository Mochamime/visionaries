"""Silver transformace pro `silver_crm_events` s ošetřením skew na VIP_CORP_001."""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)


def transform_crm_events(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Načte Bronze crm_events, rozparsuje payload a obohatí o silver_clients."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "crm_events")
    clients_path = join_path(resolved_lakehouse, "silver", "silver_clients")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_crm_events")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    # Čteme pouze jednu denní partici -> zaručuje idempotenci při opakovaném běhu
    bronze_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.lit(batch_date))
    )

    # Payload má jinou strukturu pro každý event_type, proto ho čteme
    # přes get_json_object a originál si necháváme v payload_raw (bezztrátově)
    parsed_df = (
        bronze_df.withColumn("event_ts_utc", F.to_timestamp("timestamp"))
        .withColumn("payload_raw", F.col("payload"))
        # --- api_call ---
        .withColumn("endpoint", F.get_json_object("payload", "$.endpoint"))
        .withColumn("status_code", F.get_json_object("payload", "$.status_code").cast("int"))
        .withColumn("latency_ms", F.get_json_object("payload", "$.latency_ms").cast("int"))
        .withColumn("region", F.get_json_object("payload", "$.region"))
        # --- support_ticket ---
        .withColumn("ticket_id", F.get_json_object("payload", "$.ticket_id"))
        .withColumn("severity", F.get_json_object("payload", "$.severity"))
        .withColumn("module", F.get_json_object("payload", "$.module"))
        .withColumn("sla_hours", F.get_json_object("payload", "$.sla_hours").cast("int"))
        # Příznak pro gold_client_engagement (critical_ticket_count)
        .withColumn("is_critical", F.col("severity") == F.lit("critical"))
        # --- contract_renewal ---
        .withColumn("opportunity_id", F.get_json_object("payload", "$.opportunity_id"))
        .withColumn("stage", F.get_json_object("payload", "$.stage"))
        .withColumn("arr_delta_eur", F.get_json_object("payload", "$.arr_delta_eur").cast("double"))
        .withColumn("probability", F.get_json_object("payload", "$.probability").cast("double"))
                # --- page_view ---
        .withColumn("path", F.get_json_object("payload", "$.path"))
        .withColumn("referrer", F.get_json_object("payload", "$.referrer"))
        .withColumn("duration_sec", F.get_json_object("payload", "$.duration_sec").cast("int"))
        .withColumn("device", F.get_json_object("payload", "$.device"))
        # --- meeting_logged ---
        .withColumn("meeting_type", F.get_json_object("payload", "$.meeting_type"))
        .withColumn("attendees_count", F.get_json_object("payload", "$.attendees_count").cast("int"))
        .withColumn("outcome", F.get_json_object("payload", "$.outcome"))
        .withColumn("next_step_days", F.get_json_object("payload", "$.next_step_days").cast("int"))
        .drop("payload", "timestamp")
    )

    # VIP_CORP_001 tvoří ~45 % všech událostí, takže běžný shuffle join by vytvořil
    # jeden obrovský task. Číselník klientů je malý (~300 řádků), proto ho
    # broadcastujeme na všechny executory a shuffle vůbec nevznikne.
    clients_df = spark.read.format("delta").load(clients_path).select(
        "client_id", "client_name", "tier"
    )
    enriched_df = parsed_df.join(
        F.broadcast(clients_df), on="client_id", how="left"
    ).withColumn("_silver_updated_at", F.current_timestamp())

    # Zápis přepisuje pouze cílové _batch_date, ostatní dny zůstávají beze změny
    if DeltaTable.isDeltaTable(spark, silver_path):
        (
            enriched_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .option("replaceWhere", f"_batch_date = '{batch_date}'")
            .option("mergeSchema", "true")
            .save(silver_path)
        )
    else:
        (
            enriched_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .save(silver_path)
        )

    # Tvrdá DQ kontrola: primární klíč event_id nesmí být NULL
    dq_result = check_not_null(
        enriched_df,
        "event_id",
        run_id=resolved_run_id,
        batch_date=batch_date,
        layer="silver",
        table_name="silver_crm_events",
        severity="ERROR",
    )
    write_audit_results(spark, [dq_result], audit_path)
    enforce_dq_gate([dq_result])

    return enriched_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_crm_events.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    return transform_crm_events(spark, batch_date, lakehouse_root, run_id)


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-crm-events")
    try:
        df = transform_crm_events(
            spark, args.batch_date, args.lakehouse_root, args.run_id
        )
        print(f"silver_crm_events for {args.batch_date}: {df.count()} rows")
    finally:
        spark.stop()