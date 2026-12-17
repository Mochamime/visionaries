"""Backfill all Bronze ingestion jobs over a date range in ONE SparkSession.

Calls the same `run()` / `ingest_clients()` functions that the per-day
spark-submit jobs use, so the result in `lakehouse/bronze/*` is identical to
running each job with `--batch-date` for every day — just without paying the
JVM start-up cost 4 x 200 times.

Usage (inside the spark-master container):
    spark-submit /opt/workspace/scripts/bronze_backfill.py \
        --start 2026-01-01 --end 2026-07-19
"""

from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

from spark_jobs.bronze import (
    ingest_clients,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.common.spark_session import get_spark_session


def daterange(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def main() -> None:
    p = argparse.ArgumentParser(description="Backfill Bronze for a date range.")
    p.add_argument("--start", default="2026-01-01")
    p.add_argument("--end", default="2026-07-19")
    p.add_argument("--landing-root", default=None)
    p.add_argument("--lakehouse-root", default=None)
    args = p.parse_args()

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)

    spark = get_spark_session("bronze-backfill")
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    try:
        # Full-load reference tables: one load is enough (overwrite), stamp with the last date.
        ingest_clients.ingest_clients(spark, end.isoformat(), args.landing_root, args.lakehouse_root)
        ingest_reference.run(spark, end.isoformat(), args.landing_root, args.lakehouse_root)

        days = list(daterange(start, end))
        for i, d in enumerate(days, 1):
            ds = d.isoformat()
            ingest_hr.run(spark, ds, args.landing_root, args.lakehouse_root)
            ingest_finance.run(spark, ds, args.landing_root, args.lakehouse_root)
            ingest_crm_surveys.run(spark, ds, args.landing_root, args.lakehouse_root)
            print(f"=== [{i}/{len(days)}] {ds} done, elapsed {time.time() - t0:.0f}s", flush=True)
    finally:
        spark.stop()
    print(f"Backfill {args.start}..{args.end} finished in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
