"""Bronze metrics for the presentation slide (200-day dev window).

Prints:
  * row count per Bronze table and the total (reference: 1 516 871)
  * countDistinct(_source_file) over all Bronze tables (dev reference: 1 161)
  * the same for a holdout lakehouse, if --holdout-root is given (reference: 400)
  * corrupt capture: rows with `_corrupt_record IS NOT NULL` where that column
    exists; otherwise reported as "no column" plus a proxy count of rows whose
    business columns are ALL NULL (what from_json/CSV PERMISSIVE produce for
    an unparseable line)

Idempotency check:
    spark-submit .../bronze_metrics.py --snapshot     # save totals before
    (re-run the same --batch-date for all Bronze jobs)
    spark-submit .../bronze_metrics.py --compare      # delta vs. snapshot

Usage (inside the spark-master container):
    spark-submit /opt/workspace/scripts/bronze_metrics.py
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLES = [
    "clients",
    "projects",
    "survey_questions",
    "employees",
    "timesheets",
    "fx_rates",
    "invoices",
    "expenses",
    "crm_events",
    "employee_surveys",
]
META_COLS = {"_batch_date", "_ingested_at", "_source_file", "_corrupt_record"}
EXPECTED_ROWS = 1_516_871
EXPECTED_DEV_FILES = 1_161
EXPECTED_HOLDOUT_FILES = 400


def table_stats(spark, root: str) -> dict:
    out = {}
    for t in TABLES:
        path = join_path(root, "bronze", t)
        if not Path(path).joinpath("_delta_log").exists():
            out[t] = None
            continue
        df = spark.read.format("delta").load(path)
        data_cols = [c for c in df.columns if c not in META_COLS]
        all_null = F.lit(True)
        for c in data_cols:
            all_null = all_null & F.col(c).isNull()
        aggs = [
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("_source_file").alias("files"),
            F.countDistinct("_batch_date").alias("batch_dates"),
            F.sum(F.when(all_null, 1).otherwise(0)).alias("all_null_rows"),
        ]
        has_corrupt = "_corrupt_record" in df.columns
        if has_corrupt:
            aggs.append(F.sum(F.col("_corrupt_record").isNotNull().cast("int")).alias("corrupt"))
        r = df.agg(*aggs).collect()[0].asDict()
        r["corrupt"] = int(r["corrupt"] or 0) if has_corrupt else None
        r["all_null_rows"] = int(r["all_null_rows"] or 0)
        out[t] = r
    return out


def distinct_files(spark, root: str) -> int:
    dfs = []
    for t in TABLES:
        path = join_path(root, "bronze", t)
        if Path(path).joinpath("_delta_log").exists():
            dfs.append(spark.read.format("delta").load(path).select("_source_file"))
    if not dfs:
        return 0
    u = dfs[0]
    for d in dfs[1:]:
        u = u.unionByName(d)
    return u.agg(F.countDistinct("_source_file")).collect()[0][0]


def fmt(n) -> str:
    return "—" if n is None else f"{n:,}".replace(",", " ")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lakehouse-root", default=None)
    p.add_argument("--holdout-root", default=None, help="Lakehouse root with holdout Bronze.")
    p.add_argument("--snapshot", action="store_true", help="Save per-table counts.")
    p.add_argument("--compare", action="store_true", help="Compare with saved snapshot.")
    p.add_argument("--snapshot-file", default=None)
    args = p.parse_args()

    root = get_lakehouse_root(args.lakehouse_root)
    snap_file = Path(args.snapshot_file or join_path(root, "bronze_metrics_snapshot.json"))

    spark = get_spark_session("bronze-metrics", extra_conf={"spark.eventLog.enabled": "false"})
    spark.sparkContext.setLogLevel("WARN")
    try:
        stats = table_stats(spark, root)
        counts = {t: (s["rows"] if s else 0) for t, s in stats.items()}
        total = sum(counts.values())

        print("\n=== Bronze per table ===")
        print(f"{'table':<18}{'rows':>12}{'files':>8}{'dates':>7}{'corrupt':>9}{'all-NULL':>10}")
        for t, s in stats.items():
            if s is None:
                print(f"{t:<18}{'MISSING':>12}")
                continue
            print(
                f"{t:<18}{fmt(s['rows']):>12}{s['files']:>8}{s['batch_dates']:>7}"
                f"{('no col' if s['corrupt'] is None else fmt(s['corrupt'])):>9}"
                f"{fmt(s['all_null_rows']):>10}"
            )

        dev_files = distinct_files(spark, root)
        corrupt_vals = [s["corrupt"] for s in stats.values() if s and s["corrupt"] is not None]
        corrupt_total = sum(corrupt_vals) if corrupt_vals else None
        all_null_total = sum(s["all_null_rows"] for s in stats.values() if s)

        print("\n=== Slide 3 (Bronze) ===")
        mark = "OK" if total == EXPECTED_ROWS else f"diff {total - EXPECTED_ROWS:+,}"
        print(f"200d Raw Volume      : {fmt(total)}  (ref {fmt(EXPECTED_ROWS)}, {mark})")
        mark = "OK" if dev_files == EXPECTED_DEV_FILES else f"diff {dev_files - EXPECTED_DEV_FILES:+}"
        print(f"Dev files            : {fmt(dev_files)}  (ref {fmt(EXPECTED_DEV_FILES)}, {mark})")
        if args.holdout_root:
            h = distinct_files(spark, args.holdout_root)
            print(f"Holdout files        : {fmt(h)}  (ref {EXPECTED_HOLDOUT_FILES})")
        else:
            print("Holdout files        : not measured (no --holdout-root)")
        if corrupt_total is None:
            print("Corrupt Capture      : no _corrupt_record column in any Bronze table")
        else:
            print(f"Corrupt Capture      : {fmt(corrupt_total)}")
        print(f"All-NULL rows (proxy): {fmt(all_null_total)}")

        if args.snapshot:
            snap_file.write_text(json.dumps({"total": total, "tables": counts}, indent=2))
            print(f"\nSnapshot saved to {snap_file}")
        if args.compare:
            before = json.loads(snap_file.read_text())
            print("\n=== Rerun Idempotency ===")
            for t in TABLES:
                b, a = before["tables"].get(t, 0), counts[t]
                print(f"{t:<18}{fmt(b):>12} -> {fmt(a):>12}   delta {a - b:+}")
            d = total - before["total"]
            print(f"TOTAL             {fmt(before['total']):>12} -> {fmt(total):>12}   delta {d:+}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
