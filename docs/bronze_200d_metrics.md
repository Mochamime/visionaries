# Bronze — 200-day dev window metrics (slide 3)

Measured on 2026-12-17 on the local Docker stack (Spark 3.5.5 + Delta 3.3.0),
window `2026-01-01` – `2026-07-19`, landing zone `./data/landing` (1 161 files).

## Slide 3 numbers

| Metric | Measured | Reference | Status |
| :--- | ---: | ---: | :--- |
| 200d Raw Volume (sum of `count()` over 10 Bronze tables) | **1 516 871** | 1 516 871 | match |
| Dev Files (`countDistinct(_source_file)`) | **1 161** | 1 161 | match |
| Holdout Files | not measured | 400 | holdout data (`2026-07-20` – `2026-09-27`) not downloaded yet |
| Rerun Idempotency (total before → after rerun of `2026-01-05`) | **1 516 871 → 1 516 871, Δ = 0** | 0 | match |
| Corrupt Capture (`_corrupt_record IS NOT NULL`) | **no `_corrupt_record` column** | — | see note below |
| Rows with all business columns NULL (parse-failure proxy) | **0** | — | — |

## Per table

| Table | Load type | Rows | Files | Batch dates |
| :--- | :--- | ---: | ---: | ---: |
| clients | full load CSV | 300 | 1 | 1 |
| projects | full load CSV | 800 | 1 | 1 |
| survey_questions | full load JSON | 10 | 1 | 1 |
| employees | daily CSV | 240 000 | 200 | 200 |
| timesheets | daily Parquet | 507 382 | 200 | 200 |
| fx_rates | weekday JSON | 852 | 142 | 142 |
| invoices | daily JSONL | 62 480 | 200 | 200 |
| expenses | daily CSV | 101 491 | 200 | 200 |
| crm_events | daily JSONL | 601 497 | 200 | 200 |
| employee_surveys | pulse JSONL | 2 059 | 16 | 16 |
| **Total** | | **1 516 871** | **1 161** | |

## Idempotency rerun (`--batch-date 2026-01-05`, all 5 Bronze jobs)

Every table: delta **+0**. Daily tables use
`mode("overwrite").option("replaceWhere", "_batch_date = '<date>'")`,
full-load tables use a full `overwrite`, so a rerun replaces the same rows
instead of appending them.

## Note on Corrupt Capture

The Bronze jobs do not add a `_corrupt_record` column: JSONL is parsed with
`from_json` and CSV is read with an explicit schema in the default PERMISSIVE
mode, so a broken line would land as a row with all business columns NULL.
There are 0 such rows. To show a real "Corrupt Capture" number, add
`_corrupt_record` to the raw schemas (and `columnNameOfCorruptRecord`) and
re-run the backfill; `scripts/bronze_metrics.py` picks it up automatically.

## How to reproduce (Windows PowerShell, from the repo folder)

`spark-submit` is not on `PATH` in the Spark image, so use the full path
`/opt/spark/bin/spark-submit`.

```powershell
docker compose up -d
```

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/workspace/scripts/bronze_backfill.py --start 2026-01-01 --end 2026-07-19
```

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/workspace/scripts/bronze_metrics.py --snapshot
```

Idempotency: rerun one date with every Bronze job, then compare.

```powershell
foreach ($j in "ingest_clients","ingest_reference","ingest_hr","ingest_finance","ingest_crm_surveys") { docker compose exec spark-master /opt/spark/bin/spark-submit /opt/workspace/spark_jobs/bronze/$j.py --batch-date 2026-01-05 }
```

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/workspace/scripts/bronze_metrics.py --compare
```

Backfill time: 6 512 s (about 1 h 48 min) for 200 days in one SparkSession,
2 worker cores / 2 GB. Days slow down from ~17 s to ~40 s as the Delta logs grow.
