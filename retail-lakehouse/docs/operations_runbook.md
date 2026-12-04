# Operations runbook — `retail-daily-load`

## Daily health check (2 minutes)

```sql
-- 1. Did every step succeed for yesterday's batch?
SELECT batch_id, step, table_name, status, rows_read, rows_written, rows_rejected, duration_sec
FROM workspace.ops.pipeline_runs
WHERE started_at >= current_date() - 1
ORDER BY started_at;

-- 2. Any failed checks?
SELECT severity, check_name, table_name, detail, checked_at
FROM workspace.ops.validation_audit
WHERE NOT passed AND checked_at >= current_date() - 1
ORDER BY severity, checked_at DESC;

-- 3. Reject rate trend (alert if > 5 %)
SELECT _batch_id, rejection_reason, count(*) AS rows
FROM workspace.ops.rejected_orders
GROUP BY ALL ORDER BY _batch_id DESC, rows DESC;
```

Set up a **Databricks SQL alert** on query 2 (`count(*) > 0`) so you never have to remember to run it.

## Failure scenarios

| Symptom | Likely cause | Action |
|---|---|---|
| `bronze_ingest` task fails: *schema mismatch / new column* | source added a column | Auto Loader already evolved the schema and stopped once; **re-run the task** — it continues. The new column arrives in Bronze; add it to `clean_<entity>` when the business needs it. |
| `silver_transform` fails with `SILVER_RECONCILIATION_*` | a transform dropped or duplicated rows (bug) | Nothing is published wrong: fix `transforms.py`, add a unit test, re-run the batch (MERGE is idempotent). |
| `quality_gate` fails `FACT_CUSTOMER_KEY_RESOLVED` | orders for a customer whose dim row is missing (dimension task skipped / order_ts outside any version window) | Check `dim_customer` for that `customer_id`; re-run `gold_dimensions` then `gold_facts`. |
| `quality_gate` fails `REVENUE_SILVER_VS_FACT` | fact MERGE partially applied or rejected items re-accepted | Re-run `gold_facts` (full recompute + MERGE), then the gate. |
| Reject rate spikes (`SILVER_REJECT_RATE_*` WARNING) | upstream data problem | Query `ops.rejected_<entity>` grouped by `rejection_reason`, send to the source owner, **do not** fix data by hand in Silver. |
| Wrong data already in Silver/Gold | bad batch merged | `RESTORE TABLE workspace.silver.orders TO VERSION AS OF <n>` (find n in `DESCRIBE HISTORY`), then re-run 04-06. |
| Need to reprocess a batch | after a source correction | Drop the corrected file into a **new** `batch_id=` folder (Auto Loader never re-reads a path it has seen). Re-run the job with that `batch_id`. |
| Everything must be rebuilt | logic change in Silver | Bronze is intact: drop `silver.*`, `gold.*` (not `ops`, not `bronze`), run 03-06 per batch in order B001 → B003. |

## Re-running safely

* Any task can be re-run for the same `batch_id`; results are identical (MERGE + delete-by-batch on reject tables).
* `batch_id` is stable across retries; every attempt gets a new `run_id` (see `ops.pipeline_runs`).
* Never run `VACUUM` with a retention shorter than the time you may need to `RESTORE` (default 7 days).

## Notifications

In `resources/retail_daily_load.job.yml` uncomment `email_notifications.on_failure` and add your address,
or in the UI: *Job → Notifications → Add → On failure*. For Slack/Teams use a **notification destination** (admin settings).

## Monthly maintenance

```sql
OPTIMIZE workspace.gold.fact_sales;          -- liquid clustering on (order_date, customer_key) is already set
VACUUM   workspace.gold.fact_sales RETAIN 168 HOURS;
ANALYZE TABLE workspace.gold.fact_sales COMPUTE STATISTICS FOR ALL COLUMNS;
```

## Cost notes (Free Edition → paid)

* Serverless is billed per second of use; the whole pipeline for one batch runs in a few minutes.
* Biggest lever at scale: Silver reading only the new batch (`_batch_id` / watermark) and `fact_sales` merging only touched orders — see *Scaling notes* in `architecture.md`.
* Schedule `OPTIMIZE`/`VACUUM` weekly, not daily; they cost more than they save on small tables.
