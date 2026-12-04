# Architecture

## Context

A retail company has five operational systems (customers/CRM, product catalogue, order management,
payments, warehouse inventory). Each exports files once a day. Analysts need a trustworthy star schema in
Databricks SQL / Power BI, and operations needs to know *every morning* whether yesterday's load is correct.

## Design decisions (and the alternative we rejected)

| Decision | Why | Rejected alternative |
|---|---|---|
| Unity Catalog three-level names, one schema per layer (`bronze`, `silver`, `gold`, `ops`) | Permissions per layer (`GRANT SELECT ON SCHEMA gold`), lineage, discoverability | one flat schema with prefixes |
| Raw files in a **UC volume**, not DBFS | Governed, works on serverless & Free Edition, no mount points | `dbfs:/FileStore` |
| **Auto Loader** with `availableNow` trigger | Exactly-once file tracking, schema evolution, scales to millions of files; behaves like batch | `spark.read` + a "processed files" table we would have to maintain |
| Bronze keeps **strings only** + `_rescued_data` | A type change in the source can never break ingestion; Bronze is the replay source | infer types in Bronze |
| Silver uses `try_cast` + **reject table with reason** | Bad rows are isolated and reportable, not silently nulled or dropped | `dropna()` / failing the job |
| Deterministic dedupe (`row_number` by key, latest `updated_at`) | Same input → same output; survives replays | `dropDuplicates()` (arbitrary row wins) |
| **MERGE** on business keys everywhere | Idempotent: retries, replays and late updates are safe | `append` (duplicates on retry) / `overwrite` (loses history) |
| `dim_customer` **SCD2**, `dim_product` **Type 1** | Segment/city changes matter for analysis over time; a product's price history does not (price is on the fact line) | SCD2 for everything (complexity) |
| Surrogate keys as Delta **identity columns** | Compact joins, stable even if business keys are re-used; BI-tool friendly | hashes of business keys |
| Point-in-time join (`order_ts BETWEEN effective_from AND effective_to`) | Fact rows reflect the customer *as they were* at order time | join on `is_current` (rewrites history) |
| Aggregates (`daily_sales`, `inventory_summary`) rebuilt with `CREATE OR REPLACE` | Cheap, derived, always consistent with the fact | incremental aggregate maintenance |
| Quality gate as the **last job task**, CRITICAL → fail | A "green" job with wrong Gold data is the worst outcome | checks that only log |
| Business logic in `src/` (pure PySpark functions), orchestration in notebooks | Unit-testable with pytest in CI, re-usable in a Declarative Pipeline | all code inline in notebooks |
| Lakeflow Job defined as an **Asset Bundle** in Git | Reviewable, deployable to dev/test/prod identically | job built by hand in the UI |

## Data flow per batch

```
01 generate  →  /Volumes/<cat>/ops/raw/<entity>/batch_id=Bnnn/*.csv|json
02 bronze    →  bronze.<entity>_raw            (append, +_source_file,_batch_id,_ingested_at,_rescued_data)
03 silver    →  silver.<entity>                (MERGE)         ops.rejected_<entity> (append)    ops.validation_audit
04 gold dims →  gold.dim_date (rebuild)  gold.dim_product (MERGE T1)  gold.dim_customer (MERGE SCD2)
05 gold fact →  gold.fact_sales (MERGE)  gold.daily_sales / inventory_summary (rebuild)  gold.v_sales (view)
06 gate      →  ops.validation_audit    raise on CRITICAL
every step   →  ops.pipeline_runs
```

## Idempotency & recovery

* Re-running **any** notebook for the same `batch_id` yields the same tables (MERGE + reject-table delete-by-batch).
* Bronze is never modified: to rebuild Silver/Gold from scratch, drop `silver.*`/`gold.*` and re-run 03-06 per batch.
* A bad Silver load can be undone with `RESTORE TABLE silver.orders TO VERSION AS OF n` (see notebook 07).

## Scaling notes (what changes with 100× data)

* Silver: filter Bronze by `_ingested_at > watermark` (store in `ops.ingestion_watermarks`) instead of `_batch_id`.
* `fact_sales`: MERGE only the orders touched in the batch (join Bronze batch keys) instead of the full recompute.
* Enable liquid clustering on `fact_sales (order_date, customer_key)` and schedule `OPTIMIZE`/`VACUUM` weekly.
* Move Silver/Gold to a Lakeflow Declarative Pipeline (`sql/declarative_pipeline_variant.sql`) for managed incremental refresh and `AUTO CDC` SCD2.
