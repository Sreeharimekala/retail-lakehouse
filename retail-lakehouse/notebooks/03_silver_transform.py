# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Silver — cleanse, validate, quarantine, MERGE
# MAGIC
# MAGIC For each entity (in dependency order):
# MAGIC
# MAGIC 1. Read **this batch** from Bronze (`_batch_id = :batch_id`).
# MAGIC 2. `clean_<entity>()` — trim/normalise, `try_cast` to real types, attach `_reasons`
# MAGIC    (null keys, bad dates, invalid codes, orphan foreign keys…).
# MAGIC 3. Split: valid rows → dedupe (latest `updated_at` per business key) → **MERGE** into `silver.<entity>`;
# MAGIC    invalid rows → **append** to `ops.rejected_<entity>` with `rejection_reason`.
# MAGIC 4. Reconcile: `source = accepted + rejected` (every row classified exactly once) → `ops.validation_audit`.
# MAGIC
# MAGIC Why MERGE and not append? Re-running a batch (retry, replay, late data) must not create duplicates.
# MAGIC Why not `dropDuplicates()`? It is non-deterministic; the window function always keeps the latest version.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F
from retail_lakehouse import transforms as tx
from retail_lakehouse import quality as q
from retail_lakehouse.audit import audited_step

AUDIT_TABLE = cfg.table("ops", "pipeline_runs")
VALIDATION_TABLE = cfg.table("ops", "validation_audit")
results = []   # quality results collected across entities


def ensure_table(table: str, like_df):
    """Create an empty Delta table with the frame's schema if it doesn't exist yet."""
    if not spark.catalog.tableExists(table):
        like_df.limit(0).write.format("delta").saveAsTable(table)
        print("created :", table)


def upsert(entity: str, df):
    """Idempotent MERGE on the business key. Newer updated_at wins; equal/older is a no-op update."""
    target = cfg.silver_table(entity)
    keys = BUSINESS_KEYS[entity]
    df = df.withColumn("_silver_updated_at", F.current_timestamp())
    ensure_table(target, df)
    view = f"src_{entity}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    matched_guard = "AND s.updated_at >= t.updated_at" if "updated_at" in df.columns else ""
    spark.sql(f"""
        MERGE INTO {target} AS t
        USING {view} AS s
        ON {on}
        WHEN MATCHED {matched_guard} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def write_rejected(entity: str, rejected):
    """Quarantine. Delete this batch's earlier rejects first so a re-run doesn't double-count."""
    target = cfg.rejected_table(entity)
    rejected = (rejected.withColumn("_run_id", F.lit(cfg.run_id))
                        .withColumn("_rejected_at", F.current_timestamp()))
    ensure_table(target, rejected)
    spark.sql(f"DELETE FROM {target} WHERE _batch_id = '{cfg.batch_id}'")
    rejected.write.format("delta").mode("append").saveAsTable(target)


def process(entity: str, clean_fn, *deps):
    with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id,
                      step="silver", table_name=cfg.silver_table(entity)) as m:
        bronze = spark.table(cfg.bronze_table(entity)).filter(F.col("_batch_id") == cfg.batch_id)
        rows_read = bronze.count()
        if rows_read == 0:
            m["message"] = "no rows for this batch"
            print(f"{entity}: nothing to do for batch {cfg.batch_id}")
            return

        cleaned = tx.finalize(clean_fn(bronze, *deps))
        valid, rejected = tx.split_valid_rejected(cleaned)
        n_valid, n_rejected = valid.count(), rejected.count()

        deduped = tx.dedupe_latest(valid, BUSINESS_KEYS[entity], "updated_at")
        n_written = deduped.count()

        upsert(entity, deduped)
        write_rejected(entity, rejected)

        m.update(rows_read=rows_read, rows_written=n_written, rows_rejected=n_rejected,
                 message=f"duplicates_removed={n_valid - n_written}")

        # quality: reconciliation + reject rate, recorded per entity
        results.extend(q.run_checks([
            q.Check(f"SILVER_RECONCILIATION_{entity.upper()}", q.CRITICAL, cfg.silver_table(entity),
                    lambda: (rows_read == n_valid + n_rejected, float(n_valid + n_rejected), float(rows_read),
                             f"source={rows_read} accepted={n_valid} rejected={n_rejected} dedup_dropped={n_valid - n_written}")),
            q.reject_rate_below(f"SILVER_REJECT_RATE_{entity.upper()}", valid, rejected, cfg.silver_table(entity), max_rate=0.05),
        ], cfg.batch_id, cfg.run_id))

# COMMAND ----------

# MAGIC %md ## Run in dependency order (parents before children)

# COMMAND ----------

process("customers",   tx.clean_customers)
process("products",    tx.clean_products)
process("orders",      tx.clean_orders,      spark.table(cfg.silver_table("customers")))
process("order_items", tx.clean_order_items, spark.table(cfg.silver_table("orders")), spark.table(cfg.silver_table("products")))
process("payments",    tx.clean_payments,    spark.table(cfg.silver_table("orders")))
process("inventory",   tx.clean_inventory,   spark.table(cfg.silver_table("products")))

q.write_audit(spark, results, VALIDATION_TABLE)
print(q.summary(results))
q.raise_if_critical_failed(results)

# COMMAND ----------

# MAGIC %md ## Verify

# COMMAND ----------

rows = []
for e in ENTITIES:
    s = spark.table(cfg.silver_table(e)).count()
    r = spark.table(cfg.rejected_table(e)).count() if spark.catalog.tableExists(cfg.rejected_table(e)) else 0
    rows.append((e, s, r))
display(spark.createDataFrame(rows, "entity STRING, silver_rows LONG, rejected_rows_all_batches LONG"))

# COMMAND ----------

# MAGIC %md ### Why were rows rejected? (this is what you show the source-system owner)

# COMMAND ----------

summary = None
for e in ENTITIES:
    t = cfg.rejected_table(e)
    if spark.catalog.tableExists(t):
        d = (spark.table(t).filter(F.col("_batch_id") == cfg.batch_id)
             .groupBy(F.lit(e).alias("entity"), "rejection_reason").count())
        summary = d if summary is None else summary.unionByName(d)
display(summary.orderBy("entity", F.desc("count")) if summary is not None else spark.range(0))

# COMMAND ----------

# MAGIC %md ### Delta time travel: what did `silver.orders` look like before this run?

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {cfg.silver_table('orders')}").select("version", "timestamp", "operation", "operationMetrics"))