# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 · Quality gate — the job fails here if the data is wrong
# MAGIC
# MAGIC A pipeline can finish *green* and still be wrong. This notebook runs cross-layer checks over the
# MAGIC six quality dimensions and writes every result to `ops.validation_audit`:
# MAGIC
# MAGIC | Dimension | Check |
# MAGIC |---|---|
# MAGIC | Uniqueness | no duplicate business keys in Silver / Gold |
# MAGIC | Completeness | every Silver order item is in `fact_sales`; every Silver customer has exactly one current dim row |
# MAGIC | Consistency | Σ `silver.order_items.line_amount` == Σ `fact_sales.net_amount` |
# MAGIC | Validity | no negative quantities / amounts; no unresolved surrogate keys (-1) |
# MAGIC | Integrity | no orphans between fact and dims |
# MAGIC | Timeliness | latest `order_date` is not older than the SLA |
# MAGIC
# MAGIC **CRITICAL** failures raise → the Lakeflow task fails → nobody consumes bad Gold data.
# MAGIC **WARNING** failures are recorded and shown, but do not stop the job.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from datetime import datetime
from pyspark.sql import functions as F
from retail_lakehouse import quality as q

G = lambda t: spark.table(cfg.table("gold", t))     # noqa: E731
S = lambda t: spark.table(cfg.silver_table(t))      # noqa: E731
name = lambda layer, t: cfg.table(layer, t)         # noqa: E731

checks = []

# ---- Uniqueness ------------------------------------------------------------------
for e, keys in BUSINESS_KEYS.items():
    checks.append(q.no_duplicate_keys(f"SILVER_UNIQUE_{e.upper()}", S(e), keys, cfg.silver_table(e)))
checks += [
    q.no_duplicate_keys("FACT_SALES_UNIQUE_ORDER_ITEM", G("fact_sales"), ["order_item_id"], name("gold", "fact_sales")),
    q.no_duplicate_keys("DIM_CUSTOMER_ONE_CURRENT_ROW", G("dim_customer").filter("is_current"), ["customer_id"], name("gold", "dim_customer")),
    q.no_duplicate_keys("DIM_PRODUCT_UNIQUE", G("dim_product"), ["product_id"], name("gold", "dim_product")),
]

# ---- Completeness ----------------------------------------------------------------
checks += [
    q.no_orphans("FACT_COVERS_ALL_SILVER_ITEMS", S("order_items"), G("fact_sales"), "order_item_id", name("gold", "fact_sales")),
    q.no_orphans("DIM_CUSTOMER_COVERS_SILVER", S("customers"), G("dim_customer").filter("is_current"), "customer_id", name("gold", "dim_customer")),
    q.no_orphans("DIM_PRODUCT_COVERS_SILVER", S("products"), G("dim_product"), "product_id", name("gold", "dim_product")),
]

# ---- Consistency (measures, not just counts) -----------------------------------------
checks.append(q.measure_reconciliation("REVENUE_SILVER_VS_FACT", S("order_items"), "line_amount",
                                       G("fact_sales"), "net_amount", name("gold", "fact_sales")))
checks.append(q.measure_reconciliation("REVENUE_FACT_VS_DAILY", G("fact_sales").filter("is_revenue"), "net_amount",
                                       G("daily_sales"), "net_revenue", name("gold", "daily_sales")))

# ---- Validity ----------------------------------------------------------------------
checks += [
    q.values_in_range("FACT_QUANTITY_POSITIVE", G("fact_sales"), "quantity", name("gold", "fact_sales"), min_value=1, severity=q.CRITICAL),
    q.values_in_range("FACT_NET_AMOUNT_NON_NEGATIVE", G("fact_sales"), "net_amount", name("gold", "fact_sales"), min_value=0),
    q.values_in_range("FACT_CUSTOMER_KEY_RESOLVED", G("fact_sales"), "customer_key", name("gold", "fact_sales"), min_value=0, severity=q.CRITICAL),
    q.values_in_range("FACT_PRODUCT_KEY_RESOLVED", G("fact_sales"), "product_key", name("gold", "fact_sales"), min_value=0, severity=q.CRITICAL),
    q.values_in_range("DIM_PRODUCT_PRICE_POSITIVE", G("dim_product"), "unit_price", name("gold", "dim_product"), min_value=0.01),
]

# ---- Integrity -----------------------------------------------------------------------
checks += [
    q.no_orphans("FACT_TO_DIM_CUSTOMER", G("fact_sales"), G("dim_customer"), "customer_key", name("gold", "fact_sales")),
    q.no_orphans("FACT_TO_DIM_PRODUCT", G("fact_sales"), G("dim_product"), "product_key", name("gold", "fact_sales")),
    q.no_orphans("FACT_TO_DIM_DATE", G("fact_sales"), G("dim_date"), "date_key", name("gold", "fact_sales")),
]

# ---- Timeliness (the simulated data is dated Nov-2025, so measure against the batch date) ----------
from retail_lakehouse.sample_data import BATCH_DATES
as_of = datetime.combine(BATCH_DATES.get(cfg.batch_id, datetime.utcnow().date()), datetime.min.time())
checks.append(q.freshness("FACT_SALES_FRESH_48H", G("fact_sales").withColumn("order_ts", F.col("order_date").cast("timestamp")),
                          "order_ts", name("gold", "fact_sales"), max_age_hours=48, now=as_of))

# COMMAND ----------

results = q.run_checks(checks, cfg.batch_id, cfg.run_id)
q.write_audit(spark, results, cfg.table("ops", "validation_audit"))
print(q.summary(results))

# COMMAND ----------

# MAGIC %md ## Audit trail for this batch

# COMMAND ----------

display(spark.table(cfg.table("ops", "validation_audit"))
        .filter(F.col("batch_id") == cfg.batch_id)
        .orderBy("passed", "severity", "check_name")
        .select("checked_at", "severity", "passed", "check_name", "table_name", "observed_value", "expected_value", "detail"))

# COMMAND ----------

display(spark.table(cfg.table("ops", "pipeline_runs"))
        .filter(F.col("batch_id") == cfg.batch_id)
        .orderBy("started_at")
        .select("started_at", "step", "table_name", "status", "rows_read", "rows_written", "rows_rejected", "duration_sec", "message"))

# COMMAND ----------

# Fail the task (and therefore the job) on CRITICAL failures – keep this as the LAST cell.
q.raise_if_critical_failed(results)
print("✅ Quality gate passed for batch", cfg.batch_id)