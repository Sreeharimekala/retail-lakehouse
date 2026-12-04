# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 07 · Analytics & Delta Lake features (exploration notebook — not part of the job)
# MAGIC
# MAGIC Business questions answered from Gold, then the Delta features every engineer is asked about in interviews:
# MAGIC time travel, `DESCRIBE HISTORY`, `RESTORE`, `OPTIMIZE` / liquid clustering, `VACUUM`.
# MAGIC
# MAGIC Tip: on any `display()` result click **+ → Visualization** to build a chart, and
# MAGIC **Dashboards → Create** to pin them into a Databricks SQL dashboard.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

G = cfg.schema("gold"); S = cfg.schema("silver"); O = cfg.schema("ops")

# COMMAND ----------

# MAGIC %md ## 1 · Revenue trend by day and channel

# COMMAND ----------

display(spark.sql(f"""
    SELECT order_date, channel, net_revenue, orders, avg_order_value
    FROM {G}.daily_sales ORDER BY order_date, channel
"""))

# COMMAND ----------

# MAGIC %md ## 2 · Top 10 customers (current attributes) and their segment

# COMMAND ----------

display(spark.sql(f"""
    SELECT customer_id, customer_name, city, segment,
           count(DISTINCT order_id) AS orders, round(sum(net_amount), 2) AS lifetime_value
    FROM {G}.v_sales
    WHERE is_revenue
    GROUP BY ALL
    ORDER BY lifetime_value DESC
    LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md ## 3 · Category × sub-category performance with margin

# COMMAND ----------

display(spark.sql(f"""
    SELECT v.category, v.sub_category,
           count(DISTINCT v.order_id)                         AS orders,
           sum(v.quantity)                                    AS units,
           round(sum(v.net_amount), 2)                        AS net_revenue,
           round(avg(p.margin_pct), 1)                        AS avg_margin_pct
    FROM {G}.v_sales v
    JOIN {G}.dim_product p ON p.product_id = v.product_id
    WHERE v.is_revenue
    GROUP BY ALL
    ORDER BY net_revenue DESC
"""))

# COMMAND ----------

# MAGIC %md ## 4 · SCD2 in action: revenue attributed to the segment the customer was in *at order time*

# COMMAND ----------

display(spark.sql(f"""
    SELECT c.segment AS segment_at_order_time, c.is_current AS is_customers_current_version,
           count(DISTINCT f.order_id) AS orders, round(sum(f.net_amount), 2) AS net_revenue
    FROM {G}.fact_sales f
    JOIN {G}.dim_customer c ON c.customer_key = f.customer_key
    WHERE f.is_revenue
    GROUP BY ALL ORDER BY 1, 2
"""))

# COMMAND ----------

# MAGIC %md ## 5 · Operations: what happened in each run? (this is what you put on a monitoring dashboard)

# COMMAND ----------

display(spark.sql(f"""
    SELECT batch_id, step, status, count(*) AS steps, sum(rows_written) AS rows_written,
           sum(rows_rejected) AS rows_rejected, round(sum(duration_sec), 1) AS seconds
    FROM {O}.pipeline_runs
    GROUP BY ALL ORDER BY batch_id, step
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT batch_id, severity, passed, count(*) AS checks
    FROM {O}.validation_audit GROUP BY ALL ORDER BY batch_id, severity, passed
"""))

# COMMAND ----------

# MAGIC %md ## 6 · Delta Lake: history, time travel, restore

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {S}.orders").select("version", "timestamp", "operation", "operationParameters", "operationMetrics"))

# COMMAND ----------

# Compare the table now vs. its very first version
now = spark.table(f"{S}.orders").count()
v0 = spark.sql(f"SELECT count(*) FROM {S}.orders VERSION AS OF 0").first()[0]
print(f"silver.orders rows: version 0 = {v0}, current = {now}")

# COMMAND ----------

# MAGIC %md
# MAGIC ```sql
# MAGIC -- Undo a bad load (no re-processing needed):
# MAGIC RESTORE TABLE silver.orders TO VERSION AS OF 3;
# MAGIC
# MAGIC -- Or query a point in time:
# MAGIC SELECT * FROM silver.orders TIMESTAMP AS OF '2025-11-02 10:00:00';
# MAGIC ```

# COMMAND ----------

# MAGIC %md ## 7 · Delta Lake: layout & maintenance
# MAGIC * `DESCRIBE DETAIL` shows file count and size — many tiny files slow reads.
# MAGIC * `OPTIMIZE` compacts files; **liquid clustering** (`CLUSTER BY`) replaces partitioning + Z-ORDER for most tables.
# MAGIC * `VACUUM` deletes files no longer referenced (and ends time travel beyond the retention window — default 7 days).

# COMMAND ----------

display(spark.sql(f"DESCRIBE DETAIL {G}.fact_sales").select("name", "numFiles", "sizeInBytes", "clusteringColumns", "partitionColumns"))

# COMMAND ----------

spark.sql(f"ALTER TABLE {G}.fact_sales CLUSTER BY (order_date, customer_key)")
display(spark.sql(f"OPTIMIZE {G}.fact_sales"))

# COMMAND ----------

# MAGIC %md
# MAGIC ```sql
# MAGIC VACUUM gold.fact_sales RETAIN 168 HOURS;   -- run on a schedule, never ad hoc on a table you may need to time-travel
# MAGIC ```

# COMMAND ----------

# MAGIC %md ## 8 · Governance: document and secure the Gold layer (Unity Catalog)

# COMMAND ----------

spark.sql(f"ALTER TABLE {G}.fact_sales ALTER COLUMN net_amount COMMENT 'quantity * unit_price - discount, in INR'")
spark.sql(f"ALTER TABLE {G}.dim_customer ALTER COLUMN email COMMENT 'PII – mask for non-analyst groups'")
display(spark.sql(f"DESCRIBE TABLE EXTENDED {G}.fact_sales"))

# COMMAND ----------

# MAGIC %md
# MAGIC ```sql
# MAGIC -- Typical grants once you have groups (Free Edition: you are the only user, so this is for reference)
# MAGIC GRANT USE CATALOG ON CATALOG workspace TO `analysts`;
# MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA workspace.gold TO `analysts`;
# MAGIC -- column mask for PII
# MAGIC CREATE FUNCTION workspace.gold.mask_email(e STRING) RETURN CASE WHEN is_account_group_member('pii_readers') THEN e ELSE regexp_replace(e, '^[^@]+', '***') END;
# MAGIC ALTER TABLE workspace.gold.dim_customer ALTER COLUMN email SET MASK workspace.gold.mask_email;
# MAGIC ```