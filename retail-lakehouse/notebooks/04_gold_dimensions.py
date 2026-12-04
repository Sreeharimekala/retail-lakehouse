# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · Gold — dimensions (`dim_date`, `dim_product` Type 1, `dim_customer` SCD Type 2)
# MAGIC
# MAGIC | Table | Grain | Change handling |
# MAGIC |---|---|---|
# MAGIC | `gold.dim_date` | one row per calendar day | rebuilt (static) |
# MAGIC | `gold.dim_product` | one row per product | **Type 1** – overwrite in place (price changes are not history-worthy here) |
# MAGIC | `gold.dim_customer` | one row per customer **version** | **Type 2** – expire old row, insert new row; `is_current`, `effective_from`, `effective_to` |
# MAGIC
# MAGIC Surrogate keys (`*_key`) are Delta **identity columns**. Facts join on the surrogate key, so a customer
# MAGIC who moved city keeps their old orders attributed to the old city (point-in-time correctness).

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F
from retail_lakehouse.audit import audited_step

AUDIT_TABLE = cfg.table("ops", "pipeline_runs")
G = lambda t: cfg.table("gold", t)          # noqa: E731
S = lambda t: cfg.silver_table(t)           # noqa: E731

# COMMAND ----------

# MAGIC %md ## dim_date

# COMMAND ----------

with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id, step="gold", table_name=G("dim_date")) as m:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {G('dim_date')}
        COMMENT 'Calendar dimension, one row per day'
        AS
        SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
               d                                        AS date,
               year(d)                                  AS year,
               quarter(d)                               AS quarter,
               month(d)                                 AS month,
               date_format(d, 'MMMM')                   AS month_name,
               day(d)                                   AS day,
               dayofweek(d)                             AS day_of_week,
               date_format(d, 'EEEE')                   AS day_name,
               weekofyear(d)                            AS week_of_year,
               dayofweek(d) IN (1, 7)                   AS is_weekend,
               date_format(d, 'yyyy-MM')                AS year_month
        FROM (SELECT explode(sequence(DATE'2024-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d)
    """)
    m["rows_written"] = spark.table(G("dim_date")).count()

# COMMAND ----------

# MAGIC %md ## dim_product — Type 1 (overwrite)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {G('dim_product')} (
        product_key     BIGINT GENERATED ALWAYS AS IDENTITY,
        product_id      STRING NOT NULL,
        product_name    STRING,
        category        STRING,
        sub_category    STRING,
        unit_price      DECIMAL(12,2),
        cost            DECIMAL(12,2),
        margin_pct      DECIMAL(5,2),
        source_updated_at TIMESTAMP,
        _batch_id       STRING,
        _updated_at     TIMESTAMP
    ) COMMENT 'Product dimension, SCD Type 1'
""")

with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id, step="gold", table_name=G("dim_product")) as m:
    src = (spark.table(S("products"))
           .withColumn("margin_pct", F.when(F.col("unit_price") > 0,
                                            ((F.col("unit_price") - F.col("cost")) / F.col("unit_price") * 100)).cast("decimal(5,2)")))
    src.createOrReplaceTempView("src_products")
    m["rows_read"] = src.count()
    spark.sql(f"""
        MERGE INTO {G('dim_product')} AS t
        USING src_products AS s
        ON t.product_id = s.product_id
        WHEN MATCHED AND s.updated_at > t.source_updated_at THEN UPDATE SET
            t.product_name = s.product_name, t.category = s.category, t.sub_category = s.sub_category,
            t.unit_price = s.unit_price, t.cost = s.cost, t.margin_pct = s.margin_pct,
            t.source_updated_at = s.updated_at, t._batch_id = '{cfg.batch_id}', t._updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT
            (product_id, product_name, category, sub_category, unit_price, cost, margin_pct, source_updated_at, _batch_id, _updated_at)
            VALUES (s.product_id, s.product_name, s.category, s.sub_category, s.unit_price, s.cost, s.margin_pct, s.updated_at, '{cfg.batch_id}', current_timestamp())
    """)
    m["rows_written"] = spark.table(G("dim_product")).count()

# COMMAND ----------

# MAGIC %md ## dim_customer — SCD Type 2 (one atomic MERGE)
# MAGIC
# MAGIC The classic "merge-key union" pattern:
# MAGIC * rows with `merge_key = customer_id` **match** the current version → expire it (if attributes changed) or insert (brand-new customer);
# MAGIC * a second copy of each *changed* customer with `merge_key = NULL` never matches → inserted as the new current version.
# MAGIC
# MAGIC `row_hash` decides whether anything tracked actually changed, so re-running the notebook is a no-op.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {G('dim_customer')} (
        customer_key    BIGINT GENERATED ALWAYS AS IDENTITY,
        customer_id     STRING NOT NULL,
        first_name      STRING,
        last_name       STRING,
        full_name       STRING,
        email           STRING,
        phone           STRING,
        city            STRING,
        state           STRING,
        country         STRING,
        segment         STRING,
        effective_from  TIMESTAMP NOT NULL,
        effective_to    TIMESTAMP NOT NULL,
        is_current      BOOLEAN NOT NULL,
        source_updated_at TIMESTAMP,
        row_hash        STRING,
        _batch_id       STRING,
        _updated_at     TIMESTAMP
    ) COMMENT 'Customer dimension, SCD Type 2 (is_current / effective_from / effective_to)'
""")

TRACKED = ["first_name", "last_name", "email", "phone", "city", "state", "country", "segment"]

with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id, step="gold", table_name=G("dim_customer")) as m:
    src = (spark.table(S("customers"))
           .withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in TRACKED]), 256)))
    cur = spark.table(G("dim_customer")).filter("is_current").select("customer_id", F.col("row_hash").alias("cur_hash"))
    changes = (src.join(cur, "customer_id", "left")
                  .filter(F.col("cur_hash").isNull() | (F.col("cur_hash") != F.col("row_hash")))
                  .withColumn("has_history", F.col("cur_hash").isNotNull())
                  .drop("cur_hash"))
    changes.createOrReplaceTempView("cust_changes")
    m["rows_read"] = changes.count()
    print(f"customers new or changed: {m['rows_read']}")

    spark.sql(f"""
        MERGE INTO {G('dim_customer')} AS t
        USING (
            SELECT customer_id AS merge_key, * FROM cust_changes
            UNION ALL
            SELECT NULL        AS merge_key, * FROM cust_changes WHERE has_history
        ) AS s
        ON t.customer_id = s.merge_key AND t.is_current = true
        WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
            t.is_current = false,
            t.effective_to = s.updated_at,
            t._batch_id = '{cfg.batch_id}',
            t._updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT
            (customer_id, first_name, last_name, full_name, email, phone, city, state, country, segment,
             effective_from, effective_to, is_current, source_updated_at, row_hash, _batch_id, _updated_at)
            VALUES
            (s.customer_id, s.first_name, s.last_name, concat_ws(' ', s.first_name, s.last_name), s.email, s.phone,
             s.city, s.state, s.country, s.segment,
             CASE WHEN s.has_history THEN s.updated_at ELSE TIMESTAMP'1900-01-01 00:00:00' END,
             TIMESTAMP'9999-12-31 00:00:00', true, s.updated_at, s.row_hash, '{cfg.batch_id}', current_timestamp())
    """)
    m["rows_written"] = spark.table(G("dim_customer")).count()

# COMMAND ----------

# MAGIC %md ## Verify

# COMMAND ----------

display(spark.sql(f"""
    SELECT is_current, count(*) AS versions, count(DISTINCT customer_id) AS customers
    FROM {G('dim_customer')} GROUP BY is_current ORDER BY is_current DESC
"""))

# COMMAND ----------

# MAGIC %md After batch **B002** this shows customers with two versions (segment changed to Corporate):

# COMMAND ----------

display(spark.sql(f"""
    SELECT customer_key, customer_id, full_name, city, segment, effective_from, effective_to, is_current
    FROM {G('dim_customer')}
    WHERE customer_id IN (SELECT customer_id FROM {G('dim_customer')} GROUP BY customer_id HAVING count(*) > 1)
    ORDER BY customer_id, effective_from
    LIMIT 20
"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {G('dim_product')} ORDER BY product_id LIMIT 10"))