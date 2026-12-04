# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 · Gold — facts, aggregates and the reporting view
# MAGIC
# MAGIC | Table | Grain | Load |
# MAGIC |---|---|---|
# MAGIC | `gold.fact_sales` | one row per **order item** | MERGE on `order_item_id` (status updates flow through; re-runs are no-ops) |
# MAGIC | `gold.daily_sales` | one row per `order_date × channel` | full rebuild (`CREATE OR REPLACE`) – cheap, derived |
# MAGIC | `gold.inventory_summary` | one row per `product × warehouse`, latest snapshot | full rebuild |
# MAGIC | `gold.v_sales` | view for Power BI / Databricks SQL | fact joined to dims |
# MAGIC
# MAGIC Sales rule (from the course): `net_amount = quantity × unit_price − discount`.
# MAGIC Revenue KPIs exclude `CANCELLED` and `RETURNED` orders.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F, Window
from retail_lakehouse.audit import audited_step

AUDIT_TABLE = cfg.table("ops", "pipeline_runs")
G = lambda t: cfg.table("gold", t)          # noqa: E731
S = lambda t: cfg.silver_table(t)           # noqa: E731

# COMMAND ----------

# MAGIC %md ## fact_sales
# MAGIC The customer surrogate key is resolved **as of the order timestamp** (`order_ts BETWEEN effective_from AND effective_to`)
# MAGIC — that is the whole point of SCD2.

# COMMAND ----------

with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id, step="gold", table_name=G("fact_sales")) as m:
    items = spark.table(S("order_items")).alias("i")
    orders = spark.table(S("orders")).alias("o")
    # latest payment per order (an order can have retries)
    w = Window.partitionBy("order_id").orderBy(F.col("payment_ts").desc_nulls_last())
    pay = (spark.table(S("payments")).withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
             .select("order_id", "payment_method", F.col("status").alias("payment_status"), F.col("amount").alias("payment_amount"))
             .alias("p"))
    dim_c = spark.table(G("dim_customer")).select("customer_key", "customer_id", "effective_from", "effective_to").alias("c")
    dim_p = spark.table(G("dim_product")).select("product_key", "product_id").alias("pr")

    fact = (items
        .join(orders, "order_id", "inner")
        .join(pay, "order_id", "left")
        .join(dim_c, (F.col("o.customer_id") == F.col("c.customer_id"))
                     & (F.col("o.order_ts") >= F.col("c.effective_from"))
                     & (F.col("o.order_ts") <  F.col("c.effective_to")), "left")
        .join(dim_p, F.col("i.product_id") == F.col("pr.product_id"), "left")
        .select(
            F.col("i.order_item_id"), F.col("order_id"), F.col("o.order_date"),
            F.date_format("o.order_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.coalesce(F.col("c.customer_key"), F.lit(-1)).alias("customer_key"), F.col("o.customer_id"),
            F.coalesce(F.col("pr.product_key"), F.lit(-1)).alias("product_key"), F.col("i.product_id"),
            F.col("i.quantity"), F.col("i.unit_price"), F.col("i.discount"),
            (F.col("i.quantity") * F.col("i.unit_price")).cast("decimal(14,2)").alias("gross_amount"),
            F.col("i.line_amount").alias("net_amount"),
            F.col("o.status").alias("order_status"), F.col("o.channel"),
            F.col("p.payment_method"), F.col("p.payment_status"),
            (~F.col("o.status").isin("CANCELLED", "RETURNED")).alias("is_revenue"),
            F.lit(cfg.batch_id).alias("_batch_id"), F.current_timestamp().alias("_updated_at"),
        ))
    m["rows_read"] = fact.count()

    if not spark.catalog.tableExists(G("fact_sales")):
        fact.limit(0).write.format("delta").saveAsTable(G("fact_sales"))
        spark.sql(f"COMMENT ON TABLE {G('fact_sales')} IS 'Sales fact, one row per order item'")
    fact.createOrReplaceTempView("src_fact")
    spark.sql(f"""
        MERGE INTO {G('fact_sales')} AS t
        USING src_fact AS s
        ON t.order_item_id = s.order_item_id
        WHEN MATCHED AND (t.order_status <> s.order_status OR NOT (t.payment_status <=> s.payment_status)
                          OR t.customer_key <> s.customer_key OR t.net_amount <> s.net_amount)
             THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    m["rows_written"] = spark.table(G("fact_sales")).count()

# COMMAND ----------

# MAGIC %md ## daily_sales (aggregate)

# COMMAND ----------

with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id, step="gold", table_name=G("daily_sales")) as m:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {G('daily_sales')}
        COMMENT 'Daily revenue by channel (revenue excludes CANCELLED/RETURNED)'
        AS
        SELECT f.order_date,
               d.year_month,
               d.day_name,
               f.channel,
               count(DISTINCT f.order_id)                                   AS orders,        -- distinct! fact has many lines per order
               count(*)                                                     AS order_lines,
               sum(f.quantity)                                              AS units,
               sum(CASE WHEN f.is_revenue THEN f.gross_amount ELSE 0 END)   AS gross_revenue,
               sum(CASE WHEN f.is_revenue THEN f.discount     ELSE 0 END)   AS discounts,
               sum(CASE WHEN f.is_revenue THEN f.net_amount   ELSE 0 END)   AS net_revenue,
               sum(CASE WHEN NOT f.is_revenue THEN f.net_amount ELSE 0 END) AS cancelled_returned_amount,
               round(sum(CASE WHEN f.is_revenue THEN f.net_amount END) / nullif(count(DISTINCT CASE WHEN f.is_revenue THEN f.order_id END), 0), 2) AS avg_order_value
        FROM {G('fact_sales')} f
        JOIN {G('dim_date')} d ON d.date_key = f.date_key
        GROUP BY f.order_date, d.year_month, d.day_name, f.channel
    """)
    m["rows_written"] = spark.table(G("daily_sales")).count()

# COMMAND ----------

# MAGIC %md ## inventory_summary (latest snapshot per product × warehouse)

# COMMAND ----------

with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id, step="gold", table_name=G("inventory_summary")) as m:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {G('inventory_summary')}
        COMMENT 'Latest stock position per product and warehouse with a low-stock flag'
        AS
        WITH latest AS (
            SELECT *, row_number() OVER (PARTITION BY product_id, warehouse_id ORDER BY snapshot_date DESC) AS rn
            FROM {S('inventory')}
        ),
        sold_7d AS (
            SELECT product_id, sum(quantity) AS units_sold_7d
            FROM {G('fact_sales')}
            WHERE is_revenue AND order_date >= (SELECT max(order_date) FROM {G('fact_sales')}) - INTERVAL 7 DAYS
            GROUP BY product_id
        )
        SELECT l.snapshot_date, l.product_id, p.product_name, p.category, l.warehouse_id,
               l.on_hand_qty, l.reserved_qty, l.available_qty,
               coalesce(s.units_sold_7d, 0)                                   AS units_sold_7d,
               l.available_qty < 20                                           AS is_low_stock,
               round(l.available_qty / nullif(coalesce(s.units_sold_7d, 0) / 7.0, 0), 1) AS days_of_cover
        FROM latest l
        LEFT JOIN {G('dim_product')} p ON p.product_id = l.product_id
        LEFT JOIN sold_7d s ON s.product_id = l.product_id
        WHERE l.rn = 1
    """)
    m["rows_written"] = spark.table(G("inventory_summary")).count()

# COMMAND ----------

# MAGIC %md ## v_sales — the reporting view (what Power BI / Databricks SQL connects to)

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE VIEW {G('v_sales')}
    COMMENT 'Denormalised sales view for BI tools'
    AS
    SELECT f.order_item_id, f.order_id, f.order_date, d.year, d.quarter, d.month_name, d.day_name, d.is_weekend,
           c.customer_id, c.full_name AS customer_name, c.city, c.state, c.segment,
           p.product_id, p.product_name, p.category, p.sub_category,
           f.channel, f.order_status, f.payment_method, f.payment_status, f.is_revenue,
           f.quantity, f.unit_price, f.discount, f.gross_amount, f.net_amount
    FROM {G('fact_sales')} f
    LEFT JOIN {G('dim_date')}     d ON d.date_key     = f.date_key
    LEFT JOIN {G('dim_customer')} c ON c.customer_key = f.customer_key
    LEFT JOIN {G('dim_product')}  p ON p.product_key  = f.product_key
""")
print("view ok :", G("v_sales"))

# COMMAND ----------

# MAGIC %md ## Verify

# COMMAND ----------

display(spark.sql(f"SELECT order_date, channel, orders, units, net_revenue, avg_order_value FROM {G('daily_sales')} ORDER BY order_date DESC, channel LIMIT 20"))

# COMMAND ----------

display(spark.sql(f"""
    SELECT category, count(DISTINCT order_id) AS orders, sum(net_amount) AS net_revenue
    FROM {G('v_sales')} WHERE is_revenue GROUP BY category ORDER BY net_revenue DESC
"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {G('inventory_summary')} WHERE is_low_stock ORDER BY days_of_cover LIMIT 15"))