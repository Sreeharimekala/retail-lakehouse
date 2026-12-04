"""Run the Bronze -> Silver -> (dim_customer SCD2 / fact) logic on your laptop, without Databricks.

What is identical to the notebooks: sample data, Bronze shape, every Silver transform,
dedupe, rejected-row classification, SCD2 change detection, fact grain and revenue rule.
What is emulated: Delta MERGE / identity columns (replaced by DataFrame upserts on Parquet),
Auto Loader (replaced by a plain file read per batch).

Usage:  python scripts/simulate_locally.py [--root /tmp/retail_lakehouse]
Prints the per-batch numbers you should expect to see in Databricks.
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from retail_lakehouse import transforms as tx  # noqa: E402
from retail_lakehouse.config import BUSINESS_KEYS, ENTITIES, SOURCE_FORMAT  # noqa: E402
from retail_lakehouse.sample_data import write_batch  # noqa: E402

TRACKED = ["first_name", "last_name", "email", "phone", "city", "state", "country", "segment"]


def spark_session() -> SparkSession:
    s = (SparkSession.builder.master("local[2]").appName("retail-lakehouse-sim")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.driver.extraJavaOptions",
                 "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


class LocalLakehouse:
    """Tiny stand-in for Unity Catalog tables: one Parquet folder per table."""

    def __init__(self, spark, root):
        self.spark, self.root = spark, root

    def path(self, name):
        return os.path.join(self.root, "tables", name)

    def exists(self, name):
        return os.path.isdir(self.path(name))

    def read(self, name):
        return self.spark.read.parquet(self.path(name))

    def overwrite(self, name, df):
        tmp = self.path(name) + "__tmp"
        df.write.mode("overwrite").parquet(tmp)
        if self.exists(name):
            shutil.rmtree(self.path(name))
        os.rename(tmp, self.path(name))

    def append(self, name, df):
        df.write.mode("append").parquet(self.path(name))

    def merge(self, name, src, keys, order_col=None):
        """Emulate MERGE ... WHEN MATCHED (newer wins) UPDATE * WHEN NOT MATCHED INSERT *."""
        if not self.exists(name):
            self.overwrite(name, src)
            return
        tgt = self.read(name).withColumn("_prio", F.lit(0))
        src = src.withColumn("_prio", F.lit(1))
        order = [F.col(order_col).desc_nulls_last()] if order_col and order_col in src.columns else []
        w = Window.partitionBy(*keys).orderBy(*order, F.col("_prio").desc())
        merged = (tgt.unionByName(src, allowMissingColumns=True)
                     .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "_prio"))
        self.overwrite(name, merged.localCheckpoint() if hasattr(merged, "localCheckpoint") else merged)


def bronze(spark, lh, raw_root, batch_id):
    for e in ENTITIES:
        folder = os.path.join(raw_root, e, f"batch_id={batch_id}")
        if not os.path.isdir(folder):
            continue
        fmt = SOURCE_FORMAT[e]
        reader = spark.read.format(fmt).option("inferSchema", "false")
        if fmt == "csv":
            reader = reader.option("header", "true")
        else:
            reader = reader.option("primitivesAsString", "true")
        df = (reader.load(folder)
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_batch_id", F.lit(batch_id))
              .withColumn("_source_system", F.lit("retail_oltp")))
        lh.append(f"bronze.{e}_raw", df)


def silver(spark, lh, batch_id):
    stats = {}

    def process(e, fn, *deps):
        b = lh.read(f"bronze.{e}_raw").filter(F.col("_batch_id") == batch_id)
        n_src = b.count()
        if n_src == 0:
            stats[e] = (0, 0, 0, 0)
            return
        cleaned = tx.finalize(fn(b, *deps))
        valid, rejected = tx.split_valid_rejected(cleaned)
        n_valid, n_rej = valid.count(), rejected.count()
        dedup = tx.dedupe_latest(valid, BUSINESS_KEYS[e], "updated_at")
        n_written = dedup.count()
        lh.merge(f"silver.{e}", dedup, BUSINESS_KEYS[e], "updated_at")
        if n_rej:
            lh.append(f"ops.rejected_{e}", rejected)
        assert n_src == n_valid + n_rej, "reconciliation failed"
        stats[e] = (n_src, n_written, n_rej, n_valid - n_written)

    process("customers", tx.clean_customers)
    process("products", tx.clean_products)
    process("orders", tx.clean_orders, lh.read("silver.customers"))
    process("order_items", tx.clean_order_items, lh.read("silver.orders"), lh.read("silver.products"))
    process("payments", tx.clean_payments, lh.read("silver.orders"))
    process("inventory", tx.clean_inventory, lh.read("silver.products"))
    return stats


def dim_customer_scd2(spark, lh, batch_id):
    src = (lh.read("silver.customers")
           .withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in TRACKED]), 256)))
    if not lh.exists("gold.dim_customer"):
        dim = (src.withColumn("effective_from", F.lit("1900-01-01").cast("timestamp"))
                  .withColumn("effective_to", F.lit("9999-12-31").cast("timestamp"))
                  .withColumn("is_current", F.lit(True)))
        lh.overwrite("gold.dim_customer", dim)
        return
    dim = lh.read("gold.dim_customer")
    cur = dim.filter("is_current").select("customer_id", F.col("row_hash").alias("cur_hash"))
    changes = (src.join(cur, "customer_id", "left")
                  .filter(F.col("cur_hash").isNull() | (F.col("cur_hash") != F.col("row_hash")))
                  .withColumn("has_history", F.col("cur_hash").isNotNull()).drop("cur_hash"))
    changed_ids = changes.filter("has_history").select("customer_id", F.col("updated_at").alias("new_from"))
    expired = (dim.join(changed_ids, "customer_id", "left")
                  .withColumn("is_current", F.when(F.col("is_current") & F.col("new_from").isNotNull(), False).otherwise(F.col("is_current")))
                  .withColumn("effective_to", F.when(F.col("new_from").isNotNull() & ~F.col("is_current") & (F.col("effective_to") > F.lit("9000-01-01").cast("timestamp")), F.col("new_from")).otherwise(F.col("effective_to")))
                  .drop("new_from"))
    inserts = (changes.withColumn("effective_from", F.when(F.col("has_history"), F.col("updated_at")).otherwise(F.lit("1900-01-01").cast("timestamp")))
                      .withColumn("effective_to", F.lit("9999-12-31").cast("timestamp"))
                      .withColumn("is_current", F.lit(True)).drop("has_history"))
    lh.overwrite("gold.dim_customer", expired.unionByName(inserts, allowMissingColumns=True).localCheckpoint())


def fact_sales(spark, lh):
    items, orders = lh.read("silver.order_items").alias("i"), lh.read("silver.orders").alias("o")
    dim_c = lh.read("gold.dim_customer").select("customer_id", "effective_from", "effective_to", "segment").alias("c")
    fact = (items.join(orders, "order_id")
                 .join(dim_c, (F.col("o.customer_id") == F.col("c.customer_id")) & (F.col("o.order_ts") >= F.col("c.effective_from")) & (F.col("o.order_ts") < F.col("c.effective_to")), "left")
                 .select("i.order_item_id", "order_id", "o.order_date", "o.status", "i.line_amount", F.col("c.segment").alias("segment_at_order"),
                         (~F.col("o.status").isin("CANCELLED", "RETURNED")).alias("is_revenue")))
    lh.overwrite("gold.fact_sales", fact)
    return fact


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="/tmp/retail_lakehouse")
    args = ap.parse_args()
    if os.path.isdir(args.root):
        shutil.rmtree(args.root)
    raw = os.path.join(args.root, "raw")
    spark = spark_session()
    lh = LocalLakehouse(spark, args.root)

    for batch in ("B001", "B002", "B003"):
        print(f"\n================  BATCH {batch}  ================")
        write_batch(raw, batch, SOURCE_FORMAT)
        bronze(spark, lh, raw, batch)
        stats = silver(spark, lh, batch)
        print(f"{'entity':12}{'bronze':>8}{'silver+':>9}{'rejected':>10}{'dups':>6}   silver total")
        for e, (src, written, rej, dups) in stats.items():
            total = lh.read(f"silver.{e}").count()
            print(f"{e:12}{src:8}{written:9}{rej:10}{dups:6}   {total}")
        dim_customer_scd2(spark, lh, batch)
        dim = lh.read("gold.dim_customer")
        fact = fact_sales(spark, lh)
        rev = fact.filter("is_revenue").agg(F.sum("line_amount")).first()[0]
        unresolved = fact.filter("segment_at_order IS NULL").count()
        delivered = fact.filter("status = 'DELIVERED'").select("order_id").distinct().count()
        print(f"dim_customer: current={dim.filter('is_current').count()} total_versions={dim.count()} "
              f"customers_with_2_versions={dim.groupBy('customer_id').count().filter('count>1').count()}")
        print(f"fact_sales: rows={fact.count()} distinct_orders={fact.select('order_id').distinct().count()} "
              f"delivered_orders={delivered} "
              f"net_revenue={float(rev):,.2f} unresolved_customer_keys={unresolved}")
        if lh.exists("ops.rejected_orders"):
            print("rejected orders by reason:",
                  {r.rejection_reason: r['count'] for r in lh.read("ops.rejected_orders").filter(F.col('_batch_id') == batch).groupBy("rejection_reason").count().collect()})


if __name__ == "__main__":
    main()
