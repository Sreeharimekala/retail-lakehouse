"""Silver-layer transformations: pure PySpark functions, DataFrame in -> DataFrame out.

Design rules (from the Medallion / Data Quality chapters):

* Never fail the job on a bad value: use try_cast / try_to_date / try_to_timestamp
  so bad input becomes NULL and is then *rejected with a reason*, not lost.
* Every row is classified exactly once: valid  +  rejected  ==  input.
* Deduplicate deterministically: row_number() over the business key ordered by
  the source's updated_at (latest wins), never a plain dropDuplicates().
* Referential checks use left-anti joins against the *Silver* parent table.

Each `clean_<entity>` returns the typed frame plus an array column `_reasons`.
`finalize()` turns that into `is_valid` / `rejection_reason`.
"""
from __future__ import annotations

from typing import Iterable, List, Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

VALID_ORDER_STATUS = ["PLACED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
VALID_CHANNELS = ["WEB", "APP", "STORE"]
VALID_PAYMENT_STATUS = ["SUCCESS", "FAILED", "PENDING", "REFUNDED"]

META_COLS = ["_source_file", "_ingested_at", "_batch_id", "_source_system"]


# --------------------------------------------------------------------------------------
# Generic helpers
# --------------------------------------------------------------------------------------
def standardize_strings(df: DataFrame, cols: Iterable[str]) -> DataFrame:
    """Trim whitespace and turn empty strings into NULL."""
    for c in cols:
        df = df.withColumn(c, F.nullif(F.trim(F.col(c)), F.lit("")))
    return df


def with_reasons(df: DataFrame) -> DataFrame:
    """Start the `_reasons` accumulator (empty array of strings)."""
    return df.withColumn("_reasons", F.array().cast(T.ArrayType(T.StringType())))


def reject_if(df: DataFrame, condition, reason: str) -> DataFrame:
    """Append `reason` to `_reasons` for rows where `condition` is true."""
    return df.withColumn(
        "_reasons",
        F.when(condition, F.array_append(F.col("_reasons"), F.lit(reason))).otherwise(F.col("_reasons")),
    )


def reject_orphans(df: DataFrame, parent: DataFrame, key: str, reason: str) -> DataFrame:
    """Flag rows whose `key` does not exist in `parent` (left-anti style, via a join)."""
    parent_keys = parent.select(F.col(key).alias("__pk")).distinct()
    joined = df.join(parent_keys, df[key] == parent_keys["__pk"], "left")
    joined = reject_if(joined, F.col("__pk").isNull() & F.col(key).isNotNull(), reason)
    return joined.drop("__pk")


def dedupe_latest(df: DataFrame, keys: Sequence[str], order_col: str = "updated_at") -> DataFrame:
    """Keep the latest row per business key (deterministic tie-break on _ingested_at)."""
    order_cols = []
    if order_col and order_col in df.columns:
        order_cols.append(F.col(order_col).desc_nulls_last())
    if "_ingested_at" in df.columns:
        order_cols.append(F.col("_ingested_at").desc())
    if "_source_file" in df.columns:
        order_cols.append(F.col("_source_file").desc())
    if not order_cols:
        order_cols = [F.lit(1)]
    w = Window.partitionBy(*keys).orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def finalize(df: DataFrame) -> DataFrame:
    """Turn `_reasons` into is_valid / rejection_reason."""
    return (
        df.withColumn("is_valid", F.size("_reasons") == 0)
          .withColumn("rejection_reason", F.when(F.size("_reasons") > 0, F.concat_ws("; ", "_reasons")))
          .drop("_reasons")
    )


def split_valid_rejected(df: DataFrame):
    """Return (valid_df, rejected_df). Both keep all columns; rejected keeps the reason."""
    valid = df.filter("is_valid").drop("is_valid", "rejection_reason")
    rejected = df.filter("NOT is_valid").drop("is_valid")
    return valid, rejected


def _keep(df: DataFrame, business_cols: List[str]) -> DataFrame:
    """Select business columns + metadata + the reasons accumulator, in a stable order."""
    meta = [c for c in META_COLS if c in df.columns]
    return df.select(*business_cols, *meta, "_reasons")


# --------------------------------------------------------------------------------------
# Entity-specific cleansing (Bronze string columns -> typed Silver columns)
# --------------------------------------------------------------------------------------
def clean_customers(bronze: DataFrame) -> DataFrame:
    df = standardize_strings(bronze, ["customer_id", "first_name", "last_name", "email", "phone",
                                      "city", "state", "country", "segment"])
    df = (df.withColumn("email", F.lower("email"))
            .withColumn("country", F.upper("country"))
            .withColumn("updated_at", F.expr("try_to_timestamp(updated_at)")))
    df = with_reasons(df)
    df = reject_if(df, F.col("customer_id").isNull(), "NULL_CUSTOMER_ID")
    df = reject_if(df, F.col("email").isNull(), "NULL_EMAIL")
    df = reject_if(df, ~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$") & F.col("email").isNotNull(), "INVALID_EMAIL")
    df = reject_if(df, F.col("updated_at").isNull(), "BAD_UPDATED_AT")
    return _keep(df, ["customer_id", "first_name", "last_name", "email", "phone", "city", "state",
                      "country", "segment", "updated_at"])


def clean_products(bronze: DataFrame) -> DataFrame:
    df = standardize_strings(bronze, ["product_id", "product_name", "category", "sub_category"])
    df = (df.withColumn("unit_price", F.expr("try_cast(unit_price AS DECIMAL(12,2))"))
            .withColumn("cost", F.expr("try_cast(cost AS DECIMAL(12,2))"))
            .withColumn("updated_at", F.expr("try_to_timestamp(updated_at)")))
    df = with_reasons(df)
    df = reject_if(df, F.col("product_id").isNull(), "NULL_PRODUCT_ID")
    df = reject_if(df, F.col("unit_price").isNull(), "UNPARSEABLE_PRICE")
    df = reject_if(df, F.col("unit_price") <= 0, "NON_POSITIVE_PRICE")
    df = reject_if(df, F.col("updated_at").isNull(), "BAD_UPDATED_AT")
    return _keep(df, ["product_id", "product_name", "category", "sub_category", "unit_price", "cost", "updated_at"])


def clean_orders(bronze: DataFrame, silver_customers: DataFrame) -> DataFrame:
    df = standardize_strings(bronze, ["order_id", "customer_id", "status", "channel"])
    df = (df.withColumn("status", F.upper("status"))
            .withColumn("channel", F.upper("channel"))
            .withColumn("order_date", F.expr("CAST(try_to_timestamp(order_date) AS DATE)"))
            .withColumn("order_ts", F.expr("try_to_timestamp(order_ts)"))
            .withColumn("updated_at", F.expr("try_to_timestamp(updated_at)")))
    df = with_reasons(df)
    df = reject_if(df, F.col("order_id").isNull(), "NULL_ORDER_ID")
    df = reject_if(df, F.col("order_date").isNull(), "BAD_ORDER_DATE")
    df = reject_if(df, ~F.col("status").isin(VALID_ORDER_STATUS), "INVALID_STATUS")
    df = reject_if(df, ~F.col("channel").isin(VALID_CHANNELS), "INVALID_CHANNEL")
    df = reject_orphans(df, silver_customers, "customer_id", "UNKNOWN_CUSTOMER")
    df = reject_if(df, F.col("customer_id").isNull(), "NULL_CUSTOMER_ID")
    return _keep(df, ["order_id", "customer_id", "order_date", "order_ts", "status", "channel", "updated_at"])


def clean_order_items(bronze: DataFrame, silver_orders: DataFrame, silver_products: DataFrame) -> DataFrame:
    df = standardize_strings(bronze, ["order_item_id", "order_id", "product_id"])
    df = (df.withColumn("quantity", F.expr("try_cast(quantity AS INT)"))
            .withColumn("unit_price", F.expr("try_cast(unit_price AS DECIMAL(12,2))"))
            .withColumn("discount", F.coalesce(F.expr("try_cast(discount AS DECIMAL(12,2))"), F.lit(0).cast("decimal(12,2)"))))
    df = with_reasons(df)
    df = reject_if(df, F.col("order_item_id").isNull(), "NULL_ORDER_ITEM_ID")
    df = reject_if(df, F.col("quantity").isNull() | (F.col("quantity") <= 0), "NON_POSITIVE_QUANTITY")
    df = reject_if(df, F.col("unit_price").isNull() | (F.col("unit_price") < 0), "INVALID_UNIT_PRICE")
    df = reject_orphans(df, silver_orders, "order_id", "UNKNOWN_ORDER")
    df = reject_orphans(df, silver_products, "product_id", "UNKNOWN_PRODUCT")
    df = df.withColumn("line_amount", (F.col("quantity") * F.col("unit_price") - F.col("discount")).cast("decimal(14,2)"))
    return _keep(df, ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "discount", "line_amount"])


def clean_payments(bronze: DataFrame, silver_orders: DataFrame) -> DataFrame:
    df = standardize_strings(bronze, ["payment_id", "order_id", "payment_method", "status"])
    df = (df.withColumn("status", F.upper("status"))
            .withColumn("payment_method", F.upper("payment_method"))
            .withColumn("amount", F.expr("try_cast(amount AS DECIMAL(14,2))"))
            .withColumn("payment_ts", F.expr("try_to_timestamp(payment_ts)")))
    df = with_reasons(df)
    df = reject_if(df, F.col("payment_id").isNull(), "NULL_PAYMENT_ID")
    df = reject_if(df, F.col("amount").isNull() | (F.col("amount") < 0), "INVALID_AMOUNT")
    df = reject_if(df, ~F.col("status").isin(VALID_PAYMENT_STATUS), "INVALID_STATUS")
    df = reject_orphans(df, silver_orders, "order_id", "UNKNOWN_ORDER")
    return _keep(df, ["payment_id", "order_id", "payment_method", "amount", "payment_ts", "status"])


def clean_inventory(bronze: DataFrame, silver_products: DataFrame) -> DataFrame:
    df = standardize_strings(bronze, ["product_id", "warehouse_id"])
    df = (df.withColumn("snapshot_date", F.expr("CAST(try_to_timestamp(snapshot_date) AS DATE)"))
            .withColumn("on_hand_qty", F.expr("try_cast(on_hand_qty AS INT)"))
            .withColumn("reserved_qty", F.coalesce(F.expr("try_cast(reserved_qty AS INT)"), F.lit(0))))
    df = with_reasons(df)
    df = reject_if(df, F.col("snapshot_date").isNull(), "BAD_SNAPSHOT_DATE")
    df = reject_if(df, F.col("on_hand_qty").isNull() | (F.col("on_hand_qty") < 0), "INVALID_ON_HAND")
    df = reject_orphans(df, silver_products, "product_id", "UNKNOWN_PRODUCT")
    df = df.withColumn("available_qty", F.col("on_hand_qty") - F.col("reserved_qty"))
    return _keep(df, ["snapshot_date", "product_id", "warehouse_id", "on_hand_qty", "reserved_qty", "available_qty"])
