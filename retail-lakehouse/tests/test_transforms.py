"""Unit tests for Silver transformations (small, hand-written inputs)."""
import datetime as dt

from pyspark.sql import functions as F

from conftest import bronze_like
from retail_lakehouse import transforms as tx


def test_standardize_strings_trims_and_nulls_empties(spark):
    df = spark.createDataFrame([("  a  ",), ("",), ("   ",), (None,)], ["c"])
    out = [r.c for r in tx.standardize_strings(df, ["c"]).collect()]
    assert out == ["a", None, None, None]


def test_clean_customers_normalises_email_and_rejects_bad_rows(spark):
    rows = [
        {"customer_id": "C1", "first_name": "A", "last_name": "B", "email": "  A.B@Example.COM ", "phone": "1",
         "city": "X", "state": "Y", "country": "in", "segment": "Consumer", "updated_at": "2025-11-01 10:00:00"},
        {"customer_id": "C2", "first_name": "A", "last_name": "B", "email": "", "phone": "1",
         "city": "X", "state": "Y", "country": "IN", "segment": "Consumer", "updated_at": "2025-11-01 10:00:00"},
        {"customer_id": "C3", "first_name": "A", "last_name": "B", "email": "not-an-email", "phone": "1",
         "city": "X", "state": "Y", "country": "IN", "segment": "Consumer", "updated_at": "garbage"},
    ]
    out = tx.finalize(tx.clean_customers(bronze_like(spark, rows))).collect()
    by_id = {r.customer_id: r for r in out}
    assert by_id["C1"].is_valid and by_id["C1"].email == "a.b@example.com" and by_id["C1"].country == "IN"
    assert not by_id["C2"].is_valid and "NULL_EMAIL" in by_id["C2"].rejection_reason
    assert not by_id["C3"].is_valid
    assert "INVALID_EMAIL" in by_id["C3"].rejection_reason and "BAD_UPDATED_AT" in by_id["C3"].rejection_reason


def test_clean_products_try_cast_never_fails(spark):
    rows = [
        {"product_id": "P1", "product_name": "x", "category": "c", "sub_category": "s", "unit_price": "10.50", "cost": "5", "updated_at": "2025-11-01 10:00:00"},
        {"product_id": "P2", "product_name": "x", "category": "c", "sub_category": "s", "unit_price": "abc", "cost": "5", "updated_at": "2025-11-01 10:00:00"},
        {"product_id": "P3", "product_name": "x", "category": "c", "sub_category": "s", "unit_price": "-1", "cost": "5", "updated_at": "2025-11-01 10:00:00"},
    ]
    out = {r.product_id: r for r in tx.finalize(tx.clean_products(bronze_like(spark, rows))).collect()}
    assert out["P1"].is_valid and float(out["P1"].unit_price) == 10.5
    assert out["P2"].rejection_reason == "UNPARSEABLE_PRICE"
    assert out["P3"].rejection_reason == "NON_POSITIVE_PRICE"


def test_clean_orders_flags_orphans_and_bad_status(spark):
    customers = spark.createDataFrame([("C1",)], ["customer_id"])
    rows = [
        {"order_id": "O1", "customer_id": "C1", "order_date": "2025-11-01", "order_ts": "2025-11-01 09:00:00", "status": "delivered", "channel": "web", "updated_at": "2025-11-01 09:00:00"},
        {"order_id": "O2", "customer_id": "C9", "order_date": "2025-11-01", "order_ts": "2025-11-01 09:00:00", "status": "PAID", "channel": "APP", "updated_at": "2025-11-01 09:00:00"},
        {"order_id": "O3", "customer_id": "C1", "order_date": "2025/13/45", "order_ts": "2025-11-01 09:00:00", "status": "SHIPED", "channel": "APP", "updated_at": "2025-11-01 09:00:00"},
    ]
    out = {r.order_id: r for r in tx.finalize(tx.clean_orders(bronze_like(spark, rows), customers)).collect()}
    assert out["O1"].is_valid and out["O1"].status == "DELIVERED" and out["O1"].channel == "WEB"
    assert out["O2"].rejection_reason == "UNKNOWN_CUSTOMER"
    assert set(out["O3"].rejection_reason.split("; ")) == {"BAD_ORDER_DATE", "INVALID_STATUS"}


def test_clean_order_items_computes_line_amount_and_rejects_bad_qty(spark):
    orders = spark.createDataFrame([("O1",)], ["order_id"])
    products = spark.createDataFrame([("P1",)], ["product_id"])
    rows = [
        {"order_item_id": "I1", "order_id": "O1", "product_id": "P1", "quantity": 2, "unit_price": 100.0, "discount": 20.0},
        {"order_item_id": "I2", "order_id": "O1", "product_id": "P1", "quantity": 0, "unit_price": 100.0, "discount": None},
        {"order_item_id": "I3", "order_id": "O1", "product_id": "P9", "quantity": 1, "unit_price": 100.0, "discount": 0},
    ]
    out = {r.order_item_id: r for r in tx.finalize(tx.clean_order_items(bronze_like(spark, rows), orders, products)).collect()}
    assert out["I1"].is_valid and float(out["I1"].line_amount) == 180.0
    assert out["I2"].rejection_reason == "NON_POSITIVE_QUANTITY"
    assert out["I3"].rejection_reason == "UNKNOWN_PRODUCT"


def test_dedupe_latest_keeps_latest_updated_at(spark):
    df = spark.createDataFrame([
        ("K1", dt.datetime(2025, 1, 1), "old"),
        ("K1", dt.datetime(2025, 1, 2), "new"),
        ("K2", None, "only"),
    ], ["k", "updated_at", "v"])
    out = {r.k: r.v for r in tx.dedupe_latest(df, ["k"]).collect()}
    assert out == {"K1": "new", "K2": "only"}


def test_split_valid_rejected_classifies_every_row_exactly_once(spark):
    rows = [{"product_id": f"P{i}", "product_name": "x", "category": "c", "sub_category": "s",
             "unit_price": "10" if i % 3 else "bad", "cost": "1", "updated_at": "2025-11-01 00:00:00"} for i in range(30)]
    df = tx.finalize(tx.clean_products(bronze_like(spark, rows)))
    valid, rejected = tx.split_valid_rejected(df)
    assert valid.count() + rejected.count() == 30
    assert rejected.count() == 10
    assert "rejection_reason" in rejected.columns and "rejection_reason" not in valid.columns
