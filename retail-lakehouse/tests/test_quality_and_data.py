"""Tests for the quality framework and the sample-data generator."""
import os
import tempfile

import pytest

from retail_lakehouse import quality as q
from retail_lakehouse import sample_data
from retail_lakehouse.config import SOURCE_FORMAT, LakehouseConfig


# ---------------------------------------------------------------- quality framework
def test_count_match_can_hide_missing_and_duplicate_keys(spark):
    """The Chapter-18 lesson: counts match, but the data is wrong."""
    source = spark.createDataFrame([(1,), (2,), (3,)], ["id"])
    target = spark.createDataFrame([(1,), (2,), (2,)], ["id"])   # 3 rows: one missing, one duplicated
    empty = spark.createDataFrame([], "id INT")
    checks = [
        q.row_count_reconciliation("COUNT_MATCH", source, target, empty, "t"),
        q.no_duplicate_keys("NO_DUP_KEYS", target, ["id"], "t"),
        q.no_orphans("NO_MISSING_KEYS", source, target, "id", "t"),
    ]
    res = {r.check_name: r for r in q.run_checks(checks, "B001", "run1")}
    assert res["COUNT_MATCH"].passed is True
    assert res["NO_DUP_KEYS"].passed is False and res["NO_DUP_KEYS"].observed_value == 1
    assert res["NO_MISSING_KEYS"].passed is False and res["NO_MISSING_KEYS"].observed_value == 1
    with pytest.raises(RuntimeError, match="2 CRITICAL"):
        q.raise_if_critical_failed(list(res.values()))


def test_warning_does_not_fail_the_job(spark):
    df = spark.createDataFrame([(1, -5.0)], ["id", "amt"])
    res = q.run_checks([q.values_in_range("AMT_POSITIVE", df, "amt", "t", min_value=0, severity=q.WARNING)], "B", "r")
    assert res[0].passed is False
    q.raise_if_critical_failed(res)  # no exception
    assert q.summary(res) == {"total": 1, "passed": 0, "critical_failed": 0, "warnings": 1}


def test_check_errors_are_recorded_not_swallowed(spark):
    def boom():
        raise ValueError("kaboom")
    res = q.run_checks([q.Check("BOOM", q.CRITICAL, "t", boom)], "B", "r")
    assert res[0].passed is False and "kaboom" in res[0].detail
    assert q.results_to_df(spark, res).count() == 1


# ---------------------------------------------------------------- sample data
def test_generator_is_deterministic():
    a, b = sample_data.generate_batch("B001"), sample_data.generate_batch("B001")
    assert a == b


def test_batches_contain_the_planned_dirt():
    b1 = sample_data.generate_batch("B001")
    assert any(o["customer_id"] == "C99999" for o in b1["orders"])          # orphan
    assert any(o["status"] == "SHIPED" for o in b1["orders"])                # invalid status
    assert any(p["unit_price"] == "abc" for p in b1["products"])             # unparseable
    assert len(b1["customers"]) > 200                                        # duplicates appended
    b3 = sample_data.generate_batch("B003")
    ids = [o["order_id"] for o in b3["orders"]]
    assert len(ids) != len(set(ids))                                         # replay + dups
    assert sample_data.generate_batch("B003")["customers"] == []


def test_write_batch_creates_partitioned_folders():
    with tempfile.TemporaryDirectory() as root:
        written = sample_data.write_batch(root, "B002", SOURCE_FORMAT)
        assert set(written) == {"customers", "products", "orders", "order_items", "payments", "inventory"}
        assert written["orders"].endswith("orders/batch_id=B002/orders_B002.json")
        assert os.path.getsize(written["customers"]) > 0


def test_config_names():
    cfg = LakehouseConfig(catalog="retail_dev", batch_id="B001")
    assert cfg.bronze_table("orders") == "retail_dev.bronze.orders_raw"
    assert cfg.silver_table("orders") == "retail_dev.silver.orders"
    assert cfg.rejected_table("orders") == "retail_dev.ops.rejected_orders"
    assert cfg.raw_path("orders", "B001") == "/Volumes/retail_dev/ops/raw/orders/batch_id=B001"
