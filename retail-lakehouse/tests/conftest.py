"""Shared pytest fixtures: one local SparkSession for the whole test session."""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]")
         .appName("retail-lakehouse-tests")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.driver.extraJavaOptions",
                 "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def bronze_like(spark, rows, batch_id="B001"):
    """Build a Bronze-shaped frame: every column is a string + metadata columns."""
    import datetime as dt
    from pyspark.sql import functions as F
    str_rows = [{k: (None if v is None else str(v)) for k, v in r.items()} for r in rows]
    df = spark.createDataFrame(str_rows)
    return (df.withColumn("_source_file", F.lit(f"/raw/x/batch_id={batch_id}/f"))
              .withColumn("_ingested_at", F.lit(dt.datetime(2025, 11, 1, 12, 0, 0)))
              .withColumn("_batch_id", F.lit(batch_id))
              .withColumn("_source_system", F.lit("test")))
