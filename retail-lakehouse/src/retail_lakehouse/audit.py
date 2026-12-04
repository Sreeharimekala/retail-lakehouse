"""Operational audit: one row per (run, step, table) in ops.pipeline_runs.

Why: a job that is "green" in the scheduler can still have written 0 rows.
The audit table is what the operations runbook and the monitoring queries read.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import time

from pyspark.sql import SparkSession
from pyspark.sql import types as T

PIPELINE_RUNS_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("batch_id", T.StringType()),
    T.StructField("step", T.StringType()),
    T.StructField("table_name", T.StringType()),
    T.StructField("status", T.StringType()),          # SUCCESS | FAILED | SKIPPED
    T.StructField("rows_read", T.LongType()),
    T.StructField("rows_written", T.LongType()),
    T.StructField("rows_rejected", T.LongType()),
    T.StructField("message", T.StringType()),
    T.StructField("started_at", T.TimestampType()),
    T.StructField("finished_at", T.TimestampType()),
    T.StructField("duration_sec", T.DoubleType()),
])


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def log_step(spark: SparkSession, audit_table: str, *, run_id: str, batch_id: str, step: str,
             table_name: str, status: str, rows_read: int = 0, rows_written: int = 0,
             rows_rejected: int = 0, message: str = "", started_at: datetime | None = None) -> None:
    finished = _now()
    started = started_at or finished
    row = {
        "run_id": run_id, "batch_id": batch_id, "step": step, "table_name": table_name,
        "status": status, "rows_read": int(rows_read), "rows_written": int(rows_written),
        "rows_rejected": int(rows_rejected), "message": message[:4000],
        "started_at": started, "finished_at": finished,
        "duration_sec": (finished - started).total_seconds(),
    }
    spark.createDataFrame([row], schema=PIPELINE_RUNS_SCHEMA).write.format("delta").mode("append").saveAsTable(audit_table)


@contextmanager
def audited_step(spark: SparkSession, audit_table: str, *, run_id: str, batch_id: str, step: str, table_name: str):
    """Context manager: records SUCCESS/FAILED with timing and re-raises on failure.

        with audited_step(spark, cfg.table("ops","pipeline_runs"), run_id=..., batch_id=..., step="silver", table_name=tbl) as m:
            ... do work ...
            m["rows_written"] = n
    """
    metrics = {"rows_read": 0, "rows_written": 0, "rows_rejected": 0, "message": ""}
    started = _now()
    t0 = time.time()
    try:
        yield metrics
    except Exception as exc:  # noqa: BLE001
        log_step(spark, audit_table, run_id=run_id, batch_id=batch_id, step=step, table_name=table_name,
                 status="FAILED", message=f"{type(exc).__name__}: {exc}", started_at=started, **{k: v for k, v in metrics.items() if k != "message"})
        raise
    else:
        log_step(spark, audit_table, run_id=run_id, batch_id=batch_id, step=step, table_name=table_name,
                 status="SUCCESS", started_at=started, **metrics)
        print(f"[audit] {step:8} {table_name:45} read={metrics['rows_read']} written={metrics['rows_written']} "
              f"rejected={metrics['rows_rejected']} ({time.time() - t0:.1f}s)")
