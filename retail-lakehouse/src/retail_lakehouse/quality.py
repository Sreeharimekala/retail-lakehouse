"""Reusable data-quality framework (Chapter 18 pattern).

    checks = [
        row_count_reconciliation(...),
        no_null_keys(...),
        no_duplicate_keys(...),
        ...
    ]
    results = run_checks(spark, checks, cfg)      # list[CheckResult]
    write_audit(spark, results, cfg)              # -> ops.validation_audit
    raise_if_critical_failed(results)             # job fails on CRITICAL

Every check is a small object with: name (UPPER_SNAKE_CASE), severity
(CRITICAL | WARNING), a function returning (passed, observed, expected, detail).
The framework never swallows an exception inside a check: a check that *errors*
is recorded as failed with the error text, then re-raised if CRITICAL.
"""
from __future__ import annotations

import traceback
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Callable, List, Optional, Sequence, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

CRITICAL = "CRITICAL"
WARNING = "WARNING"

CheckFn = Callable[[], Tuple[bool, Optional[float], Optional[float], str]]


@dataclass
class Check:
    name: str
    severity: str
    table: str
    fn: CheckFn


@dataclass
class CheckResult:
    check_name: str
    severity: str
    table_name: str
    passed: bool
    observed_value: Optional[float]
    expected_value: Optional[float]
    detail: str
    batch_id: str
    run_id: str
    checked_at: datetime


AUDIT_SCHEMA = T.StructType([
    T.StructField("check_name", T.StringType()),
    T.StructField("severity", T.StringType()),
    T.StructField("table_name", T.StringType()),
    T.StructField("passed", T.BooleanType()),
    T.StructField("observed_value", T.DoubleType()),
    T.StructField("expected_value", T.DoubleType()),
    T.StructField("detail", T.StringType()),
    T.StructField("batch_id", T.StringType()),
    T.StructField("run_id", T.StringType()),
    T.StructField("checked_at", T.TimestampType()),
])


# --------------------------------------------------------------------------------------
# Check factories
# --------------------------------------------------------------------------------------
def row_count_reconciliation(name: str, source: DataFrame, accepted: DataFrame, rejected: DataFrame,
                             table: str, severity: str = CRITICAL) -> Check:
    """source == accepted + rejected  (every row classified exactly once)."""
    def fn():
        s, a, r = source.count(), accepted.count(), rejected.count()
        return (s == a + r), float(a + r), float(s), f"source={s} accepted={a} rejected={r}"
    return Check(name, severity, table, fn)


def no_null_keys(name: str, df: DataFrame, keys: Sequence[str], table: str, severity: str = CRITICAL) -> Check:
    def fn():
        cond = None
        for k in keys:
            c = F.col(k).isNull()
            cond = c if cond is None else (cond | c)
        n = df.filter(cond).count()
        return n == 0, float(n), 0.0, f"rows with NULL in {list(keys)}: {n}"
    return Check(name, severity, table, fn)


def no_duplicate_keys(name: str, df: DataFrame, keys: Sequence[str], table: str, severity: str = CRITICAL) -> Check:
    def fn():
        n = df.groupBy(*keys).count().filter("count > 1").count()
        return n == 0, float(n), 0.0, f"duplicate key groups on {list(keys)}: {n}"
    return Check(name, severity, table, fn)


def no_orphans(name: str, child: DataFrame, parent: DataFrame, key: str, table: str,
               severity: str = CRITICAL) -> Check:
    def fn():
        n = child.join(parent.select(key).distinct(), key, "left_anti").count()
        return n == 0, float(n), 0.0, f"child rows with no parent on {key}: {n}"
    return Check(name, severity, table, fn)


def values_in_range(name: str, df: DataFrame, col: str, table: str, min_value=None, max_value=None,
                    severity: str = WARNING) -> Check:
    def fn():
        cond = F.lit(False)
        if min_value is not None:
            cond = cond | (F.col(col) < min_value)
        if max_value is not None:
            cond = cond | (F.col(col) > max_value)
        n = df.filter(cond).count()
        return n == 0, float(n), 0.0, f"{col} outside [{min_value}, {max_value}]: {n}"
    return Check(name, severity, table, fn)


def reject_rate_below(name: str, accepted: DataFrame, rejected: DataFrame, table: str,
                      max_rate: float = 0.05, severity: str = WARNING) -> Check:
    def fn():
        a, r = accepted.count(), rejected.count()
        rate = r / (a + r) if (a + r) else 0.0
        return rate <= max_rate, rate, max_rate, f"reject rate {rate:.2%} (accepted={a}, rejected={r})"
    return Check(name, severity, table, fn)


def measure_reconciliation(name: str, left: DataFrame, left_col: str, right: DataFrame, right_col: str,
                           table: str, tolerance: float = 0.01, severity: str = CRITICAL) -> Check:
    """SUM(left.left_col) ~= SUM(right.right_col) within tolerance (e.g. Silver vs Gold revenue)."""
    def fn():
        l = float(left.agg(F.sum(left_col)).first()[0] or 0)
        r = float(right.agg(F.sum(right_col)).first()[0] or 0)
        return abs(l - r) <= tolerance, r, l, f"sum({left_col})={l:.2f} vs sum({right_col})={r:.2f}"
    return Check(name, severity, table, fn)


def freshness(name: str, df: DataFrame, ts_col: str, table: str, max_age_hours: float,
              now: Optional[datetime] = None, severity: str = WARNING) -> Check:
    def fn():
        latest = df.agg(F.max(ts_col)).first()[0]
        if latest is None:
            return False, None, max_age_hours, "table is empty"
        ref = now or datetime.now(timezone.utc).replace(tzinfo=None)
        age_h = (ref - latest).total_seconds() / 3600
        return age_h <= max_age_hours, age_h, max_age_hours, f"latest {ts_col}={latest} age={age_h:.1f}h"
    return Check(name, severity, table, fn)


# --------------------------------------------------------------------------------------
# Runner / audit
# --------------------------------------------------------------------------------------
def run_checks(checks: List[Check], batch_id: str, run_id: str) -> List[CheckResult]:
    results: List[CheckResult] = []
    for chk in checks:
        try:
            passed, observed, expected, detail = chk.fn()
        except Exception as exc:  # noqa: BLE001 - we want to record *any* failure
            passed, observed, expected = False, None, None
            detail = f"CHECK ERROR: {exc!r}\n{traceback.format_exc()[-800:]}"
        results.append(CheckResult(chk.name, chk.severity, chk.table, bool(passed),
                                   observed, expected, detail, batch_id, run_id,
                                   datetime.now(timezone.utc).replace(tzinfo=None)))
        flag = "PASS" if passed else ("FAIL" if chk.severity == CRITICAL else "WARN")
        print(f"[{flag:4}] {chk.severity:8} {chk.name:40} {chk.table:45} {detail.splitlines()[0]}")
    return results


def results_to_df(spark: SparkSession, results: List[CheckResult]) -> DataFrame:
    rows = [asdict(r) for r in results]
    return spark.createDataFrame(rows, schema=AUDIT_SCHEMA)


def write_audit(spark: SparkSession, results: List[CheckResult], audit_table: str) -> None:
    results_to_df(spark, results).write.format("delta").mode("append").saveAsTable(audit_table)


def raise_if_critical_failed(results: List[CheckResult]) -> None:
    failed = [r for r in results if not r.passed and r.severity == CRITICAL]
    if failed:
        names = ", ".join(r.check_name for r in failed)
        raise RuntimeError(f"{len(failed)} CRITICAL data-quality check(s) failed: {names}")


def summary(results: List[CheckResult]) -> dict:
    return {
        "total": len(results),
        "passed": sum(r.passed for r in results),
        "critical_failed": sum((not r.passed) and r.severity == CRITICAL for r in results),
        "warnings": sum((not r.passed) and r.severity == WARNING for r in results),
    }
