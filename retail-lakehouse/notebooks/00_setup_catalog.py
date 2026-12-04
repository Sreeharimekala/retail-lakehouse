# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 · Setup — Unity Catalog objects
# MAGIC
# MAGIC Creates everything the pipeline needs, idempotently (safe to re-run):
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | schemas `bronze`, `silver`, `gold`, `ops` | medallion layers + operations |
# MAGIC | volume `ops.raw` | landing zone for source files (`/Volumes/<catalog>/ops/raw`) |
# MAGIC | `ops.pipeline_runs` | audit: one row per step per run |
# MAGIC | `ops.validation_audit` | every data-quality check result |
# MAGIC
# MAGIC **Free Edition note** – the default catalog is `workspace`. If you later get a
# MAGIC company workspace, pass `catalog = retail_dev` and nothing else changes.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from retail_lakehouse.audit import PIPELINE_RUNS_SCHEMA
from retail_lakehouse.quality import AUDIT_SCHEMA

# Try to create the catalog (works in company workspaces); on Free Edition `workspace` already exists.
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {cfg.catalog}")
except Exception as e:  # noqa: BLE001
    print(f"Catalog not created ({type(e).__name__}); assuming it already exists: {cfg.catalog}")

for layer in ("bronze", "silver", "gold", "ops"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.schema(layer)} COMMENT 'Retail lakehouse – {layer} layer'")
    print("schema ok :", cfg.schema(layer))

spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.schema('ops')}.{cfg.raw_volume} COMMENT 'Raw source files landing zone'")
print("volume ok :", cfg.volume_root)

# COMMAND ----------

# MAGIC %md ## Operations tables (explicit schemas – never inferred)

# COMMAND ----------

def create_if_missing(table: str, schema, comment: str):
    if not spark.catalog.tableExists(table):
        spark.createDataFrame([], schema).write.format("delta").saveAsTable(table)
        spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")
        print("created   :", table)
    else:
        print("exists    :", table)

create_if_missing(cfg.table("ops", "pipeline_runs"), PIPELINE_RUNS_SCHEMA, "One row per pipeline step per run")
create_if_missing(cfg.table("ops", "validation_audit"), AUDIT_SCHEMA, "Data-quality check results")

# COMMAND ----------

# MAGIC %md ## Verify

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {cfg.catalog}"))
display(spark.sql(f"SHOW VOLUMES IN {cfg.schema('ops')}"))
display(spark.sql(f"SHOW TABLES IN {cfg.schema('ops')}"))