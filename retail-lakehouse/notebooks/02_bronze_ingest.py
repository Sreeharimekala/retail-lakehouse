# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Bronze — incremental file ingestion with Auto Loader
# MAGIC
# MAGIC **Bronze is the safety net.** Rules:
# MAGIC * Every column is kept as a **string** (no type inference) – nothing can fail to parse here.
# MAGIC * Nothing is filtered, de-duplicated or fixed. Append only.
# MAGIC * Every row carries ingestion metadata: `_source_file`, `_ingested_at`, `_batch_id`, `_source_system`,
# MAGIC   plus Auto Loader's `_rescued_data` (anything that did not fit the schema).
# MAGIC
# MAGIC **Auto Loader** (`cloudFiles`) remembers which files it has already processed in a
# MAGIC checkpoint, so re-running this notebook ingests only *new* files. `trigger(availableNow=True)`
# MAGIC makes it behave like a batch job: process everything new, then stop.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F
from retail_lakehouse.audit import audited_step

AUDIT_TABLE = cfg.table("ops", "pipeline_runs")
SOURCE_SYSTEM = "retail_oltp"


def ingest_entity(entity: str) -> int:
    fmt = SOURCE_FORMAT[entity]
    target = cfg.bronze_table(entity)
    src_path = cfg.raw_path(entity)                      # whole entity folder; new batch folders are picked up

    reader = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.schemaLocation", cfg.schema_path(entity))
              .option("cloudFiles.inferColumnTypes", "false")          # strings only in Bronze
              .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
              .option("rescuedDataColumn", "_rescued_data"))
    if fmt == "csv":
        reader = reader.option("header", "true")

    df = (reader.load(src_path)
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_batch_id", F.regexp_extract(F.col("_metadata.file_path"), r"batch_id=([^/]+)", 1))
          .withColumn("_source_system", F.lit(SOURCE_SYSTEM)))

    q = (df.writeStream
           .format("delta")
           .option("checkpointLocation", cfg.checkpoint_path(entity))
           .option("mergeSchema", "true")
           .trigger(availableNow=True)
           .toTable(target))
    q.awaitTermination()

    # rows that belong to *this* batch (the stream may have picked up several)
    return spark.table(target).filter(F.col("_batch_id") == cfg.batch_id).count()


for entity in ENTITIES:
    with audited_step(spark, AUDIT_TABLE, run_id=cfg.run_id, batch_id=cfg.batch_id,
                      step="bronze", table_name=cfg.bronze_table(entity)) as m:
        m["rows_written"] = ingest_entity(entity)

# COMMAND ----------

# MAGIC %md ## Verify: row counts per batch and a look at the metadata columns

# COMMAND ----------

counts = None
for entity in ENTITIES:
    c = (spark.table(cfg.bronze_table(entity))
         .groupBy("_batch_id").count()
         .withColumn("table", F.lit(cfg.bronze_table(entity))))
    counts = c if counts is None else counts.unionByName(c)
display(counts.orderBy("table", "_batch_id"))

# COMMAND ----------

display(spark.table(cfg.bronze_table("orders")).filter(F.col("_batch_id") == cfg.batch_id).limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Try it
# MAGIC Re-run the ingestion cell above **without** generating a new batch. Auto Loader finds no new files and
# MAGIC the Bronze counts do not change — that is what makes a *replayable* ingestion safe to schedule.