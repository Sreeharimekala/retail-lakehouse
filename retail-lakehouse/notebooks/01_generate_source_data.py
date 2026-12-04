# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Generate source data (simulated source systems)
# MAGIC
# MAGIC In a real company the files would arrive from an ERP / e-commerce platform.
# MAGIC Here a deterministic simulator drops one batch of files into the landing volume:
# MAGIC
# MAGIC ```
# MAGIC /Volumes/<catalog>/ops/raw/<entity>/batch_id=<B001>/<entity>_<B001>.<csv|json>
# MAGIC ```
# MAGIC
# MAGIC Run it three times with `batch_id` = **B001**, **B002**, **B003**:
# MAGIC
# MAGIC | Batch | What it exercises |
# MAGIC |---|---|
# MAGIC | B001 | initial load with duplicates, bad dates, orphan FKs, invalid status codes, negative quantities |
# MAGIC | B002 | incremental load: new customers/products **and changed ones** (SCD2 / Type 1) |
# MAGIC | B003 | late-arriving status updates + a *replayed* file (idempotency test) |

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from retail_lakehouse.sample_data import write_batch, generate_batch

written = write_batch(cfg.volume_root, cfg.batch_id, SOURCE_FORMAT)
for entity, path in written.items():
    n = len(generate_batch(cfg.batch_id)[entity])
    print(f"{entity:12} {n:6} rows -> {path}")

# COMMAND ----------

# MAGIC %md ## Peek at the raw files (exactly as a source system would deliver them)

# COMMAND ----------

import os
for entity, path in written.items():
    print(f"\n=== {entity} ({os.path.getsize(path):,} bytes) ===")
    with open(path) as f:
        for _ in range(3):
            print(f.readline().rstrip())

# COMMAND ----------

display(dbutils.fs.ls(cfg.volume_root))