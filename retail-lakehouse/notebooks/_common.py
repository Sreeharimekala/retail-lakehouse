# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # `_common` — shared bootstrap (run via `%run ./_common` from every notebook)
# MAGIC
# MAGIC Responsibilities:
# MAGIC 1. Put `../src` on `sys.path` so the notebooks can `import retail_lakehouse`.
# MAGIC 2. Read the job parameters (`batch_id`, `catalog`) from widgets.
# MAGIC 3. Build `cfg` (a `LakehouseConfig`) and print the run header.
# MAGIC
# MAGIC Nothing here touches data.

# COMMAND ----------

import os
import sys

# ---- 1. locate ../src relative to this notebook ---------------------------------
def _project_src() -> str:
    candidates = []
    try:  # notebook path inside the workspace (works on serverless + classic)
        nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        candidates.append(os.path.join("/Workspace", os.path.dirname(nb_path).lstrip("/"), "..", "src"))
    except Exception:
        pass
    candidates.append(os.path.join(os.getcwd(), "..", "src"))
    for c in candidates:
        c = os.path.abspath(c)
        if os.path.isdir(os.path.join(c, "retail_lakehouse")):
            return c
    raise FileNotFoundError(f"Could not find src/retail_lakehouse next to this notebook. Tried: {candidates}")

SRC = _project_src()
if SRC not in sys.path:
    sys.path.insert(0, SRC)

# Pick up code edits without restarting the kernel
import importlib
import retail_lakehouse, retail_lakehouse.config, retail_lakehouse.transforms, retail_lakehouse.quality, retail_lakehouse.audit, retail_lakehouse.sample_data
for _m in (retail_lakehouse.config, retail_lakehouse.transforms, retail_lakehouse.quality, retail_lakehouse.audit, retail_lakehouse.sample_data):
    importlib.reload(_m)

from retail_lakehouse.config import load_config, ENTITIES, SOURCE_FORMAT, BUSINESS_KEYS  # noqa: E402

# COMMAND ----------

# ---- 2. parameters (job task parameters arrive as widgets) ------------------------
dbutils.widgets.text("batch_id", "B001", "Batch ID (B001 | B002 | B003)")
dbutils.widgets.text("catalog", "workspace", "Unity Catalog catalog")

BATCH_ID = dbutils.widgets.get("batch_id").strip()
CATALOG = dbutils.widgets.get("catalog").strip()

# ---- 3. config -------------------------------------------------------------------
cfg = load_config(batch_id=BATCH_ID, catalog=CATALOG)
spark.sql(f"USE CATALOG {cfg.catalog}")

print(f"""
┌──────────────────────────────────────────────────────────────
│ Retail Lakehouse   v{retail_lakehouse.__version__}
│ catalog   : {cfg.catalog}
│ batch_id  : {cfg.batch_id}
│ run_id    : {cfg.run_id}
│ raw files : {cfg.volume_root}
│ src       : {SRC}
└──────────────────────────────────────────────────────────────
""")