# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Reset — wipe the project so you can run it from scratch
# MAGIC
# MAGIC Drops the four schemas (tables, views, volume with raw files **and Auto Loader checkpoints**).
# MAGIC Nothing outside `<catalog>.{bronze,silver,gold,ops}` is touched.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

dbutils.widgets.dropdown("confirm", "no", ["no", "yes"], "Really drop everything?")
if dbutils.widgets.get("confirm") != "yes":
    raise SystemExit("Set the `confirm` widget to yes and re-run.")

for layer in ("gold", "silver", "bronze", "ops"):
    spark.sql(f"DROP SCHEMA IF EXISTS {cfg.schema(layer)} CASCADE")
    print("dropped :", cfg.schema(layer))
print("Done. Run 00_setup_catalog next.")
