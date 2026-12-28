# Databricks notebook source
# MAGIC %md
# MAGIC # 00 – Bronze tables
# MAGIC Registers the Parquet files loaded by Data Factory as tables in `databricks_sdotc.bronze`.
# MAGIC It does not copy, change or delete any files, and is safe to run again.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register the tables

# COMMAND ----------

catalog = "databricks_sdotc"
schema = "bronze"
base = "abfss://bronze@stgsdotc.dfs.core.windows.net"

import json
import re

# The table list comes from ctl.ingestion_config. ADF passes the active rows as JSON.
dbutils.widgets.text("tables", "")
text = dbutils.widgets.get("tables").strip()
config = json.loads(text) if text else []
if not config:
    raise ValueError("No tables received. Run from ADF, or paste the control table rows into the 'tables' box as JSON.")
for c in config:
    if not re.fullmatch(r"[a-z0-9_]+", c["table_name"]):
        raise ValueError(f"Invalid table name: {c['table_name']}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

for c in config:
    name = f"{catalog}.{schema}.{c['table_name']}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING PARQUET LOCATION '{base}/{c['bronze_folder']}/'")

print(f"Registered {len(config)} tables in {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the row counts
# MAGIC Compare with the rows copied in `ctl.ingestion_log`. An empty table is an error.

# COMMAND ----------

results = [(c["table_name"], spark.table(f"{catalog}.{schema}.{c['table_name']}").count()) for c in config]
display(spark.createDataFrame(results, "table_name string, row_count long"))

empty = [name for name, rows in results if rows == 0]
if empty:
    raise ValueError(f"Empty tables: {', '.join(empty)}")
