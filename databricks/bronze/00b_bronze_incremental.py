# Databricks notebook source
# MAGIC %md
# MAGIC # 00b – Bronze: safe reruns and incremental loads
# MAGIC Loads the files copied by Data Factory (`databricks_sdotc.bronze`) into Delta tables in `databricks_sdotc.bronze_delta`.
# MAGIC - **INCREMENTAL:** adds only rows with a `recordstamp` at or after the last loaded one that are not already there
# MAGIC - **FULL:** replaces the table. Used when `recordstamp` is not reliable, on the first load, or if an incremental load would miss rows
# MAGIC - Running it again with the same files adds nothing
# MAGIC - Logs every table, successful or failed, in `bronze_delta.load_log`
# MAGIC
# MAGIC Assumes each landing file is a **complete extract**, as today. A file with fewer rows than the table is refused, so a partial file cannot wipe out data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings

# COMMAND ----------

import uuid
from pyspark.sql import functions as F

landed_schema = "databricks_sdotc.bronze"
target_schema = "databricks_sdotc.bronze_delta"
log_table = f"{target_schema}.load_log"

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

# table name -> FULL or INCREMENTAL, from the load_type column
tables = {c["table_name"]: str(c["load_type"]).strip().upper() for c in config}

# Set to True only to replace a table with a smaller file on purpose
allow_fewer_rows = False

pipeline_columns = {"_ingest_timestamp", "_pipeline_run_id", "_source_file"}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load the tables

# COMMAND ----------

stamp = "try_cast(recordstamp AS TIMESTAMP)"


def load(table, wanted):
    """Load one table and return what was done."""
    if wanted not in ("FULL", "INCREMENTAL"):
        raise ValueError(f"load_type must be FULL or INCREMENTAL, not {wanted}")
    target = f"{target_schema}.{table}"
    landed = spark.table(f"{landed_schema}.{table}")
    source_columns = [c for c in landed.columns if c.lower() not in pipeline_columns]
    # The hash identifies a row by its SAP content, so the same row is never added twice
    landed = landed.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*source_columns)), 256))

    check = landed.selectExpr(
        "count(*) AS total",
        f"count_if({stamp} IS NULL) AS unusable",
        f"count_if({stamp} > current_timestamp()) AS future").collect()[0]
    if check["total"] == 0:
        raise ValueError("The landed file is empty")

    exists = spark.catalog.tableExists(target)
    before = spark.table(target).count() if exists else 0
    if check["total"] < before and not allow_fewer_rows:
        raise ValueError(f"The landed file has {check['total']} rows but the table has {before}. Nothing was changed.")

    def missing():
        """Landed rows that are not in the table."""
        return landed.join(spark.table(target).select("_row_hash"), "_row_hash", "left_anti")

    if wanted == "FULL":
        reason = "set to FULL in the control table"
    elif not exists:
        reason = "first load"
    elif check["unusable"] or check["future"]:
        reason = f"recordstamp: {check['unusable']} blank or invalid, {check['future']} in the future"
    else:
        last = spark.table(target).selectExpr(f"CAST(max({stamp}) AS STRING) AS s").collect()[0]["s"]
        # "At or after", because rows can share the last timestamp
        (missing().where(F.expr(f"{stamp} >= CAST('{last}' AS TIMESTAMP)"))
            .select(*spark.table(target).columns)
            .write.mode("append").saveAsTable(target))
        late = missing().count()
        after = spark.table(target).count()
        if late == 0:
            return "INCREMENTAL", f"rows from {last}", check["total"], after - before, after
        reason = f"incremental would miss {late} older rows"

    landed.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    after = spark.table(target).count()
    if after != check["total"]:
        raise ValueError(f"Loaded {after} rows but the file has {check['total']}")
    return "FULL", reason, check["total"], after, after


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {log_table} (
    run_id STRING, table_name STRING, load_type STRING, reason STRING, file_rows BIGINT,
    rows_written BIGINT, table_rows BIGINT, status STRING, error_message STRING, logged_at TIMESTAMP)""")

run_id = str(uuid.uuid4())
log_columns = """run_id string, table_name string, load_type string, reason string, file_rows long,
    rows_written long, table_rows long, status string, error_message string"""
failed = []
for table, wanted in tables.items():
    try:
        row = (run_id, table, *load(table, wanted), "Succeeded", None)
    except Exception as e:  # one failed table must not stop the others
        row = (run_id, table, wanted, None, None, 0, None, "Failed", str(e)[:1000])
        failed.append(table)
    (spark.createDataFrame([row], log_columns)
        .withColumn("logged_at", F.current_timestamp())
        .write.mode("append").saveAsTable(log_table))
    print(table, row[2], row[7])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the results
# MAGIC Every table should show `Succeeded`, with `table_rows` equal to `file_rows`.

# COMMAND ----------

display(spark.table(log_table).where(F.col("run_id") == run_id).orderBy("status", "load_type", "table_name"))

if failed:
    raise ValueError(f"Failed tables: {', '.join(failed)}. See error_message above.")
print(f"All {len(tables)} tables loaded")
