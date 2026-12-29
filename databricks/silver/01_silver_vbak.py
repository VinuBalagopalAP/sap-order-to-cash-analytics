# Databricks notebook source
# MAGIC %md
# MAGIC # 01 – Silver: sales orders (vbak)
# MAGIC Builds `databricks_sdotc.silver.vbak` from `databricks_sdotc.bronze_delta.vbak`, which `00b_bronze_incremental` loads.
# MAGIC - Keeps SAP client 100 only (awaiting BA)
# MAGIC - Removes exact duplicates, then keeps the latest version of each order (`mandt` + `vbeln`, by `recordstamp`)
# MAGIC - Then removes orders whose latest version is a delete
# MAGIC - Converts dates, amounts, and timestamps from text
# MAGIC - Stops before writing if an amount or timestamp cannot be converted, or `recordstamp` is blank
# MAGIC - Blank and invalid dates become NULL; invalid ones are logged in `silver.invalid_dates`
# MAGIC - Logs every removed row in `silver.cleansing_log`
# MAGIC
# MAGIC Safe to run again: each run replaces the table and its log rows. The log tables are shared with `02_silver_tables`.

# COMMAND ----------

from pyspark.sql import functions as F, Window

source = "databricks_sdotc.bronze_delta.vbak"
target = "databricks_sdotc.silver.vbak"
log_table = "databricks_sdotc.silver.cleansing_log"
invalid_table = "databricks_sdotc.silver.invalid_dates"
keys = ["mandt", "vbeln"]
client = "100"  # proposed; awaiting BA confirmation

wanted = {
    "DATE": ["erdat", "angdt", "bnddt", "audat", "gwldt", "guebg", "gueen",
             "vdatu", "aedat", "bstdk", "mahdt", "cmfre", "cmngv"],
    "DECIMAL(18,2)": ["netwr", "amtbl"],
    "TIMESTAMP": ["recordstamp", "_ingest_timestamp"],
}
types = {c: t for t, cols in wanted.items() for c in cols}

# Added by our pipeline, so ignored when looking for exact duplicates
pipeline_columns = {"_ingest_timestamp", "_pipeline_run_id", "_source_file", "_row_hash"}


def convert(column, sql_type):
    """SQL that converts a text column; gives NULL if the value is blank or invalid."""
    if sql_type != "DATE":
        return f"try_cast(`{column}` AS {sql_type})"
    # Accept only YYYY-MM-DD and YYYYMMDD. A plain cast would also turn '2022' into 2022-01-01.
    v = f"trim(`{column}`)"
    return (f"CASE WHEN {v} RLIKE '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' THEN try_cast({v} AS DATE) "
            f"WHEN {v} RLIKE '^[0-9]{{8}}$' THEN try_cast(concat_ws('-', substr({v}, 1, 4), substr({v}, 5, 2), substr({v}, 7, 2)) AS DATE) END")


def is_invalid(column, sql_type):
    """SQL that is true when a value has content but cannot be converted."""
    return (f"(coalesce(trim(`{column}`), '') NOT IN ('', '00000000', '0000-00-00') "
            f"AND ({convert(column, sql_type)}) IS NULL)")


bronze = spark.table(source).where(F.col("mandt") == client)

# Count values that have content but can't be converted
failed = bronze.agg(*[
    F.sum(F.expr(f"CASE WHEN {is_invalid(c, t)} THEN 1 ELSE 0 END")).alias(c)
    for c, t in types.items()
]).collect()[0].asDict()

display(spark.createDataFrame(
    [(c, types[c], n) for c, n in failed.items()],
    "column_name string, new_type string, failed_values long"))

# Invalid dates are logged below. Anything else would lose amounts or the version order, so stop before writing.
blocking = [c for c, n in failed.items() if n and types[c] != "DATE"]
if blocking:
    raise ValueError(f"Cannot convert: {', '.join(blocking)}. Nothing was written.")

# Without a recordstamp the latest version of an order cannot be chosen
blank_stamps = bronze.where("coalesce(trim(recordstamp), '') = ''").count()
if blank_stamps:
    raise ValueError(f"{blank_stamps} row(s) have a blank recordstamp. Nothing was written.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the table

# COMMAND ----------

source_columns = [c for c in bronze.columns if c not in pipeline_columns]
same_row = Window.partitionBy(*keys, "_row_hash").orderBy(F.col("_ingest_timestamp").desc())
latest = Window.partitionBy(*keys).orderBy(
    (F.col("_copy") > 1).asc(), F.col("recordstamp").desc(), F.col("_row_hash"))

# Remember invalid dates before they are converted to NULL
invalid = ", ".join(f"IF({is_invalid(c, 'DATE')}, named_struct('column_name', '{c}', 'value', `{c}`), NULL)"
                    for c in wanted["DATE"])
rows = (bronze
    .withColumn("_row_hash", F.sha2(F.to_json(F.struct(*source_columns)), 256))
    .withColumn("_invalid", F.expr(f"filter(array({invalid}), x -> x IS NOT NULL)")))
for c, t in types.items():
    rows = rows.withColumn(c, F.expr(convert(c, t)))

# Pick the latest version first, then drop deletes. The other way round would bring back old versions of deleted orders.
rows = (rows
    .withColumn("_copy", F.row_number().over(same_row))
    .withColumn("_version", F.row_number().over(latest))
    .withColumn("_reason", F.expr("""
        CASE WHEN _copy > 1 THEN 'exact_duplicate'
             WHEN _version > 1 THEN 'older_version'
             WHEN upper(trim(operation_flag)) = 'D'
               OR coalesce(try_cast(is_deleted AS BOOLEAN), false) THEN 'deleted'
             ELSE 'kept' END""")))

spark.sql("CREATE SCHEMA IF NOT EXISTS databricks_sdotc.silver")
(rows.where("_reason = 'kept'")
    .drop("_row_hash", "_invalid", "_copy", "_version", "_reason")
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Log removed rows and invalid dates

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {log_table} (
    table_name STRING, business_key STRING, recordstamp TIMESTAMP, reason STRING, logged_at TIMESTAMP)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {invalid_table} (
    table_name STRING, business_key STRING, recordstamp TIMESTAMP, column_name STRING, value STRING, logged_at TIMESTAMP)""")

spark.sql(f"DELETE FROM {log_table} WHERE table_name = 'vbak'")
(rows.where("_reason <> 'kept'")
    .select(F.lit("vbak").alias("table_name"),
            F.concat_ws("|", *keys).alias("business_key"),
            "recordstamp",
            F.col("_reason").alias("reason"),
            F.current_timestamp().alias("logged_at"))
    .write.mode("append").saveAsTable(log_table))

spark.sql(f"DELETE FROM {invalid_table} WHERE table_name = 'vbak'")
(rows.where("_reason = 'kept'")
    .select(F.lit("vbak").alias("table_name"),
            F.concat_ws("|", *keys).alias("business_key"),
            "recordstamp", F.explode("_invalid").alias("i"))
    .select("table_name", "business_key", "recordstamp", "i.column_name", "i.value",
            F.current_timestamp().alias("logged_at"))
    .write.mode("append").saveAsTable(invalid_table))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the result
# MAGIC For client 100: 7,554 rows and unique orders, dated 2022-01-04 to 2022-04-25, with no removed rows or invalid dates.

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS total_rows,
           COUNT(DISTINCT mandt, vbeln) AS unique_orders,
           MIN(erdat) AS first_order,
           MAX(erdat) AS last_order,
           (SELECT COUNT(*) FROM {log_table} WHERE table_name = 'vbak') AS removed_rows,
           (SELECT COUNT(*) FROM {invalid_table} WHERE table_name = 'vbak') AS invalid_dates
    FROM {target}
"""))
