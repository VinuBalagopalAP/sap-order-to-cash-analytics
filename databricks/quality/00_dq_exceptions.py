# Databricks notebook source
# MAGIC %md
# MAGIC # 00 – Data Quality Exceptions Setup (Epic 8 / Shared Contract)
# MAGIC Creates `databricks_sdotc.quality.dq_exceptions` and provides `log_dq_exceptions()`
# MAGIC for Epics 3–8 (missing exchange rates, orphan items, duplicate keys, date anomalies).
# MAGIC
# MAGIC Safe to run again: `CREATE SCHEMA/TABLE IF NOT EXISTS` preserves existing logs,
# MAGIC and `log_dq_exceptions()` replaces prior rows only for the given `(source_table, rule_name)`.

# COMMAND ----------

from pyspark.sql import functions as F

quality_schema = "databricks_sdotc.quality"
dq_exceptions_table = f"{quality_schema}.dq_exceptions"


def ensure_dq_exceptions_table():
    """Create the shared quality schema and dq_exceptions Delta table if missing."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quality_schema}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {dq_exceptions_table} (
            exception_id     STRING,
            layer            STRING,
            source_table     STRING,
            business_key     STRING,
            rule_name        STRING,
            severity         STRING,
            column_name      STRING,
            actual_value     STRING,
            details          STRING,
            pipeline_run_id  STRING,
            logged_at        TIMESTAMP
        )
    """)


def log_dq_exceptions(
    exceptions_df,
    layer,
    source_table,
    rule_name,
    severity="ERROR",
    pipeline_run_id=None,
    replace_existing=True,
):
    """
    Write standardized exception rows into databricks_sdotc.quality.dq_exceptions.
    Expected columns in exceptions_df: business_key, column_name, actual_value, details.
    Returns the number of exception rows logged.
    """
    ensure_dq_exceptions_table()

    safe_source = source_table.replace("'", "''")
    safe_rule = rule_name.replace("'", "''")
    if replace_existing:
        spark.sql(
            f"DELETE FROM {dq_exceptions_table} "
            f"WHERE source_table = '{safe_source}' AND rule_name = '{safe_rule}'"
        )

    count = exceptions_df.count()
    if count == 0:
        return 0

    (
        exceptions_df
        .select(
            F.expr("uuid()").alias("exception_id"),
            F.lit(layer).alias("layer"),
            F.lit(source_table).alias("source_table"),
            F.col("business_key").cast("STRING").alias("business_key"),
            F.lit(rule_name).alias("rule_name"),
            F.lit(severity).alias("severity"),
            F.col("column_name").cast("STRING").alias("column_name"),
            F.col("actual_value").cast("STRING").alias("actual_value"),
            F.col("details").cast("STRING").alias("details"),
            F.lit(pipeline_run_id).cast("STRING").alias("pipeline_run_id"),
            F.current_timestamp().alias("logged_at"),
        )
        .write.mode("append")
        .saveAsTable(dq_exceptions_table)
    )
    return count


ensure_dq_exceptions_table()
print(f"Verified {dq_exceptions_table}")
