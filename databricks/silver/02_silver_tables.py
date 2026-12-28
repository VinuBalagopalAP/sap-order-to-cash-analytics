# Databricks notebook source
# MAGIC %md
# MAGIC # 02 – Silver: the other 11 BRD tables
# MAGIC Builds `databricks_sdotc.silver.<table>` from `databricks_sdotc.bronze_delta.<table>`, which `00b_bronze_incremental` loads. `vbak` is built by `01_silver_vbak`.
# MAGIC - Keeps SAP client 100 only (awaiting BA)
# MAGIC - Removes exact duplicates, then keeps the latest version of each business key by `recordstamp`
# MAGIC - Then drops keys whose latest version is a delete
# MAGIC - Converts dates, amounts and quantities from text; SAP keys stay as text, with their leading zeros
# MAGIC - Blank and invalid dates become NULL; invalid ones are logged in `silver.invalid_dates`
# MAGIC - Logs every removed row in `silver.cleansing_log` and the counts in `silver.cleansing_summary`
# MAGIC
# MAGIC Safe to run again: each run replaces the tables and their log rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings

# COMMAND ----------

from pyspark.sql import functions as F, Window

bronze_schema = "databricks_sdotc.bronze_delta"
silver_schema = "databricks_sdotc.silver"
log_table = f"{silver_schema}.cleansing_log"
summary_table = f"{silver_schema}.cleansing_summary"
invalid_table = f"{silver_schema}.invalid_dates"

client = "100"  # proposed; awaiting BA confirmation

# keys: business key without mandt, which is added to every key below
# expected: Silver rows for client 100 in the 24 Dec 2026 load. Update or set to None when new data arrives.
tables = {
    "vbap": {
        "keys": ["vbeln", "posnr"], "expected": 7684,
        "date": ["erdat", "aedat", "stdat"],
        "amount": ["netwr", "netpr", "wavwr", "kzwi1", "kzwi2", "kzwi3", "kzwi4", "kzwi5", "kzwi6", "cmpre", "mwsbp"],
        "quantity": ["kwmeng", "lsmeng", "kbmeng", "klmeng", "zmeng", "umvkz", "umvkn", "kpein", "brgew", "ntgew", "volum"],
    },
    "likp": {
        "keys": ["vbeln"], "expected": 5922,
        "date": ["erdat", "aedat", "wadat", "wadat_ist", "lddat", "tddat", "lfdat", "kodat", "fkdat", "bldat", "podat"],
        "amount": ["netwr", "amtbl"],
        "quantity": ["btgew", "ntgew", "volum"],
    },
    "lips": {
        "keys": ["vbeln", "posnr"], "expected": 6018,
        "date": ["erdat", "aedat", "mbdat", "vfdat", "hsdat"],
        "amount": ["netwr", "netpr", "wavwr", "kzwi1", "kzwi2", "kzwi3"],
        "quantity": ["lfimg", "lgmng", "umvkz", "umvkn", "kpein", "brgew", "ntgew", "volum"],
    },
    "vbrk": {
        "keys": ["vbeln"], "expected": 6430,
        "date": ["fkdat", "erdat", "aedat", "fkdat_rl", "kurrf_dat"],
        "amount": ["netwr", "mwsbk"],
        "rate": ["kurrf"],
    },
    "vbrp": {
        "keys": ["vbeln", "posnr"], "expected": 6538,
        "date": ["erdat", "prsdt", "fbuda", "kursk_dat"],
        "amount": ["netwr", "wavwr", "kzwi1", "kzwi2", "kzwi3", "kzwi4", "kzwi5", "skfbp", "bonba", "cmpre", "mwsbp", "brtwr"],
        "quantity": ["fkimg", "fklmg", "lmeng", "umvkz", "umvkn", "brgew", "ntgew", "volum"],
        "rate": ["kursk"],
    },
    "vbfa": {
        "keys": ["vbelv", "posnv", "vbeln", "posnn", "vbtyp_n"], "expected": 40738,
        # Links between whole documents have no item numbers (538 rows in client 100)
        "may_be_blank": ["posnv", "posnn"],
        "date": ["erdat", "aedat"],
        "amount": ["rfwrt"],
        "quantity": ["rfmng", "brgew", "volum"],
    },
    "kna1": {
        "keys": ["kunnr"], "expected": 69,
        "date": ["erdat"],
    },
    "mara": {
        "keys": ["matnr"], "expected": 89,
        "date": ["ersda", "laeda", "datab", "liqdt", "mstdv"],
        "quantity": ["brgew", "ntgew", "volum"],
    },
    "makt": {
        "keys": ["matnr", "spras"], "expected": 89,
    },
    # gdatu stays as text here: it is an inverted date (99999999 - gdatu), converted in the currency step
    "tcurr": {
        "keys": ["kurst", "fcurr", "tcurr", "gdatu"], "expected": 11901,
        "rate": ["ukurs", "ffact", "tfact"],
    },
    "tcurf": {
        "keys": ["kurst", "fcurr", "tcurr", "gdatu"], "expected": 685,
        "rate": ["ffact", "tfact"],
    },
}

sql_types = {"date": "DATE", "amount": "DECIMAL(18,2)", "quantity": "DECIMAL(18,3)", "rate": "DECIMAL(18,5)"}

# Added by our pipeline, so ignored when looking for exact duplicates
pipeline_columns = {"_ingest_timestamp", "_pipeline_run_id", "_source_file", "_row_hash"}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that values can be converted
# MAGIC Stops before anything is written if an amount, quantity, rate or timestamp cannot be converted, or a key is blank.
# MAGIC Invalid dates do not stop the run; they are logged when the tables are built.

# COMMAND ----------

def column_types(cfg):
    types = {c: t for group, t in sql_types.items() for c in cfg.get(group, [])}
    types["recordstamp"] = "TIMESTAMP"
    types["_ingest_timestamp"] = "TIMESTAMP"
    return types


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


def read_bronze(table):
    df = spark.table(f"{bronze_schema}.{table}").where(F.col("mandt") == client)
    return df.toDF(*[c.lower() for c in df.columns])


problems = []
for table, cfg in tables.items():
    bronze = read_bronze(table)
    types = column_types(cfg)

    missing = [c for c in cfg["keys"] + list(types) if c not in bronze.columns]
    if missing:
        problems += [(table, c, "column missing", 1) for c in missing]
        continue

    checks = [
        F.sum(F.expr(f"CASE WHEN {is_invalid(c, t)} THEN 1 ELSE 0 END")).alias(f"{c}|cannot convert to {t}")
        for c, t in types.items() if t != "DATE"
    ] + [
        F.sum(F.expr(f"CASE WHEN coalesce(trim(`{c}`), '') = '' THEN 1 ELSE 0 END")).alias(f"{c}|blank")
        for c in ["recordstamp"] + [k for k in cfg["keys"] if k not in cfg.get("may_be_blank", [])]
    ]
    for name, n in bronze.agg(*checks).collect()[0].asDict().items():
        if n:
            column, problem = name.split("|")
            problems.append((table, column, problem, n))

if problems:
    display(spark.createDataFrame(problems, "table_name string, column_name string, problem string, row_count long"))
    raise ValueError(f"{len(problems)} problem(s) found. Nothing was written.")
print(f"All {len(tables)} tables passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the tables

# COMMAND ----------

def key_text(keys):
    """Key parts joined with |. Blank parts are kept so the positions stay clear."""
    return F.concat_ws("|", *[F.coalesce(F.col(k), F.lit("")) for k in keys])


def classify(bronze, cfg):
    """Convert the columns and mark each row as kept or with the reason it is removed."""
    keys = ["mandt"] + cfg["keys"]
    source_columns = [c for c in bronze.columns if c not in pipeline_columns]

    df = bronze.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*source_columns)), 256))
    # Remember invalid dates before they are converted to NULL
    invalid = ", ".join(f"IF({is_invalid(c, 'DATE')}, named_struct('column_name', '{c}', 'value', `{c}`), NULL)"
                        for c in cfg.get("date", []))
    df = df.withColumn("_invalid", F.expr(
        f"CAST(filter(array({invalid}), x -> x IS NOT NULL) AS ARRAY<STRUCT<column_name: STRING, value: STRING>>)"
        if invalid else "CAST(array() AS ARRAY<STRUCT<column_name: STRING, value: STRING>>)"))
    for c, t in column_types(cfg).items():
        df = df.withColumn(c, F.expr(convert(c, t)))

    same_row = Window.partitionBy(*keys, "_row_hash").orderBy(F.col("_ingest_timestamp").desc())
    # Copies sort last, so they never win. The hash only makes a timestamp tie repeatable.
    latest = Window.partitionBy(*keys).orderBy(
        (F.col("_copy") > 1).asc(), F.col("recordstamp").desc(), F.col("_row_hash"))

    # Pick the latest version first, then drop deletes. The other way round would bring back old versions.
    return (df
        .withColumn("_copy", F.row_number().over(same_row))
        .withColumn("_version", F.row_number().over(latest))
        .withColumn("_reason", F.expr("""
            CASE WHEN _copy > 1 THEN 'exact_duplicate'
                 WHEN _version > 1 THEN 'older_version'
                 WHEN upper(trim(operation_flag)) = 'D'
                   OR coalesce(try_cast(is_deleted AS BOOLEAN), false) THEN 'deleted'
                 ELSE 'kept' END""")))


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema}")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {log_table} (
    table_name STRING, business_key STRING, recordstamp TIMESTAMP, reason STRING, logged_at TIMESTAMP)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {invalid_table} (
    table_name STRING, business_key STRING, recordstamp TIMESTAMP, column_name STRING, value STRING, logged_at TIMESTAMP)""")

for table, cfg in tables.items():
    keys = ["mandt"] + cfg["keys"]
    rows = classify(read_bronze(table), cfg)

    (rows.where("_reason = 'kept'")
        .drop("_row_hash", "_invalid", "_copy", "_version", "_reason")
        .write.mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"{silver_schema}.{table}"))

    spark.sql(f"DELETE FROM {log_table} WHERE table_name = '{table}'")
    (rows.where("_reason <> 'kept'")
        .select(F.lit(table).alias("table_name"),
                key_text(keys).alias("business_key"),
                "recordstamp",
                F.col("_reason").alias("reason"),
                F.current_timestamp().alias("logged_at"))
        .write.mode("append").saveAsTable(log_table))

    spark.sql(f"DELETE FROM {invalid_table} WHERE table_name = '{table}'")
    (rows.where("_reason = 'kept'")
        .select(F.lit(table).alias("table_name"),
                key_text(keys).alias("business_key"),
                "recordstamp", F.explode("_invalid").alias("i"))
        .select("table_name", "business_key", "recordstamp", "i.column_name", "i.value",
                F.current_timestamp().alias("logged_at"))
        .write.mode("append").saveAsTable(invalid_table))
    print(f"{table} done")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the results
# MAGIC Every table should show `OK`: Bronze rows = Silver rows + logged removals, keys are unique, no other client or deleted record remains, and the row count is as expected. `invalid_dates` counts dates set to NULL; it does not fail the check.

# COMMAND ----------

results = []
for table, cfg in tables.items():
    keys = ["mandt"] + cfg["keys"]
    bronze_rows = read_bronze(table).count()
    removed = {r["reason"]: r["count"] for r in
               spark.table(log_table).where(F.col("table_name") == table).groupBy("reason").count().collect()}
    invalid_dates = spark.table(invalid_table).where(F.col("table_name") == table).count()
    s = spark.table(f"{silver_schema}.{table}").agg(
        F.count("*").alias("total_rows"),
        F.countDistinct(F.struct(*keys)).alias("unique_keys"),
        F.count_if(F.col("mandt") != client).alias("other_clients"),
        F.count_if(F.expr("upper(trim(operation_flag)) = 'D' OR coalesce(try_cast(is_deleted AS BOOLEAN), false)")).alias("deletes"),
    ).collect()[0]

    faults = []
    if bronze_rows != s["total_rows"] + sum(removed.values()):
        faults.append("does not reconcile")
    if s["unique_keys"] != s["total_rows"]:
        faults.append("keys not unique")
    if s["other_clients"]:
        faults.append("other clients present")
    if s["deletes"]:
        faults.append("deleted records present")
    # The expected counts are for client 100 only
    expected = cfg["expected"] if client == "100" else None
    if expected is not None and s["total_rows"] != expected:
        faults.append("unexpected row count")

    results.append((table, bronze_rows, removed.get("exact_duplicate", 0), removed.get("older_version", 0),
                    removed.get("deleted", 0), s["total_rows"], expected, invalid_dates, ", ".join(faults) or "OK"))

summary = spark.createDataFrame(results, """table_name string, bronze_rows long, exact_duplicates long,
    older_versions long, deleted long, silver_rows long, expected_rows long, invalid_dates long, result string""")
(summary.withColumn("checked_at", F.current_timestamp())
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(summary_table))
display(summary)

bad = [r[0] for r in results if r[-1] != "OK"]
if bad:
    raise ValueError(f"Check these tables: {', '.join(bad)}")
print(f"All {len(results)} tables OK")
