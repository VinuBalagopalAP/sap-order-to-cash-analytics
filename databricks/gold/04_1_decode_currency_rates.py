# Databricks notebook source
# MAGIC %md
# MAGIC # 04.1 – Decode and profile SAP exchange rates (Epic 4 / Story 4.1)
# MAGIC Decodes SAP currency tables into `databricks_sdotc.silver.tcurx` and `databricks_sdotc.silver.exchange_rates`,
# MAGIC then profiles all transaction currencies and verifies `BR-07` coverage before building `convert_to_usd()` (4.2).
# MAGIC
# MAGIC Rules applied (`BR-07`):
# MAGIC - `TCURR.GDATU` / `TCURF.GDATU` inverted SAP date (`99999999 - YYYYMMDD`) -> `effective_date` (`DATE`)
# MAGIC - Indirect quotes (`UKURS < 0`) -> `1 / abs(UKURS)`
# MAGIC - As-of `TCURF` ratio join (`FFACT`, `TFACT`), falling back to `TCURR` ratios then `1:1`
# MAGIC - `TCURX` currency decimal adjustment (`10^(2 - CURRDEC)`): makes `JPY` (`CURRDEC = 0`) multiply by `100`
# MAGIC - Keeps BA assumptions configurable (`client = "100"`, `rate_type = "M"`, `target_currency = "USD"`)
# MAGIC
# MAGIC Safe to run again: replaces `silver.tcurx` and `silver.exchange_rates`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings

# COMMAND ----------

from pyspark.sql import functions as F, Window

bronze_delta_schema = "databricks_sdotc.bronze_delta"
silver_schema = "databricks_sdotc.silver"

target_tcurx = f"{silver_schema}.tcurx"
target_rates = f"{silver_schema}.exchange_rates"

# BA assumptions (keep configurable until confirmed in docs/ba_questions.md)
client = "100"
rate_type = "M"
target_currency = "USD"

# Expected 2022-01-01 type M rates to USD from source profiling (used for verification display/checks)
expected_currencies = ["EUR", "CAD", "JPY"]

pipeline_columns = {"_ingest_timestamp", "_pipeline_run_id", "_source_file", "_row_hash"}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 – Clean `tcurx` into Silver
# MAGIC `tcurx` is loaded into `bronze_delta.tcurx` (no `mandt` column, key `currkey`).
# MAGIC Standard 2-decimal currencies (`USD`, `EUR`, `CAD`) are omitted from `TCURX`; `JPY` has `CURRDEC = 0` (`decimal_factor = 100`).

# COMMAND ----------

def decode_sap_inverted_date(col_name):
    """Return SQL expression converting SAP inverted date (99999999 - YYYYMMDD) to DATE."""
    cleaned = f"trim(`{col_name}`)"
    inverted = f"(99999999 - CAST({cleaned} AS INT))"
    yyyymmdd = f"lpad(CAST({inverted} AS STRING), 8, '0')"
    return (
        f"CASE WHEN {cleaned} RLIKE '^[0-9]{{8}}$' "
        f"AND {inverted} BETWEEN 10000101 AND 99991231 "
        f"THEN to_date({yyyymmdd}, 'yyyyMMdd') END"
    )


raw_tcurx = spark.table(f"{bronze_delta_schema}.tcurx")
raw_tcurx = raw_tcurx.toDF(*[c.lower() for c in raw_tcurx.columns])

required_tcurx = ["currkey", "currdec", "operation_flag", "is_deleted", "recordstamp"]
missing_tcurx = [c for c in required_tcurx if c not in raw_tcurx.columns]
if missing_tcurx:
    raise ValueError(f"bronze_delta.tcurx is missing required column(s): {', '.join(missing_tcurx)}")

currdec_num_expr = "try_cast(trim(currdec) AS DECIMAL(18,4))"
currdec_int_expr = (
    f"CASE WHEN coalesce(trim(currdec), '') = '' THEN 0 "
    f"WHEN {currdec_num_expr} IS NOT NULL AND {currdec_num_expr} = CAST({currdec_num_expr} AS INT) "
    f"THEN CAST({currdec_num_expr} AS INT) END"
)

tcurx_checks = raw_tcurx.agg(
    F.count_if(F.expr("coalesce(trim(currkey), '') = ''")).alias("blank_currkey"),
    F.count_if(F.expr("coalesce(trim(recordstamp), '') = ''")).alias("blank_recordstamp"),
    F.count_if(F.expr(f"({currdec_int_expr}) IS NULL")).alias("invalid_currdec"),
).collect()[0]

if any(tcurx_checks[k] > 0 for k in ("blank_currkey", "blank_recordstamp", "invalid_currdec")):
    bad_currdec_df = (
        raw_tcurx
        .where(F.expr(f"({currdec_int_expr}) IS NULL"))
        .groupBy("currdec")
        .agg(F.count("*").alias("row_count"), F.slice(F.collect_set("currkey"), 1, 10).alias("sample_currkeys"))
    )
    bad_currdec_samples = [r.asDict() for r in bad_currdec_df.limit(20).collect()]
    raise ValueError(f"tcurx validation failed: {tcurx_checks.asDict()} | invalid_currdec_samples={bad_currdec_samples}")

tcurx_source_cols = [c for c in raw_tcurx.columns if c not in pipeline_columns]
tcurx_same_row = Window.partitionBy("currkey", "_row_hash").orderBy(F.col("_ingest_timestamp").desc())
tcurx_latest = Window.partitionBy("currkey").orderBy(
    (F.col("_copy") > 1).asc(), F.col("recordstamp_ts").desc(), F.col("_row_hash")
)

silver_tcurx = (
    raw_tcurx
    .withColumn("_row_hash", F.sha2(F.to_json(F.struct(*tcurx_source_cols)), 256))
    .withColumn("currkey", F.upper(F.trim("currkey")))
    .withColumn("currdec", F.expr(currdec_int_expr))
    .withColumn("recordstamp_ts", F.expr("try_cast(recordstamp AS TIMESTAMP)"))
    .withColumn("_ingest_timestamp", F.expr("try_cast(_ingest_timestamp AS TIMESTAMP)"))
    .withColumn("_copy", F.row_number().over(tcurx_same_row))
    .withColumn("_version", F.row_number().over(tcurx_latest))
    .where("_copy = 1 AND _version = 1")
    .where("NOT (upper(trim(operation_flag)) = 'D' OR coalesce(try_cast(is_deleted AS BOOLEAN), false))")
    .withColumn("decimal_factor", F.expr("CAST(POWER(10, 2 - currdec) AS DECIMAL(18,6))"))
    .drop("_row_hash", "_copy", "_version", "recordstamp")
    .withColumnRenamed("recordstamp_ts", "recordstamp")
)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema}")
silver_tcurx.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_tcurx)
print(f"Wrote {silver_tcurx.count()} rows to {target_tcurx}")
display(spark.table(target_tcurx).where("currkey IN ('JPY', 'KRW', 'BHD', 'KWD') OR currdec = 0").orderBy("currkey").limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 – Decode `silver.tcurr` + `silver.tcurf` + `silver.tcurx`

# COMMAND ----------

tcurr = spark.table(f"{silver_schema}.tcurr").where(F.col("mandt") == client)
tcurf = spark.table(f"{silver_schema}.tcurf").where(F.col("mandt") == client)
tcurx = spark.table(target_tcurx).select(
    F.col("currkey").alias("tcurx_currkey"),
    F.col("currdec").alias("tcurx_currdec"),
    F.col("decimal_factor").alias("tcurx_decimal_factor"),
)

tcurr_decoded = (
    tcurr
    .withColumn("kurst", F.upper(F.trim("kurst")))
    .withColumn("fcurr", F.upper(F.trim("fcurr")))
    .withColumn("tcurr", F.upper(F.trim("tcurr")))
    .withColumn("effective_date", F.expr(decode_sap_inverted_date("gdatu")))
    .withColumn("is_indirect_quote", F.col("ukurs") < F.lit(0))
    .withColumn(
        "quoted_rate",
        F.when(F.col("ukurs") > 0, F.col("ukurs").cast("DECIMAL(18,10)"))
         .when(F.col("ukurs") < 0, (F.lit(1.0) / F.abs(F.col("ukurs"))).cast("DECIMAL(18,10)"))
         .otherwise(F.lit(None).cast("DECIMAL(18,10)")),
    )
)

tcurf_decoded = (
    tcurf
    .withColumn("kurst", F.upper(F.trim("kurst")))
    .withColumn("fcurr", F.upper(F.trim("fcurr")))
    .withColumn("tcurr", F.upper(F.trim("tcurr")))
    .withColumn("tcurf_effective_date", F.expr(decode_sap_inverted_date("gdatu")))
    .select(
        F.col("mandt").alias("f_mandt"),
        F.col("kurst").alias("f_kurst"),
        F.col("fcurr").alias("f_fcurr"),
        F.col("tcurr").alias("f_tcurr"),
        F.col("tcurf_effective_date"),
        F.col("ffact").alias("tcurf_ffact"),
        F.col("tfact").alias("tcurf_tfact"),
    )
)

# Stop if any target rate_type/target_currency rows have undecodable dates or zero/null rates
bad_target_rates = (
    tcurr_decoded
    .where((F.col("kurst") == rate_type) & (F.col("tcurr") == target_currency))
    .where(F.col("effective_date").isNull() | F.col("quoted_rate").isNull() | (F.col("quoted_rate") <= 0))
)
bad_count = bad_target_rates.count()
if bad_count:
    bad_rows = [
        r.asDict()
        for r in bad_target_rates.select("mandt", "kurst", "fcurr", "tcurr", "gdatu", "ukurs", "effective_date").limit(10).collect()
    ]
    raise ValueError(f"{bad_count} row(s) in silver.tcurr for {rate_type}->{target_currency} have invalid gdatu or ukurs: {bad_rows}")

# As-of join to TCURF: latest tcurf_effective_date <= tcurr.effective_date per (mandt, kurst, fcurr, tcurr)
tcurf_match_window = Window.partitionBy("mandt", "kurst", "fcurr", "tcurr", "gdatu").orderBy(
    F.col("tcurf_effective_date").desc_nulls_last()
)

joined = (
    tcurr_decoded.alias("r")
    .join(
        tcurf_decoded.alias("f"),
        on=(
            (F.col("r.mandt") == F.col("f.f_mandt"))
            & (F.col("r.kurst") == F.col("f.f_kurst"))
            & (F.col("r.fcurr") == F.col("f.f_fcurr"))
            & (F.col("r.tcurr") == F.col("f.f_tcurr"))
            & (F.col("f.tcurf_effective_date") <= F.col("r.effective_date"))
        ),
        how="left",
    )
    .withColumn("_tcurf_rn", F.row_number().over(tcurf_match_window))
    .where("_tcurf_rn = 1")
    .drop("_tcurf_rn", "f_mandt", "f_kurst", "f_fcurr", "f_tcurr")
)

rate_validity_window = Window.partitionBy("mandt", "kurst", "fcurr", "tcurr").orderBy(F.col("effective_date").asc())

exchange_rates = (
    joined
    .withColumn(
        "ratio_source",
        F.when((F.col("tcurf_ffact") > 0) & (F.col("tcurf_tfact") > 0), F.lit("TCURF"))
         .when((F.col("ffact") > 0) & (F.col("tfact") > 0), F.lit("TCURR"))
         .otherwise(F.lit("DEFAULT_1_1")),
    )
    .withColumn(
        "from_factor",
        F.when((F.col("tcurf_ffact") > 0) & (F.col("tcurf_tfact") > 0), F.col("tcurf_ffact"))
         .when((F.col("ffact") > 0) & (F.col("tfact") > 0), F.col("ffact"))
         .otherwise(F.lit(1).cast("DECIMAL(18,5)")),
    )
    .withColumn(
        "to_factor",
        F.when((F.col("tcurf_ffact") > 0) & (F.col("tcurf_tfact") > 0), F.col("tcurf_tfact"))
         .when((F.col("ffact") > 0) & (F.col("tfact") > 0), F.col("tfact"))
         .otherwise(F.lit(1).cast("DECIMAL(18,5)")),
    )
    .withColumn(
        "effective_rate",
        (F.col("quoted_rate") * (F.col("to_factor") / F.col("from_factor"))).cast("DECIMAL(18,10)"),
    )
    .join(tcurx, F.col("fcurr") == F.col("tcurx_currkey"), "left")
    .withColumn("fcurr_decimals", F.coalesce(F.col("tcurx_currdec"), F.lit(2)))
    .withColumn("amount_multiplier", F.coalesce(F.col("tcurx_decimal_factor"), F.lit(1.0).cast("DECIMAL(18,6)")))
    .withColumn(
        "effective_to_date",
        F.coalesce(
            F.date_sub(F.lead("effective_date").over(rate_validity_window), 1),
            F.to_date(F.lit("9999-12-31")),
        ),
    )
    .select(
        "mandt",
        "kurst",
        "fcurr",
        "tcurr",
        "gdatu",
        "effective_date",
        "effective_to_date",
        F.col("ukurs").alias("raw_ukurs"),
        "is_indirect_quote",
        "quoted_rate",
        "from_factor",
        "to_factor",
        "ratio_source",
        "effective_rate",
        "fcurr_decimals",
        "amount_multiplier",
        "tcurf_effective_date",
        "recordstamp",
    )
)

exchange_rates.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_rates)
print(f"Wrote {exchange_rates.count()} rows to {target_rates}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 – Profile & verify decoded rates (`M` -> `USD`)

# COMMAND ----------

rates_usd = spark.table(target_rates).where((F.col("kurst") == rate_type) & (F.col("tcurr") == target_currency))

print(f"Decoded {rate_type} -> {target_currency} rates:")
display(
    rates_usd.orderBy("fcurr", "effective_date").select(
        "fcurr",
        "tcurr",
        "effective_date",
        "effective_to_date",
        "raw_ukurs",
        "is_indirect_quote",
        "from_factor",
        "to_factor",
        "ratio_source",
        "effective_rate",
        "fcurr_decimals",
        "amount_multiplier",
    )
)

# Check uniqueness of decoded effective_date per (mandt, kurst, fcurr, tcurr)
dup_rates = (
    spark.table(target_rates)
    .where(F.col("effective_date").isNotNull())
    .groupBy("mandt", "kurst", "fcurr", "tcurr", "effective_date")
    .count()
    .where("count > 1")
)
if dup_rates.count() > 0:
    display(dup_rates)
    raise ValueError("Duplicate decoded (mandt, kurst, fcurr, tcurr, effective_date) rows detected in silver.exchange_rates.")

# Check all expected currencies have at least one valid rate
present_currencies = {r["fcurr"] for r in rates_usd.select("fcurr").distinct().collect()}
missing_expected = [c for c in expected_currencies if c not in present_currencies]
if missing_expected:
    raise ValueError(f"Missing expected {rate_type}->{target_currency} rates for: {', '.join(missing_expected)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 – Profile transaction currencies & rate coverage across Silver SD tables

# COMMAND ----------

def load_tx_profile_df(tbl, header_tbl=None, date_expr="erdat"):
    """Load (waerk, tx_date, netwr) from a Silver SD table, falling back to header currency/dates if needed."""
    df = spark.table(f"{silver_schema}.{tbl}")
    has_waerk = "waerk" in df.columns
    if header_tbl is None:
        curr_col = F.upper(F.trim("waerk")) if has_waerk else F.lit(None).cast("STRING")
        return df.select(
            curr_col.alias("waerk"),
            F.expr(date_expr).alias("tx_date"),
            F.col("netwr").alias("netwr"),
        )

    hdr = spark.table(f"{silver_schema}.{header_tbl}")
    joined_tx = df.alias("i").join(hdr.alias("h"), on=["mandt", "vbeln"], how="left")
    curr_col = (
        F.coalesce(F.nullif(F.upper(F.trim("i.waerk")), F.lit("")), F.upper(F.trim("h.waerk")))
        if has_waerk
        else F.upper(F.trim("h.waerk"))
    )
    return joined_tx.select(
        curr_col.alias("waerk"),
        F.expr(date_expr).alias("tx_date"),
        F.col("i.netwr").alias("netwr"),
    )


tx_sources = [
    ("vbak", None, "erdat"),
    ("vbap", "vbak", "COALESCE(i.erdat, h.erdat)"),
    ("likp", None, "COALESCE(wadat_ist, lfdat, erdat)"),
    ("lips", "likp", "COALESCE(h.wadat_ist, h.lfdat, h.erdat, i.erdat)"),
    ("vbrk", None, "fkdat"),
    ("vbrp", "vbrk", "COALESCE(h.fkdat, i.prsdt, i.fbuda, i.erdat)"),
]

coverage_rows = []
for tbl, hdr, date_expr in tx_sources:
    df = load_tx_profile_df(tbl, hdr, date_expr)
    matched = (
        df.alias("tx")
        .join(
            rates_usd.alias("rt"),
            on=(
                (F.col("tx.waerk") == F.col("rt.fcurr"))
                & (F.col("tx.tx_date") >= F.col("rt.effective_date"))
                & (F.col("tx.tx_date") <= F.col("rt.effective_to_date"))
            ),
            how="left",
        )
        .groupBy("tx.waerk")
        .agg(
            F.count("*").alias("row_count"),
            F.count_if(F.col("tx.netwr").isNull()).alias("null_netwr_rows"),
            F.count_if(F.col("tx.tx_date").isNull()).alias("null_tx_date_rows"),
            F.count_if(
                (F.col("tx.waerk") != target_currency)
                & F.col("tx.tx_date").isNotNull()
                & F.col("rt.effective_rate").isNull()
            ).alias("missing_rate_rows"),
            F.min("tx.tx_date").alias("min_tx_date"),
            F.max("tx.tx_date").alias("max_tx_date"),
            F.first("rt.effective_rate", ignorenulls=True).alias("sample_effective_rate"),
            F.first("rt.amount_multiplier", ignorenulls=True).alias("sample_multiplier"),
        )
        .withColumn("table_name", F.lit(tbl))
    )
    coverage_rows.append(matched)

coverage_df = coverage_rows[0]
for c_df in coverage_rows[1:]:
    coverage_df = coverage_df.unionByName(c_df)

display(
    coverage_df.select(
        "table_name",
        "waerk",
        "row_count",
        "null_netwr_rows",
        "null_tx_date_rows",
        "missing_rate_rows",
        "min_tx_date",
        "max_tx_date",
        "sample_effective_rate",
        "sample_multiplier",
    ).orderBy("table_name", "waerk")
)

# Sample USD conversion check on vbap (1 row per currency) to visually verify JPY x 100
vbap_sample = (
    spark.table(f"{silver_schema}.vbap")
    .where(F.col("netwr").isNotNull() & (F.col("netwr") > 0))
    .withColumn("waerk", F.upper(F.trim("waerk")))
    .join(
        rates_usd,
        on=(
            (F.col("waerk") == F.col("fcurr"))
            & (F.col("erdat") >= F.col("effective_date"))
            & (F.col("erdat") <= F.col("effective_to_date"))
        ),
        how="left",
    )
    .withColumn("effective_rate_applied", F.when(F.col("waerk") == target_currency, F.lit(1.0)).otherwise(F.col("effective_rate")))
    .withColumn("multiplier_applied", F.when(F.col("waerk") == target_currency, F.lit(1.0)).otherwise(F.col("amount_multiplier")))
    .withColumn("netwr_usd_preview", (F.col("netwr") * F.col("multiplier_applied") * F.col("effective_rate_applied")).cast("DECIMAL(18,2)"))
)

w_sample = Window.partitionBy("waerk").orderBy("vbeln", "posnr")
display(
    vbap_sample
    .withColumn("_rn", F.row_number().over(w_sample))
    .where("_rn = 1")
    .select("vbeln", "posnr", "erdat", "waerk", "netwr", "multiplier_applied", "effective_rate_applied", "netwr_usd_preview")
    .orderBy("waerk")
)
