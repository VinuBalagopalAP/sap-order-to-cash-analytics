# Databricks notebook source
# MAGIC %md
# MAGIC # 04.3 – Convert Sales Orders, Deliveries & Billing to USD (Epic 4 / Story 4.3)
# MAGIC Applies the reusable `convert_to_usd()` contract from `04_2_currency_conversion_utils`
# MAGIC to all 6 Silver SD transaction tables and publishes business-named USD-enriched tables
# MAGIC in `databricks_sdotc.silver`:
# MAGIC
# MAGIC - `sales_order_headers_usd` (from `vbak`, rate date = `erdat`)
# MAGIC - `sales_order_items_usd` (from `vbap`, rate date = `COALESCE(vbap.erdat, vbak.erdat)`)
# MAGIC - `delivery_headers_usd` (from `likp`, rate date = `COALESCE(wadat_ist, lfdat, erdat)`)
# MAGIC - `delivery_items_usd` (from `lips`, rate date = `COALESCE(likp.wadat_ist, likp.lfdat, likp.erdat, lips.erdat)`)
# MAGIC - `billing_headers_usd` (from `vbrk`, rate date = `fkdat`)
# MAGIC - `billing_items_usd` (from `vbrp`, rate date = `COALESCE(vbrk.fkdat, vbrp.prsdt, vbrp.fbuda, vbrp.erdat)`)
# MAGIC
# MAGIC Guardrails:
# MAGIC - Preserves all original rows, amounts, currencies, and SAP document signs (Epic 6 handles signs/filtering)
# MAGIC - Leaves `NULL` amounts (e.g. `lips.netwr` blanks) as `NULL`
# MAGIC - Never defaults missing rates to `1`; logs any missing rate/currency/date to `quality.dq_exceptions`
# MAGIC - Reconciles row counts and `sum(netwr)` 100% before/after conversion

# COMMAND ----------

# MAGIC %run ./04_2_currency_conversion_utils $run_tests="false"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings & Helper

# COMMAND ----------

from pyspark.sql import functions as F

silver_schema = "databricks_sdotc.silver"
client = "100"
rate_type = "M"
target_currency = "USD"


def convert_secondary_amounts(df, extra_cols):
    """Convert additional monetary columns on the same row using the already-resolved rate and multiplier."""
    for col_name in extra_cols:
        if col_name not in df.columns:
            continue
        df = df.withColumn(
            f"{col_name}_usd",
            F.when(F.col(col_name).isNull(), F.lit(None).cast("DECIMAL(18,2)"))
             .when(
                 F.col("exchange_rate_used").isNotNull() & F.col("decimal_multiplier_used").isNotNull(),
                 (F.col(col_name) * F.col("decimal_multiplier_used") * F.col("exchange_rate_used")).cast("DECIMAL(18,2)"),
             )
             .otherwise(F.lit(None).cast("DECIMAL(18,2)")),
        )
    return df


def prepare_header_df(tbl, date_expr):
    """Prepare a header Silver table with standardized `conversion_currency` and `conversion_date`."""
    df = spark.table(f"{silver_schema}.{tbl}").where(F.col("mandt") == client)
    curr_expr = F.upper(F.trim("waerk")) if "waerk" in df.columns else F.lit(None).cast("STRING")
    return (
        df
        .withColumn("conversion_currency", curr_expr)
        .withColumn("conversion_date", F.expr(date_expr).cast("DATE"))
    )


def prepare_item_df(item_tbl, hdr_tbl, date_expr):
    """Prepare an item Silver table inheriting currency/date from header when missing on the item."""
    item_df = spark.table(f"{silver_schema}.{item_tbl}").where(F.col("mandt") == client)
    hdr_df = spark.table(f"{silver_schema}.{hdr_tbl}").where(F.col("mandt") == client)

    # Select only header columns needed for fallback to avoid duplicate column collisions
    hdr_cols = ["mandt", "vbeln"]
    for c in ["waerk", "erdat", "wadat_ist", "lfdat", "fkdat"]:
        if c in hdr_df.columns:
            hdr_cols.append(c)

    hdr_aliased = hdr_df.select(*[
        F.col(c) if c in ("mandt", "vbeln") else F.col(c).alias(f"_hdr_{c}")
        for c in hdr_cols
    ])

    joined = item_df.join(hdr_aliased, on=["mandt", "vbeln"], how="left")
    has_item_waerk = "waerk" in item_df.columns
    has_hdr_waerk = "_hdr_waerk" in joined.columns

    if has_item_waerk and has_hdr_waerk:
        curr_expr = F.coalesce(F.nullif(F.upper(F.trim("waerk")), F.lit("")), F.upper(F.trim("_hdr_waerk")))
    elif has_item_waerk:
        curr_expr = F.upper(F.trim("waerk"))
    elif has_hdr_waerk:
        curr_expr = F.upper(F.trim("_hdr_waerk"))
    else:
        curr_expr = F.lit(None).cast("STRING")

    prepared = (
        joined
        .withColumn("conversion_currency", curr_expr)
        .withColumn("conversion_date", F.expr(date_expr).cast("DATE"))
    )
    drop_cols = [c for c in prepared.columns if c.startswith("_hdr_")]
    return prepared.drop(*drop_cols)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Convert All 6 SD Tables to USD

# COMMAND ----------

rates_df = spark.table(f"{silver_schema}.exchange_rates")

conversion_specs = [
    {
        "source_tbl": "vbak",
        "target_tbl": "sales_order_headers_usd",
        "key_cols": ["mandt", "vbeln"],
        "prepare": lambda: prepare_header_df("vbak", "erdat"),
        "extra_amounts": ["amtbl"],
    },
    {
        "source_tbl": "vbap",
        "target_tbl": "sales_order_items_usd",
        "key_cols": ["mandt", "vbeln", "posnr"],
        "prepare": lambda: prepare_item_df("vbap", "vbak", "COALESCE(erdat, _hdr_erdat)"),
        "extra_amounts": ["netpr", "mwsbp", "wavwr"],
    },
    {
        "source_tbl": "likp",
        "target_tbl": "delivery_headers_usd",
        "key_cols": ["mandt", "vbeln"],
        "prepare": lambda: prepare_header_df("likp", "COALESCE(wadat_ist, lfdat, erdat)"),
        "extra_amounts": ["amtbl"],
    },
    {
        "source_tbl": "lips",
        "target_tbl": "delivery_items_usd",
        "key_cols": ["mandt", "vbeln", "posnr"],
        "prepare": lambda: prepare_item_df("lips", "likp", "COALESCE(_hdr_wadat_ist, _hdr_lfdat, _hdr_erdat, erdat)"),
        "extra_amounts": ["netpr", "wavwr"],
    },
    {
        "source_tbl": "vbrk",
        "target_tbl": "billing_headers_usd",
        "key_cols": ["mandt", "vbeln"],
        "prepare": lambda: prepare_header_df("vbrk", "fkdat"),
        "extra_amounts": ["mwsbk"],
    },
    {
        "source_tbl": "vbrp",
        "target_tbl": "billing_items_usd",
        "key_cols": ["mandt", "vbeln", "posnr"],
        "prepare": lambda: prepare_item_df("vbrp", "vbrk", "COALESCE(_hdr_fkdat, prsdt, fbuda, erdat)"),
        "extra_amounts": ["mwsbp", "brtwr", "wavwr"],
    },
]

reconciliation_rows = []
for spec in conversion_specs:
    src_name = f"{silver_schema}.{spec['source_tbl']}"
    tgt_name = f"{silver_schema}.{spec['target_tbl']}"

    prepared_df = spec["prepare"]()
    converted_df = convert_to_usd(
        prepared_df,
        amount_col="netwr",
        currency_col="conversion_currency",
        date_col="conversion_date",
        key_cols=spec["key_cols"],
        source_table=src_name,
        client=client,
        rate_type=rate_type,
        target_currency=target_currency,
        rates_df=rates_df,
        log_exceptions=True,
    )
    converted_df = convert_secondary_amounts(converted_df, spec["extra_amounts"])
    converted_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt_name)

    src_stats = spark.table(src_name).where(F.col("mandt") == client).agg(
        F.count("*").alias("src_rows"),
        F.coalesce(F.sum("netwr"), F.lit(0)).cast("DECIMAL(18,2)").alias("src_sum_netwr"),
    ).collect()[0]

    tgt_stats = spark.table(tgt_name).agg(
        F.count("*").alias("tgt_rows"),
        F.coalesce(F.sum("netwr"), F.lit(0)).cast("DECIMAL(18,2)").alias("tgt_sum_netwr"),
        F.coalesce(F.sum("netwr_usd"), F.lit(0)).cast("DECIMAL(18,2)").alias("tgt_sum_netwr_usd"),
        F.count_if(F.col("conversion_status") == "CONVERTED").alias("converted_rows"),
        F.count_if(F.col("conversion_status") == "USD_IDENTITY").alias("usd_identity_rows"),
        F.count_if(F.col("conversion_status") == "NULL_AMOUNT").alias("null_amount_rows"),
        F.count_if(F.col("conversion_status") == "MISSING_RATE").alias("missing_rate_rows"),
        F.count_if(F.col("conversion_status") == "MISSING_CURRENCY_OR_DATE").alias("missing_meta_rows"),
    ).collect()[0]

    status = "OK"
    if src_stats["src_rows"] != tgt_stats["tgt_rows"] or src_stats["src_sum_netwr"] != tgt_stats["tgt_sum_netwr"]:
        status = "MISMATCH"

    reconciliation_rows.append((
        spec["source_tbl"],
        spec["target_tbl"],
        src_stats["src_rows"],
        tgt_stats["tgt_rows"],
        str(src_stats["src_sum_netwr"]),
        str(tgt_stats["tgt_sum_netwr"]),
        str(tgt_stats["tgt_sum_netwr_usd"]),
        tgt_stats["converted_rows"],
        tgt_stats["usd_identity_rows"],
        tgt_stats["null_amount_rows"],
        tgt_stats["missing_rate_rows"],
        tgt_stats["missing_meta_rows"],
        status,
    ))
    print(f"{spec['target_tbl']}: {tgt_stats['tgt_rows']} rows ({status})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconciliation, Sample Verification & DQ Exceptions Check

# COMMAND ----------

recon_schema = """
    source_table string, target_table string, source_rows long, target_rows long,
    source_sum_netwr string, target_sum_netwr string, total_netwr_usd string,
    converted_rows long, usd_identity_rows long, null_amount_rows long,
    missing_rate_rows long, missing_meta_rows long, reconciliation_status string
"""
recon_df = spark.createDataFrame(reconciliation_rows, recon_schema)
display(recon_df)

bad_recon = [r[0] for r in reconciliation_rows if r[-1] != "OK"]
if bad_recon:
    raise ValueError(f"Reconciliation mismatch on: {', '.join(bad_recon)}")

# Show currency breakdown on Sales Order Items (sales_order_items_usd) for CAD/EUR/JPY/USD audit
display(
    spark.table(f"{silver_schema}.sales_order_items_usd")
    .groupBy("conversion_currency", "decimal_multiplier_used", "exchange_rate_used", "rate_effective_date", "conversion_status")
    .agg(
        F.count("*").alias("line_count"),
        F.sum("netwr").cast("DECIMAL(18,2)").alias("sum_original_netwr"),
        F.sum("netwr_usd").cast("DECIMAL(18,2)").alias("sum_netwr_usd"),
    )
    .orderBy("conversion_currency")
)

# Check any currency exceptions logged during Story 4.3
dq_currency = (
    spark.table(dq_exceptions_table)
    .where(F.col("layer") == "CURRENCY")
)
dq_count = dq_currency.count()
print(f"Currency DQ exceptions logged in {dq_exceptions_table}: {dq_count}")
if dq_count > 0:
    display(dq_currency.groupBy("source_table", "rule_name").count())
