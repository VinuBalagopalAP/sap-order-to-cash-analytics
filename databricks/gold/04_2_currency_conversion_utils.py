# Databricks notebook source
# MAGIC %md
# MAGIC # 04.2 – Reusable USD Currency Conversion & DQ Logging (Epic 4 / Story 4.2)
# MAGIC Provides the shared `convert_to_usd()` function and `databricks_sdotc.quality.dq_exceptions`
# MAGIC logging contract used across Story 4.3 and Epics 5–8.
# MAGIC
# MAGIC Rules (`BR-07`):
# MAGIC - Looks up `databricks_sdotc.silver.exchange_rates` (`kurst = 'M'`, `tcurr = 'USD'`) on `effective_date <= tx_date <= effective_to_date`
# MAGIC - Applies `amount_multiplier` (`JPY = 100`, others `1`) and `effective_rate` (`USD` short-circuits to `1.0`)
# MAGIC - Keeps original amount, currency, rate, rate date, multiplier, and USD amount
# MAGIC - **Never defaults a missing rate to `1`**: leaves `<amount_col>_usd` as `NULL` and logs to `quality.dq_exceptions`
# MAGIC
# MAGIC Safe to run again or import via `%run ./04_2_currency_conversion_utils $run_tests="false"`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings & Shared `dq_exceptions` Contract

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("run_tests", "true")
run_tests = dbutils.widgets.get("run_tests").strip().lower() == "true"

silver_schema = "databricks_sdotc.silver"
quality_schema = "databricks_sdotc.quality"

rates_table = f"{silver_schema}.exchange_rates"
dq_exceptions_table = f"{quality_schema}.dq_exceptions"

# BA assumptions (must match 04_1_decode_currency_rates)
default_client = "100"
default_rate_type = "M"
default_target_currency = "USD"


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


# COMMAND ----------

# MAGIC %md
# MAGIC ## Reusable `convert_to_usd()` Function

# COMMAND ----------

def convert_to_usd(
    df,
    amount_col,
    currency_col,
    date_col,
    key_cols,
    source_table,
    usd_col=None,
    audit_prefix="",
    client=default_client,
    rate_type=default_rate_type,
    target_currency=default_target_currency,
    rates_df=None,
    log_exceptions=True,
    pipeline_run_id=None,
):
    """
    Convert a monetary column on `df` to USD using as-of rates in `silver.exchange_rates`.

    Preserves all original columns and adds:
      - `<amount_col>_usd` (or `usd_col`): DECIMAL(18,2), NULL when source amount is NULL or rate is missing
      - `<audit_prefix>exchange_rate_used`: DECIMAL(18,10)
      - `<audit_prefix>rate_effective_date`: DATE
      - `<audit_prefix>decimal_multiplier_used`: DECIMAL(18,6)
      - `<audit_prefix>conversion_status`: 'USD_IDENTITY' | 'CONVERTED' | 'NULL_AMOUNT' | 'MISSING_RATE' | 'MISSING_CURRENCY_OR_DATE'

    Missing exchange rates are NEVER defaulted to 1; they are logged to `quality.dq_exceptions`.
    """
    out_usd_col = usd_col or f"{amount_col}_usd"
    col_rate = f"{audit_prefix}exchange_rate_used"
    col_rate_date = f"{audit_prefix}rate_effective_date"
    col_mult = f"{audit_prefix}decimal_multiplier_used"
    col_status = f"{audit_prefix}conversion_status"

    if rates_df is None:
        rates_df = spark.table(rates_table)

    active_rates = (
        rates_df
        .where(
            (F.col("mandt") == client)
            & (F.col("kurst") == rate_type)
            & (F.col("tcurr") == target_currency)
            & F.col("effective_date").isNotNull()
            & (F.col("effective_rate") > 0)
        )
        .select(
            F.col("fcurr").alias("_rt_fcurr"),
            F.col("effective_date").alias("_rt_eff_from"),
            F.col("effective_to_date").alias("_rt_eff_to"),
            F.col("effective_rate").alias("_rt_rate"),
            F.col("amount_multiplier").alias("_rt_mult"),
        )
    )

    work = (
        df
        .withColumn("_conv_curr", F.upper(F.trim(F.col(currency_col))))
        .withColumn("_conv_date", F.col(date_col).cast("DATE"))
        .withColumn("_conv_amt", F.col(amount_col))
    )

    joined = work.join(
        F.broadcast(active_rates),
        on=(
            (F.col("_conv_curr") != F.lit(target_currency))
            & (F.col("_conv_curr") == F.col("_rt_fcurr"))
            & (F.col("_conv_date") >= F.col("_rt_eff_from"))
            & (F.col("_conv_date") <= F.col("_rt_eff_to"))
        ),
        how="left",
    )

    is_usd = F.col("_conv_curr") == F.lit(target_currency)
    missing_curr_or_date = (
        F.col("_conv_curr").isNull()
        | (F.col("_conv_curr") == F.lit(""))
        | F.col("_conv_date").isNull()
    )
    has_rate = F.col("_rt_rate").isNotNull()

    result = (
        joined
        .withColumn(
            col_rate,
            F.when(is_usd, F.lit(1.0).cast("DECIMAL(18,10)"))
             .when(has_rate, F.col("_rt_rate").cast("DECIMAL(18,10)"))
             .otherwise(F.lit(None).cast("DECIMAL(18,10)")),
        )
        .withColumn(
            col_mult,
            F.when(is_usd, F.lit(1.0).cast("DECIMAL(18,6)"))
             .when(has_rate, F.col("_rt_mult").cast("DECIMAL(18,6)"))
             .otherwise(F.lit(None).cast("DECIMAL(18,6)")),
        )
        .withColumn(
            col_rate_date,
            F.when(is_usd, F.col("_conv_date"))
             .when(has_rate, F.col("_rt_eff_from"))
             .otherwise(F.lit(None).cast("DATE")),
        )
        .withColumn(
            out_usd_col,
            F.when(F.col("_conv_amt").isNull(), F.lit(None).cast("DECIMAL(18,2)"))
             .when(is_usd, F.col("_conv_amt").cast("DECIMAL(18,2)"))
             .when(has_rate, (F.col("_conv_amt") * F.col("_rt_mult") * F.col("_rt_rate")).cast("DECIMAL(18,2)"))
             .otherwise(F.lit(None).cast("DECIMAL(18,2)")),
        )
        .withColumn(
            col_status,
            F.when(is_usd & F.col("_conv_amt").isNotNull(), F.lit("USD_IDENTITY"))
             .when((~is_usd) & missing_curr_or_date & F.col("_conv_amt").isNotNull(), F.lit("MISSING_CURRENCY_OR_DATE"))
             .when((~is_usd) & (~missing_curr_or_date) & (~has_rate), F.lit("MISSING_RATE"))
             .when(F.col("_conv_amt").isNull(), F.lit("NULL_AMOUNT"))
             .otherwise(F.lit("CONVERTED")),
        )
    )

    if log_exceptions:
        key_expr = F.concat_ws("|", *[F.coalesce(F.col(k).cast("STRING"), F.lit("")) for k in key_cols])

        missing_rate_df = (
            result
            .where(F.col(col_status) == "MISSING_RATE")
            .select(
                key_expr.alias("business_key"),
                F.lit(currency_col).alias("column_name"),
                F.concat_ws("|", F.col("_conv_curr"), F.col("_conv_date").cast("STRING")).alias("actual_value"),
                F.concat(
                    F.lit(f"No {rate_type} rate to {target_currency} on or before "),
                    F.col("_conv_date").cast("STRING"),
                    F.lit(" for currency "),
                    F.col("_conv_curr"),
                    F.lit(f" (amount_col={amount_col})"),
                ).alias("details"),
            )
        )
        log_dq_exceptions(
            missing_rate_df,
            layer="CURRENCY",
            source_table=source_table,
            rule_name="MISSING_EXCHANGE_RATE",
            severity="ERROR",
            pipeline_run_id=pipeline_run_id,
        )

        missing_meta_df = (
            result
            .where(F.col(col_status) == "MISSING_CURRENCY_OR_DATE")
            .select(
                key_expr.alias("business_key"),
                F.lit(f"{currency_col},{date_col}").alias("column_name"),
                F.concat_ws("|", F.coalesce(F.col("_conv_curr"), F.lit("NULL")), F.coalesce(F.col("_conv_date").cast("STRING"), F.lit("NULL"))).alias("actual_value"),
                F.lit(f"Cannot convert non-null {amount_col}: missing currency or transaction date").alias("details"),
            )
        )
        log_dq_exceptions(
            missing_meta_df,
            layer="CURRENCY",
            source_table=source_table,
            rule_name="MISSING_CURRENCY_OR_DATE",
            severity="ERROR",
            pipeline_run_id=pipeline_run_id,
        )

    return result.drop("_conv_curr", "_conv_date", "_conv_amt", "_rt_fcurr", "_rt_eff_from", "_rt_eff_to", "_rt_rate", "_rt_mult")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification Tests (`CAD`, `EUR`, `JPY`, `USD`, `NULL` Amount, and Missing Rate)
# MAGIC Runs when `run_tests = true`. Cleans up synthetic test rows from `quality.dq_exceptions` after asserting.

# COMMAND ----------

if run_tests:
    from decimal import Decimal

    ensure_dq_exceptions_table()

    test_rows = [
        ("100", "TEST_USD", "000010", "USD", "2022-02-01", Decimal("100.00")),
        ("100", "TEST_EUR", "000010", "EUR", "2022-02-01", Decimal("100.00")),
        ("100", "TEST_CAD", "000010", "CAD", "2022-02-01", Decimal("100.00")),
        ("100", "TEST_JPY", "000010", "JPY", "2022-02-01", Decimal("10.00")),   # raw 10.00 * 100 = 1,000 JPY
        ("100", "TEST_CAD_OLD", "000010", "CAD", "2010-06-01", Decimal("100.00")),  # tests pre-2022 indirect quote
        ("100", "TEST_NULL", "000010", "EUR", "2022-02-01", None),
        ("100", "TEST_MISS", "000010", "XXX", "2022-02-01", Decimal("500.00")),  # must NOT default to 1
    ]
    test_df = (
        spark.createDataFrame(test_rows, "mandt string, vbeln string, posnr string, waerk string, tx_date string, netwr decimal(18,2)")
        .withColumn("tx_date", F.to_date("tx_date"))
    )

    test_source = "_test_04_2_convert_to_usd"
    converted = convert_to_usd(
        test_df,
        amount_col="netwr",
        currency_col="waerk",
        date_col="tx_date",
        key_cols=["mandt", "vbeln", "posnr"],
        source_table=test_source,
        log_exceptions=True,
        pipeline_run_id="test_04_2",
    )

    display(
        converted.select(
            "vbeln", "waerk", "tx_date", "netwr",
            "decimal_multiplier_used", "exchange_rate_used", "rate_effective_date",
            "netwr_usd", "conversion_status"
        ).orderBy("vbeln")
    )

    results = {r["vbeln"]: r.asDict() for r in converted.collect()}

    # Assertions
    assert results["TEST_USD"]["netwr_usd"] == Decimal("100.00"), results["TEST_USD"]
    assert results["TEST_USD"]["conversion_status"] == "USD_IDENTITY"

    assert results["TEST_EUR"]["conversion_status"] == "CONVERTED"
    assert results["TEST_EUR"]["netwr_usd"] > Decimal("100.00"), results["TEST_EUR"]

    assert results["TEST_CAD"]["conversion_status"] == "CONVERTED"
    assert results["TEST_CAD"]["netwr_usd"] < Decimal("100.00"), results["TEST_CAD"]

    assert results["TEST_JPY"]["conversion_status"] == "CONVERTED"
    assert results["TEST_JPY"]["decimal_multiplier_used"] == Decimal("100.000000"), results["TEST_JPY"]
    assert results["TEST_JPY"]["netwr_usd"] > Decimal("5.00"), results["TEST_JPY"]  # ~8.41, not 0.08

    assert results["TEST_CAD_OLD"]["conversion_status"] == "CONVERTED"
    assert results["TEST_CAD_OLD"]["rate_effective_date"] < results["TEST_CAD"]["rate_effective_date"]

    assert results["TEST_NULL"]["netwr_usd"] is None
    assert results["TEST_NULL"]["conversion_status"] == "NULL_AMOUNT"

    assert results["TEST_MISS"]["netwr_usd"] is None, "Missing rate must NEVER default to 1"
    assert results["TEST_MISS"]["exchange_rate_used"] is None
    assert results["TEST_MISS"]["conversion_status"] == "MISSING_RATE"

    logged_count = (
        spark.table(dq_exceptions_table)
        .where((F.col("source_table") == test_source) & (F.col("rule_name") == "MISSING_EXCHANGE_RATE"))
        .count()
    )
    assert logged_count == 1, f"Expected 1 logged missing-rate exception, got {logged_count}"

    # Clean up synthetic test rows so quality.dq_exceptions stays clean for real data
    spark.sql(f"DELETE FROM {dq_exceptions_table} WHERE source_table = '{test_source}'")
    print("Story 4.2 verification PASSED (all assertions green, test exception cleaned up).")
