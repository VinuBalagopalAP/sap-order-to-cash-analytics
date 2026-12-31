# Notebooks

These files are copies; the notebooks run in Databricks. Catalog `databricks_sdotc`.

| Notebook | Reads | Writes | Input |
|---|---|---|---|
| [`bronze/00_bronze_tables`](bronze/00_bronze_tables.py) | Parquet in `bronze` container | `bronze` schema | `tables` parameter |
| [`bronze/00b_bronze_incremental`](bronze/00b_bronze_incremental.py) | `bronze` | `bronze_delta`, `load_log` | `tables` parameter |
| [`silver/01_silver_vbak`](silver/01_silver_vbak.py) | `bronze_delta.vbak` | `silver.vbak` and logs | Client set in the notebook |
| [`silver/02_silver_tables`](silver/02_silver_tables.py) | `bronze_delta` | 11 `silver` tables and logs | Table settings in the notebook |
| [`gold/04_1_decode_currency_rates`](gold/04_1_decode_currency_rates.py) | `bronze_delta.tcurx`, `silver.tcurr`, `silver.tcurf` | `silver.tcurx`, `silver.exchange_rates` | Rate type (`M`) and target (`USD`) in notebook |
| [`gold/04_2_currency_conversion_utils`](gold/04_2_currency_conversion_utils.py) | `silver.exchange_rates` | `quality.dq_exceptions` (plus reusable `convert_to_usd()`) | `run_tests` widget (`true`/`false`) |
| [`gold/04_3_convert_sd_amounts_usd`](gold/04_3_convert_sd_amounts_usd.py) | `silver` SD tables & `exchange_rates` | 6 business-named `*_usd` tables in `silver`, `quality.dq_exceptions` | Client (`100`) and rate type (`M`) in notebook |
| [`quality/00_dq_exceptions`](quality/00_dq_exceptions.py) | — | `quality.dq_exceptions` | Shared DQ exception table setup and logger |

`tables` is a JSON list of control table rows:

```json
[{"table_name": "vbak", "bronze_folder": "sap/vbak", "load_type": "FULL"}]
```

The 28 Dec 2026 versions of the two Bronze notebooks are run by ADF through the Databricks job `job_bronze_load` (19 of 19 tables succeeded that day). Do not run them by hand: they stop without the table list. See the [build log](../docs/setup/databricks_setup.md#adf-connection).
