# Databricks setup and build log

Connects Databricks to the Bronze files, adds safe reruns and incremental loads, builds the Silver layer and converts amounts to USD. Work done on 27, 28 and 31 Dec 2026; covers parts of Epics 1 to 4 in [`jira_epics.txt`](../requirements/jira_epics.txt).

> **Changed 28 Dec 2026:** `00_bronze_tables` and `00b_bronze_incremental` now take their table list from a `tables` parameter, and `00_bronze_tables` no longer compares fixed row counts. ADF passes the list and runs both notebooks since the same day; see [ADF connection](#adf-connection).

## Status

| Part | Status | Evidence |
|---|---|---|
| Ingestion to Bronze (ADF, built by a colleague) | Checked, 19 tables loaded | [Section 1](#1-ingestion-check) |
| Databricks connected to storage | Done | [Section 2](#2-connect-databricks-to-the-storage) |
| Bronze tables registered | Done, all 19 row counts match | [Section 3](#3-bronze-tables) |
| Silver `vbak` | Done for client 100, 7,554 rows as expected | [Section 5](#5-silver-vbak) |
| Silver for the other 11 BRD tables | Done for client 100, all counts match | [Section 6](#6-silver-the-other-11-tables) |
| Failed runs logged in ADF | Done, tested and published | [Section 7](#7-safe-reruns-and-incremental-loads-jira-23) |
| Incremental load into `bronze_delta` | Run twice in Databricks, 19 of 19 succeeded; the second run added 0 rows to the 15 incremental tables | [Section 7](#incremental-load) |
| Bronze notebooks with the `tables` parameter | Run from ADF, 19 of 19 succeeded; published | [Section 7](#adf-connection) |
| Silver reading from `bronze_delta` | Done, all 12 tables match in Databricks | [Section 7](#incremental-load) |
| Currency conversion to USD | Done for client 100, 6 tables reconciled, 0 exceptions | [Section 8](#8-currency-conversion-epic-4) |
| Gold dimensions and facts, Azure SQL serving, Power BI | Not started | |

**Run order:** ADF `pl_ingest_sap_bronze` (which also runs `00_bronze_tables` and `00b_bronze_incremental`), then `01_silver_vbak`, `02_silver_tables`, `04_1_decode_currency_rates` and `04_3_convert_sd_amounts_usd` by hand. `04_3` loads `04_2_currency_conversion_utils` itself. `00_bronze_tables` only matters when a table is added, but is safe to run every time.

**Awaiting the BA:** Silver keeps SAP client 100 only, which is our proposal. See [the client filter](#client-filter).

## Resources

Resource group `rg-SDOTC`.

| Resource | Name | Region |
|---|---|---|
| Storage (ADLS Gen2) | `stgsdotc` | Central India |
| Data Factory | `adf-sdotc` | East US |
| Azure SQL server / database | `sql-sdotc` / `sqldb-sdotc` | Central India |
| Databricks workspace | `databricks-sdotc` | Central India |
| Access connector | `ac-sdotc` | Central India |

![](../screenshots/databricks/06-resource-group-with-ac-sdotc.png)

| Databricks object | Name |
|---|---|
| Storage credential | `cred_sdotc` (uses `ac-sdotc`) |
| External location | `ext_bronze` = `abfss://bronze@stgsdotc.dfs.core.windows.net/` |
| Schemas | `databricks_sdotc.bronze`; `databricks_sdotc.bronze_delta` is created by `00b_bronze_incremental`; `databricks_sdotc.silver` by the Silver notebooks |
| Notebooks | `00_bronze_tables`, `00b_bronze_incremental`, `01_silver_vbak`, `02_silver_tables` (copies in [`databricks/`](../../databricks/)) |
| Job | `job_bronze_load`, started by ADF |
| Network policy | `sdotc-policy`, managed in the account console |

Leave the default `databricks_sdotc` credential and external location alone; the workspace uses them for its own storage.

## 1. Ingestion check

Pipeline `pl_ingest_sap_bronze` reads the active tables from `ctl.ingestion_config`, copies each landing CSV to Parquet under `bronze/sap/<table>/`, then writes a row to `ctl.ingestion_log`.

- Connection tests for `ls_adls` and `ls_azuresql` passed.
- `ctl.ingestion_config` has 21 tables, 19 active. `knvv` and `mvke` are inactive; neither file is in the extract (see [data_check.md](../data_check.md)).
- The 19 are the 12 available BRD tables plus `tcurx`, `tvko`, `tvkot`, `tvtw`, `tvtwt`, `t023t` and `t134t`.
- All 19 loaded tables match their expected row counts: 1,118,097 rows in total.
- `bronze/sap/vbak/` holds one file, so a re-run replaced it rather than adding a copy. The other folders were not opened, but their counts match.

| Run (24 Dec; later runs are in Section 7) | Tables logged |
|---|---|
| 1, 23:03 | 15 of 19 (`vbap`, `lips`, `vbrp`, `makt` missing, cause not confirmed) |
| 2, 23:09 | 19 of 19 |
| 3, 23:30 | 19 of 19 |

These checks were made from the portal and query output. No screenshots of them were saved, and the ADF Monitor page was not viewed.

The pipeline as built, before the change in Section 7: the canvas, then the copy source, the three added columns and the sink. ![](../screenshots/databricks/35-adf-pipeline-canvas.png) ![](../screenshots/databricks/36-adf-copy-source.png) ![](../screenshots/databricks/37-adf-copy-added-columns.png) ![](../screenshots/databricks/38-adf-copy-sink.png)

**Gaps found**
- `business_keys` in the control table left out `mandt`, which must be part of every key except for `tcurx`, which has no client. Fixed on 28 Dec 2026: 20 rows updated in `ctl.ingestion_config`. The original setup script in Azure recreates the table without this fix; if it is ever run, run [this script](../../sql/schema/ctl_add_mandt_to_business_keys.sql) again after it.
- Only successful loads were logged. Fixed on 27 Dec 2026, see [Section 7](#7-safe-reruns-and-incremental-loads-jira-23).
- Every table was a full load. Incremental loading was added on 27 Dec 2026, see [Section 7](#incremental-load).

## 2. Connect Databricks to the storage

### a. Access connector

The connector is the identity Databricks uses to reach the storage, so no keys are stored in notebooks.

1. In `rg-SDOTC`, create **Access Connector for Azure Databricks**. ![](../screenshots/databricks/01-access-connector-marketplace.png)
2. Name `ac-sdotc`, region Central India. ![](../screenshots/databricks/02-access-connector-basics.png)
3. The first review page showed identity type **None**, and it was deployed that way. ![](../screenshots/databricks/03-first-review-identity-none.png) ![](../screenshots/databricks/04-first-deployment-complete.png)
4. The form was submitted again with the same name and **System assigned** on. This updated the same connector. ![](../screenshots/databricks/05-second-attempt-basics.png)
5. `ac-sdotc` shows state **Succeeded**. Its **Resource ID** is needed in step c. ![](../screenshots/databricks/07-ac-sdotc-overview.png)

### b. Storage role

1. On **`stgsdotc`** (not on `ac-sdotc`), open **Access Control (IAM)**, **Add role assignment**, and pick **Storage Blob Data Contributor**. ![](../screenshots/databricks/08-role-storage-blob-data-contributor.png)
2. Assign access to **Managed identity** and select `ac-sdotc`. ![](../screenshots/databricks/09-role-select-managed-identity.png) ![](../screenshots/databricks/10-role-member-added.png)
3. Check the role, scope and member, then **Review + assign**. ![](../screenshots/databricks/11-role-review-and-assign.png)
4. The role is saved for `ac-sdotc`. `adf-sdotc` has the same role. ![](../screenshots/databricks/15-role-assignments-saved.png)

### c. Storage credential

**Catalog, External data, Credentials, Create credential**: type **Azure Managed Identity**, name `cred_sdotc`, and the connector's Resource ID. ![](../screenshots/databricks/13-create-credential.png) ![](../screenshots/databricks/14-credential-created.png)

### d. External location

1. Only the workspace default existed before. ![](../screenshots/databricks/12-external-data-before.png)
2. Create `ext_bronze` with the Bronze URL and `cred_sdotc`. ![](../screenshots/databricks/16-external-location-form.png)
3. The connection test passed for read, list, write, delete, path exists and hierarchical namespace. The two **file events** checks failed. They are optional and need extra Azure roles, so **Force create** was used.
4. `ext_bronze` was created. ![](../screenshots/databricks/17-external-location-created.png)

### e. Test

`vbak` returns 39,910 rows, the expected count. ![](../screenshots/databricks/18-first-read-vbak-39910.png)

Values look right, and `vbeln` keeps its leading zeros. ![](../screenshots/databricks/19-vbak-sample-rows.png)

All 19 tables match. ![](../screenshots/databricks/20-all-19-counts-ok.png)

## 3. Bronze tables

[`00_bronze_tables`](../../databricks/bronze/00_bronze_tables.py) registers the 19 folders as external tables in `databricks_sdotc.bronze`, then compares row counts. It does not copy or change the files. All 19 came back OK. After ADF replaced the files on 27 Dec 2026, `vbak` showed the new run ID and all 39,910 rows, so new files are picked up. ![](../screenshots/databricks/41-bronze-vbak-new-run-id.png)

The last cell in this screenshot (`DESCRIBE TABLE`) was a temporary check and is not in the saved copy. ![](../screenshots/databricks/25-bronze-notebook-describe-vbak.png)

## 4. What `vbak` contains

All 159 columns are text, including dates and amounts. The last six are `operation_flag`, `is_deleted`, `recordstamp` and three columns added by the pipeline. ![](../screenshots/databricks/23-vbak-columns.png)

| Client | Rows | Unique orders | Orders after removing deletes |
|---|---|---|---|
| 050 | 8,425 | 7,541 | 7,541 |
| **100** (proposed) | **7,554** | **7,554** | **7,554** |
| 200 | 2,928 | 2,928 | 2,928 |
| 250 | 60 | 60 | 60 |
| 800 | 20,943 | 17,608 | 17,527 |
| **All** | **39,910** | **35,691** | **35,610** |

The last column was calculated from `data/brd_tables/vbak.csv`. ![](../screenshots/databricks/21-vbak-rows-by-client.png)

- **Repeated orders:** 4,219 orders appear exactly twice, always with different `recordstamp` values (3,335 in client 800, 884 in client 050). ![](../screenshots/databricks/22-vbak-repeated-orders.png)
- **Deleted orders:** for 81 orders, all in client 800, the latest version is a delete. ![](../screenshots/databricks/24-vbak-delete-flags.png)

**Cleaning rule:** keep the latest `recordstamp` per `mandt` + `vbeln`, then drop the order if that version is deleted. Dropping deletes first would bring back an older version of a deleted order.

## 5. Silver `vbak`

[`01_silver_vbak`](../../databricks/silver/01_silver_vbak.py) was first run on 27 Dec 2026 for client 100, with three code cells:

| Cell | What it does | Result |
|---|---|---|
| 1 | Counts values that cannot be converted to a date, amount or timestamp | 0 failures in the 13 date columns. The other 4 (`netwr`, `amtbl`, `recordstamp`, `_ingest_timestamp`) are below the visible rows |
| 2 | Applies the cleaning rule and writes `databricks_sdotc.silver.vbak` | Completed |
| 3 | Checks the result | Matches, see below |

| Check | Expected | Actual |
|---|---|---|
| `total_rows` | 7,554 | 7,554 |
| `unique_orders` | 7,554 | 7,554 |
| `first_order` | 2022-01-04 | 2022-01-04 |
| `last_order` | 2022-04-25 | 2022-04-25 |

![](../screenshots/databricks/28-silver-vbak-client-100-type-check.png) ![](../screenshots/databricks/29-silver-vbak-result-7554.png)

An earlier run of cell 1 covered all clients: 0 failures in the 15 columns visible, including `netwr` and `amtbl`. ![](../screenshots/databricks/26-silver-notebook-top.png) ![](../screenshots/databricks/27-silver-type-check.png)

### Logging added

The notebook was then replaced with a version that logs removed rows in `silver.cleansing_log` and invalid dates in `silver.invalid_dates`, using the same rules as `02_silver_tables`. It stops before writing if an amount or timestamp cannot be converted.

Run in Databricks on 27 Dec 2026 at 22:39, reading from `bronze`: 7,554 rows, 7,554 unique orders, same dates, 0 removed rows. The `invalid_dates` column was cut off in the screenshot checked, which was not saved here; it was 0 in the later run in [Section 7](#incremental-load).

### Client filter

Epic 3 says no other clients may remain in Silver, so cell 1 keeps only the client set in `client`. The value `100` is our proposal (see [data_check.md](../data_check.md)) and awaits the BA. If the BA picks another client, change that setting and run the notebook again.

Client 100 has no repeated or deleted `vbak` orders, so this run does not exercise the cleaning rule. Without the filter, the expected result is 35,610 rows.

The first version checked only `is_deleted`; the current one also checks `operation_flag = D`. The two agree on every row in all 12 BRD source files.

## 6. Silver, the other 11 tables

[`02_silver_tables`](../../databricks/silver/02_silver_tables.py) builds the other 11 BRD tables from one list of tables and keys. Run in Databricks on 27 Dec 2026 for client 100, reading from `bronze`; the notebook reported `All 11 tables OK`.

| Table | Bronze rows | Older versions removed | Silver rows |
|---|---|---|---|
| `vbap` | 15,352 | 7,668 | 7,684 |
| `likp` | 5,922 | 0 | 5,922 |
| `lips` | 6,018 | 0 | 6,018 |
| `vbrk` | 12,849 | 6,419 | 6,430 |
| `vbrp` | 6,538 | 0 | 6,538 |
| `vbfa` | 40,738 | 0 | 40,738 |
| `kna1` | 69 | 0 | 69 |
| `mara` | 89 | 0 | 89 |
| `makt` | 89 | 0 | 89 |
| `tcurr` | 23,790 | 11,889 | 11,901 |
| `tcurf` | 1,368 | 683 | 685 |

No exact duplicates or deletes were found for client 100. ![](../screenshots/databricks/30-silver-11-tables-ok.png)

| Log table in `databricks_sdotc.silver` | Content |
|---|---|
| `cleansing_log` | Every removed row, with the reason |
| `cleansing_summary` | Counts and result per table |
| `invalid_dates` | Dates set to NULL because they were invalid, with the original value |

- **Stops before writing** if an amount, quantity, rate or timestamp cannot be converted, or a key is blank.
- **Blank item numbers in `vbfa`:** 538 rows link whole documents and have no `posnv` or `posnn`. They are valid and are kept.
- **Rate dates:** `gdatu` in `tcurr` and `tcurf` stays as text. It is an inverted date, converted in Epic 4.
- **Expected counts** are fixed in the notebook for the 24 Dec 2026 load. Update them when new data arrives, or the check will fail.
- **Tested before import** on a local Spark: a second run gave the same counts and log rows, and made-up duplicates, deletes, invalid dates and invalid amounts were handled correctly.

### Client filter, identifiers and dates (Jira 3.1, SOTCAP-19)

Applies to all 12 BRD tables, in `01_silver_vbak` and `02_silver_tables`.

| Rule | Status |
|---|---|
| Client filter | Done. Only client 100 is kept, set in `client`; awaits the BA |
| Identifiers | Done. SAP keys stay as text and are not changed. In the client 100 source rows of the order, delivery, billing, customer and material tables, `vbeln` and `kunnr` always have 10 characters and `posnr` 6, so leading zeros are intact |
| Dates | Done. `YYYY-MM-DD` and `YYYYMMDD` are converted; blank and zero dates become NULL. Invalid dates become NULL and are logged; 0 found. `gdatu` is left for Epic 4 |

## 7. Safe reruns and incremental loads (Jira 2.3)

| Acceptance criterion (SOTCAP-18) | Status |
|---|---|
| Re-running does not duplicate Bronze | Done. Repeated full loads give the same row counts |
| Use `recordstamp` only after confirming it is reliable | Done. 15 tables use it, 4 do not |
| Fall back to full load | Done in `00b_bronze_incremental` |
| Log successful and failed runs | Done. Tested in Debug and published on 27 Dec 2026 |

### Failure logging

`Log_Ingestion_Failure` was added inside `ForEach_Table`, on the failure path of `Copy_Landing_To_Bronze`. It calls `ctl.usp_log_ingestion` with status `Failed`, 0 rows and the copy error message. ![](../screenshots/databricks/31-adf-log-ingestion-failure.png)

Tested on 27 Dec 2026 by switching on `knvv`, which has no source file (run `04e8b74b-8100-4569-98a8-0ecadfc8ba0d`):

- `knvv` was logged as `Failed` with a file error, and the log holds 20 rows for the run.
- The pipeline still ends as Failed, so a real failure stays visible. ![](../screenshots/databricks/32-adf-debug-knvv-failed.png) ![](../screenshots/databricks/33-ingestion-log-knvv-failed.png)
- `knvv` was switched off again afterwards. ![](../screenshots/databricks/39-knvv-switched-off.png)
- The change was then published. ![](../screenshots/databricks/40-adf-published.png)

### Is `recordstamp` reliable?

Checked on every row of the 19 source files. It is filled and plausible in 15 tables. These four are not safe for incremental loading and stay FULL; every bad row is in client 200:

| Table | Problem |
|---|---|
| `likp` | 2,484 blank |
| `vbak` | 1,484 dated after the extract, up to 2024 |
| `lips` | 3,759 dated after the extract, up to 2027 |
| `vbfa` | 5,943 dated after the extract, up to 2033 |

A future date would become the last-loaded mark, and later changes would then be skipped.

### Incremental load

ADF cannot filter CSV rows by `recordstamp`, so it still copies the complete files. [`00b_bronze_incremental`](../../databricks/bronze/00b_bronze_incremental.py) then loads them from `bronze` into Delta tables in `databricks_sdotc.bronze_delta`.

- **INCREMENTAL (15 tables):** adds only new rows. It switches to a full load if a timestamp is blank or in the future, or if older rows would be missed.
- **FULL (`vbak`, `likp`, `lips`, `vbfa`):** replaces the table.
- A file with fewer rows than the table is refused. Every table is logged in `bronze_delta.load_log`, also when it fails.

| Databricks run, 27 Dec 2026 | Result |
|---|---|
| 1, 23:10 (`f3e059ca-...`) | 19 succeeded, all FULL (first load) ![](../screenshots/databricks/34-bronze-incremental-first-run.png) |
| 2, 23:15 (`aa444f11-...`), same files | 19 succeeded: 15 INCREMENTAL, 4 FULL. `load_log` confirms 0 rows added by the 15 INCREMENTAL loads and 506,007 rows replaced by the 4 FULL loads |

In a local test with an older cut of the real files, then the complete files, only the new rows were added and all 19 tables matched the files exactly. No real new SAP delivery has been loaded yet.

**Assumption to confirm:** every future SAP file is a complete extract. If only changed rows are sent, the design must change.

`01_silver_vbak` and `02_silver_tables` now read from `bronze_delta`. Tested locally with the same results as before.

- `01_silver_vbak`: run in Databricks on 27 Dec 2026 at 23:24. 7,554 rows, 7,554 unique orders, 2022-01-04 to 2022-04-25, 0 removed rows, 0 invalid dates. ![](../screenshots/databricks/42-silver-vbak-reads-bronze-delta.png) ![](../screenshots/databricks/43-silver-vbak-from-bronze-delta-result.png)
- `02_silver_tables`: run in Databricks on 27 Dec 2026 at 23:27. `All 11 tables OK`, with the same counts as in [Section 6](#6-silver-the-other-11-tables) and 0 invalid dates. ![](../screenshots/databricks/44-silver-tables-read-bronze-delta.png) ![](../screenshots/databricks/45-silver-tables-from-bronze-delta-result.png)

### Table list from the control table (Jira 2.2)

Both Bronze notebooks now read their tables from a `tables` parameter, which ADF fills from `ctl.ingestion_config`. First run by hand in Databricks on 28 Dec 2026, as `00_bronze_tables_new` and `00b_bronze_incremental_new`:

- **`00_bronze_tables`:** 19 tables registered, none empty. ![](../screenshots/databricks/46-bronze-tables-parameter-version-counts.png)
- **`00b_bronze_incremental`** (run `e2c77e53-5b10-43bc-8d7f-b6e9b6781f45`): 19 succeeded, 4 FULL and 15 INCREMENTAL. The FULL loads replaced 506,007 rows. The incremental loads visible in the screenshots added 0 rows. ![](../screenshots/databricks/47-bronze-incremental-parameter-version-tables.png) ![](../screenshots/databricks/48-bronze-incremental-parameter-version-rows-written.png) ![](../screenshots/databricks/49-bronze-incremental-parameter-version-status.png)

For these runs the list was typed into the code temporarily, because the `tables` box did not appear in the notebook. The clean notebooks were uploaded afterwards. Without a list from ADF they stop with `No tables received`.

### ADF connection

Set up on 28 Dec 2026. `pl_ingest_sap_bronze` now ends with a Databricks step:

`Lookup_Active_Tables` -> `ForEach_Table` -> `Run_Bronze_Job`

| Part | Setting |
|---|---|
| Azure role | `adf-sdotc` managed identity is **Contributor** on `databricks-sdotc` |
| Linked service `ls_databricks` | Serverless, managed identity. Serverless works only with the **Job** activity, not Notebook ![](../screenshots/databricks/52-adf-databricks-connection.png) |
| Databricks job `job_bronze_load` | `register_tables` (`00_bronze_tables`), then `load_incremental` (`00b_bronze_incremental`); job parameter `tables`, default `[]`; no schedule ![](../screenshots/databricks/51-job-bronze-load.png) |
| Activity `Run_Bronze_Job` | Runs after `ForEach_Table` succeeds, with `tables` = `@string(activity('Lookup_Active_Tables').output.value)` |

No second Lookup is needed: `Lookup_Active_Tables` already returns `table_name`, `bronze_folder` and `load_type`.

**Network policy.** Databricks first refused ADF with `Request does not meet the requirements of the workspace's ingress network policy`. The default policy allows the website but not API calls. In the account console (`accounts.azuredatabricks.net`), `sdotc-policy` was created and attached to `databricks-sdotc`; `default-policy` was not changed. ![](../screenshots/databricks/50-network-policy-attached.png)

| Allow rule | Who | Access |
|---|---|---|
| `team-ui` | All users and service principals | Workspace UI |
| `adf-api` | `adf-sdotc` only | Workspace API, read and write |

Any other tool that calls the Databricks API from outside, such as Power BI, may need its own rule.

**Admin user.** Personal accounts could not sign in to the account console, so `dbx-admin` was created in Entra with Global Administrator. The role was needed for setup only and was removed on 28 Dec 2026. Keep the user: it is the only Databricks account admin, and is needed to change the network policy.

**Test, 28 Dec 2026, 16:41 to 16:48** (Debug run `ede2baf8-18f5-4a76-bcf6-09170cac2aff`):

- All 41 activities succeeded, then the pipeline was published. ![](../screenshots/databricks/53-adf-pipeline-run-published.png)
- `load_log` shows 19 tables succeeded, each with `table_rows` equal to `file_rows`. The 4 FULL loads replaced 506,007 rows; the 15 INCREMENTAL loads added 0. ![](../screenshots/databricks/54-load-log-adf-run.png)

**Not tested yet:** adding a new table through the control table only.

## 8. Currency conversion (Epic 4)

Run in Databricks on 31 Dec 2026, on Serverless, for client 100, rate type `M` and target currency USD. The notebooks were imported into the `gold` workspace folder. Exports with full results are in [notebook runs](../notebook_runs/README.md). ![](../screenshots/databricks/55-rates-notebook-imported.png)

### Decode the rates (Jira 4.1)

[`04_1_decode_currency_rates`](../../databricks/gold/04_1_decode_currency_rates.py), run between 10:39 and 10:47.

- **Step 1, decimals:** `silver.tcurx` written with 64 rows. Currencies with 0 decimals get a factor of 100. ![](../screenshots/databricks/56-rates-step1-tcurx-code.png) ![](../screenshots/databricks/57-rates-step1-tcurx-64-rows.png)
- **Step 2, rates:** `silver.exchange_rates` written with 11,901 rows, the same count as `silver.tcurr`. ![](../screenshots/databricks/58-rates-step2-decode-code.png) ![](../screenshots/databricks/59-rates-step2-exchange-rates-11901.png)
- **Step 3, type M rates to USD:** 56 rows. CAD has an indirect rate from 2001-01-01 (-1.49600) and a direct one from 2022-01-01 (0.79358). ![](../screenshots/databricks/60-rates-step3-m-to-usd-rates.png)
- **Step 4, coverage:** 24 rows, one per table and currency. All are CAD, EUR, JPY or USD, with 0 blank dates and 0 missing rates. ![](../screenshots/databricks/61-rates-step4-coverage-code.png) ![](../screenshots/databricks/62-rates-step4-currency-coverage.png)

### `convert_to_usd()` and its tests (Jira 4.2)

[`04_2_currency_conversion_utils`](../../databricks/gold/04_2_currency_conversion_utils.py), run at 10:54. It holds the shared function and creates `quality.dq_exceptions`. ![](../screenshots/databricks/63-convert-to-usd-overview.png) ![](../screenshots/databricks/64-convert-to-usd-function.png)

All 7 test cases passed: ![](../screenshots/databricks/65-convert-to-usd-test-cases.png) ![](../screenshots/databricks/66-convert-to-usd-tests-passed.png)

| Test | Amount | Multiplier | Rate used |
|---|---|---|---|
| CAD, 2022 | 100.00 | 1 | 0.79358 |
| CAD, 2010 (indirect rate) | 100.00 | 1 | 0.6684491979 |
| EUR | 100.00 | 1 | 1.10848 |
| JPY | 10.00 | 100 | 0.00841 |
| Unknown currency `XXX` | 500.00 | none | none; logged, not set to 1 |
| Blank amount, EUR | blank | 1 | 1.10848; USD amount stays blank |
| USD | 100.00 | 1 | 1 |

### Convert the SD tables (Jira 4.3)

[`04_3_convert_sd_amounts_usd`](../../databricks/gold/04_3_convert_sd_amounts_usd.py), run at 10:58. It loads `04_2` with the tests off, then converts six Silver tables. ![](../screenshots/databricks/67-sd-amounts-overview.png) ![](../screenshots/databricks/68-sd-amounts-imports-utils.png) ![](../screenshots/databricks/69-sd-amounts-helpers.png) ![](../screenshots/databricks/70-sd-amounts-table-settings.png)

Row counts and `sum(NETWR)` in the original currencies match before and after for all six: ![](../screenshots/databricks/71-sd-amounts-6-tables-ok.png) ![](../screenshots/databricks/72-sd-amounts-reconciliation-code.png) ![](../screenshots/databricks/73-sd-amounts-reconciliation-result.png)

| Source | New table in `silver` | Rows | `sum(NETWR)`, mixed currencies | Total in USD | Blank amounts |
|---|---|---|---|---|---|
| `vbak` | `sales_order_headers_usd` | 7,554 | 15,803,945.92 | 15,470,327.72 | 237 |
| `vbap` | `sales_order_items_usd` | 7,684 | 15,803,945.92 | 15,470,327.63 | 248 |
| `likp` | `delivery_headers_usd` | 5,922 | 5,858,922.14 | 5,731,859.28 | 1,169 |
| `lips` | `delivery_items_usd` | 6,018 | 5,858,922.14 | 5,731,859.27 | 1,243 |
| `vbrk` | `billing_headers_usd` | 6,430 | 12,419,346.19 | 12,051,539.21 | 7 |
| `vbrp` | `billing_items_usd` | 6,538 | 12,419,346.19 | 12,051,539.14 | 7 |

The mixed-currency sums only prove that nothing was lost. The USD totals come from the [exported notebook](../notebook_runs/2026-12-31_currency_conversion/04_3_convert_sd_amounts_usd.ipynb) and are not net sales: they include every document type, and cancelled documents. Header and item totals differ by up to 0.09 USD because each row is rounded.

0 currency exceptions were logged, so no rate, currency or date was missing. ![](../screenshots/databricks/74-sd-amounts-0-exceptions.png)

## Problems met

| Problem | Cause | Fix |
|---|---|---|
| Connector first deployed with identity **None** | Managed Identity tab was skipped | Deployed again with **System assigned** on |
| Storage role could not be found | The IAM page was open on `ac-sdotc` | Open IAM on `stgsdotc` |
| External location test reported failures | Optional file events need extra roles | **Force create**, since all storage checks passed |
| `REFRESH TABLE is not supported on serverless compute` | Not available on Serverless | Line removed from `00_bronze_tables` |
| `No tables received` when a Bronze notebook is run by hand | The table list comes from ADF, and the `tables` box did not appear in the notebook | List typed in temporarily for the first test; now run through ADF |
| `PARSE_SYNTAX_ERROR` near `FOR` | `FOR JSON PATH` is Azure SQL syntax and was run in the Databricks SQL editor | Run control table queries in the Azure SQL query editor |
| ADF warning: use Serverless only with a job activity | Notebook activities do not support a Serverless linked service | Both notebooks put in the job `job_bronze_load`, started by a **Job** activity |
| ADF connection test failed, error 9512: `Request does not meet the requirements of the workspace's ingress network policy` | The default Databricks policy allows the website but blocks API calls. The Azure role was not the cause | `sdotc-policy` lets only `adf-sdotc` use the API, see [ADF connection](#adf-connection) |
| Account console sign-in failed: `Selected user account does not exist in tenant 'Microsoft Services'` | Personal (Gmail) accounts could not sign in there, and nobody was account admin yet | Signed in with `dbx-admin`, a directory user with Global Administrator |
| Red underline in the Silver notebook | Editor type warning on `.first().asDict()` | Uses `.collect()[0].asDict()` |

## Next steps

1. Test adding a new table through the control table (Jira 2.2); see [status](../status.md#next-steps).
2. Confirm that SAP files are always complete extracts (Jira 2.3, SOTCAP-18).
3. Get the BA to confirm client 100 (Jira 3.1, SOTCAP-19).
4. Get the BA to confirm that JPY amounts are multiplied by 100 (Epic 4).
5. Build the dimensions (Epic 5).

Questions for the BA are in [ba_questions.md](../ba_questions.md).
