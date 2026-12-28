# Bronze ingestion (Data Factory)

Jira: SOTCAP-16 (landing and Bronze storage) and SOTCAP-17 (metadata-driven ingestion).
Screenshots taken 25 Dec 2026; open issues updated 28 Dec 2026. Environment: [azure_setup.md](azure_setup.md). Next stage: [databricks_setup.md](databricks_setup.md).

`ctl.ingestion_config` -> `Lookup_Active_Tables` -> `ForEach_Table` (`Copy_Landing_To_Bronze` -> `Log_Ingestion_Success`) -> `Run_Bronze_Job`

`Run_Bronze_Job` was added on 28 Dec 2026, after the screenshots below; see [ADF connection](databricks_setup.md#adf-connection).

Source `stgsdotc/landing-sap/<file>.csv`, target `stgsdotc/bronze/sap/<table>/`. The debug run succeeded.

## Issues

- **Resolved: Bronze reload.** The debug run below wrote CSV text into `.parquet` files. The sink is now `ds_bronze_parquet1` (Parquet). Databricks reads all 19 tables as Parquet and the row counts match ([checks](databricks_setup.md#3-bronze-tables)).
- **Resolved: publishing.** Published on 27 Dec 2026 ([evidence](databricks_setup.md#failure-logging)).
- **Open: extra tables.** 19 files are loaded: the 12 BRD tables and 7 from outside it (`t023t`, `t134t`, `tcurx`, `tvko`, `tvkot`, `tvtw`, `tvtwt`). Project rules put these out of scope; they are in Bronze but not used in Silver.
- **Resolved: failure logging.** `Log_Ingestion_Failure` was added on 27 Dec 2026 ([evidence](databricks_setup.md#failure-logging)).
- **Resolved: code not in the repo.** On 28 Dec 2026 the pipeline, datasets and linked services were exported to [`adf/`](../../adf/README.md), and the control table and logging procedure were saved in [`sql/`](../../sql/README.md).

## Control tables in `sqldb-sdotc`

Query editor
![query_editor](../screenshots/azure_adf/29_query_editor.png)

Script for schema `ctl` and `ctl.ingestion_config` (SOTCAP-17)
![ctl_script](../screenshots/azure_adf/30_ctl_script.png)

21 config rows, including `knvv` and `mvke` for when the files arrive
![ctl_rows](../screenshots/azure_adf/31_ctl_rows.png)

## Linked services and datasets

Data Factory overview
![adf_overview](../screenshots/azure_adf/32_adf_overview.png)

Launch studio, new dataset
![new_dataset](../screenshots/azure_adf/33_new_dataset.png)

Azure SQL Database
![ds_sql_type](../screenshots/azure_adf/34_ds_sql_type.png)

Linked service `ls_azuresql`
![ls_azuresql](../screenshots/azure_adf/35_ls_azuresql.png)

Dataset `ds_sql_control`
![ds_sql_control](../screenshots/azure_adf/36_ds_sql_control.png)

Azure Data Lake Storage Gen2
![ds_adls_type](../screenshots/azure_adf/37_ds_adls_type.png)

Format: DelimitedText
![ds_format](../screenshots/azure_adf/38_ds_format.png)

Linked service `ls_adls`: account key, connection successful
![ls_adls](../screenshots/azure_adf/39_ls_adls.png)

Dataset `ds_landing_csv`
![ds_landing](../screenshots/azure_adf/40_ds_landing.png)

Parameters `p_container`, `p_file`
![ds_landing_params](../screenshots/azure_adf/41_ds_landing_params.png)

Parameterised file path
![ds_landing_path](../screenshots/azure_adf/42_ds_landing_path.png)

New Bronze dataset: Azure Data Lake Storage Gen2
![ds_bronze](../screenshots/azure_adf/43_ds_bronze.png)

Dataset `ds_bronze_parquet1` (Parquet), parameters `p_container`, `p_folder`, `p_file`
![ds_bronze_params](../screenshots/azure_adf/44_ds_bronze_params.png)

Parameterised file path, snappy compression
![ds_bronze_path](../screenshots/azure_adf/45_ds_bronze_path.png)

## Pipeline `pl_ingest_sap_bronze`

New pipeline
![pipeline_new](../screenshots/azure_adf/46_pipeline_new.png)

`Lookup_Active_Tables`
![lookup](../screenshots/azure_adf/47_lookup.png)

Source dataset `ds_sql_control`
![lookup_dataset](../screenshots/azure_adf/48_lookup_dataset.png)

Query on active rows, ordered by `config_id`; First row only off
![lookup_query](../screenshots/azure_adf/49_lookup_query.png)

`ForEach_Table`: parallel, batch count 4
![foreach_items](../screenshots/azure_adf/50_foreach_items.png)

`Copy_Landing_To_Bronze`
![copy_general](../screenshots/azure_adf/51_copy_general.png)

Source parameters
![copy_source](../screenshots/azure_adf/52_copy_source.png)

Added columns `_ingest_timestamp`, `_pipeline_run_id`, `_source_file`
![copy_columns](../screenshots/azure_adf/53_copy_columns.png)

Sink `ds_bronze_parquet1` and its parameters
![copy_sink](../screenshots/azure_adf/54_copy_sink.png)

`Log_Ingestion_Success` calls `ctl.usp_log_ingestion`
![log_proc](../screenshots/azure_adf/55_log_proc.png)

Imported parameters
![log_params](../screenshots/azure_adf/56_log_params.png)

Parameter values
![log_values](../screenshots/azure_adf/57_log_values.png)

## Validation, debug run and output

These screenshots are from the earlier run with the CSV sink.

Validated with no errors
![validated](../screenshots/azure_adf/58_validated.png)

Finished pipeline
![pipeline_canvas](../screenshots/azure_adf/59_pipeline_canvas.png)

Debug run in progress
![run_started](../screenshots/azure_adf/60_run_started.png)

Run `a21d0820-a0ba-4050-a998-6f15a6c67886` succeeded, 40 activity runs
![run_succeeded](../screenshots/azure_adf/61_run_succeeded.png)

`bronze/sap`
![bronze_root](../screenshots/azure_adf/62_bronze_root.png)

One folder per table
![bronze_folders](../screenshots/azure_adf/63_bronze_folders.png)
