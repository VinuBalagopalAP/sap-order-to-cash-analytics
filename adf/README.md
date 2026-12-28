# Data Factory

Definitions of `adf-sdotc`, exported from Azure on 28 Dec 2026 (**Manage**, **ARM template**, **Export ARM template**) and split into one file per item. These are copies for reference; the live versions are in Azure. Export again after a change.

| Folder | Content |
|---|---|
| `pipeline/` | `pl_ingest_sap_bronze` |
| `dataset/` | `ds_sql_control`, `ds_landing_csv`, `ds_bronze_parquet1` |
| `linkedService/` | `ls_azuresql`, `ls_adls`, `ls_databricks` |
| `trigger/` | Empty, no schedule yet |

The SQL password and storage key are not in the export. They show as `<not exported: set in Azure>` and must be entered again if the files are used to rebuild the factory. The subscription ID and SQL user name are also replaced with placeholders.

Setup and screenshots: [ADF ingestion](../docs/setup/adf_ingestion.md).
