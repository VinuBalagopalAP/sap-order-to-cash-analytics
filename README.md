# SD Order-to-Cash Analytics Platform

Rebuilds the SAP order-to-cash process (sales order, delivery, billing) from replicated SAP ECC tables, for reporting in Power BI in one currency, USD.

**Flow:** SAP CSV files → Data Factory → Bronze → Silver → Gold → Azure SQL Database → Power BI

**Where it stands (31 Dec 2026):** Bronze, Silver and currency conversion to USD are built. Gold dimensions and facts, serving and Power BI are not started. Details and next steps are in [docs/status.md](docs/status.md).

## Documents

| Document | Content |
|---|---|
| [Status](docs/status.md) | Progress by Jira story, gaps and next steps |
| [Work summary](docs/work_summary.md) | Steps done, issues and fixes up to story 3.1 |
| [BA questions](docs/ba_questions.md) | Open questions and assumptions |
| [Data check](docs/data_check.md) | Source data findings |
| [Jira epics](docs/requirements/jira_epics.txt) | Requirements by epic. The BRD is not published here |
| [Azure setup](docs/setup/azure_setup.md) | Resources |
| [ADF ingestion](docs/setup/adf_ingestion.md) | Data Factory pipeline |
| [Databricks setup](docs/setup/databricks_setup.md) | Storage access, Bronze, Silver and currency conversion runs |
| [Notebook runs](docs/notebook_runs/README.md) | Databricks notebooks exported with their results |

## Run order

1. Data Factory pipeline `pl_ingest_sap_bronze`: copies the SAP files to Bronze
2. [`00_bronze_tables`](databricks/bronze/00_bronze_tables.py): registers the Bronze files
3. [`00b_bronze_incremental`](databricks/bronze/00b_bronze_incremental.py): loads them into Delta tables
4. [`01_silver_vbak`](databricks/silver/01_silver_vbak.py): builds Silver sales orders
5. [`02_silver_tables`](databricks/silver/02_silver_tables.py): builds the other 11 Silver tables
6. [`04_1_decode_currency_rates`](databricks/gold/04_1_decode_currency_rates.py): decodes the SAP exchange rates
7. [`04_3_convert_sd_amounts_usd`](databricks/gold/04_3_convert_sd_amounts_usd.py): converts the sales, delivery and billing tables to USD, using [`04_2_currency_conversion_utils`](databricks/gold/04_2_currency_conversion_utils.py)

Step 1 runs steps 2 and 3 automatically; steps 4 to 7 are run by hand. Notebook details are in [databricks/README.md](databricks/README.md).

## Folders

| Folder | Contents |
|---|---|
| `adf/` | Data Factory definitions, [exported copies](adf/README.md) |
| `data/` | Source files, not versioned: `brd_tables/` in scope, `not_in_brd/` out of scope |
| `databricks/` | Notebooks: `bronze/`, `silver/`, `gold/` (currency conversion so far), `quality/` (exception log) |
| `docs/` | Requirements, setup logs, screenshots, notebook runs, status |
| `powerbi/` | Semantic model and reports (empty) |
| `sql/` | [SQL scripts](sql/README.md) |
| `tests/` | [New-table test](tests/new_table_test/README.md), ready but not run |
