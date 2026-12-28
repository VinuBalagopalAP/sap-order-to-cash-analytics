# SD Order-to-Cash Analytics Platform

Rebuilds the SAP order-to-cash process (sales order, delivery, billing) from replicated SAP ECC tables, for reporting in Power BI in one currency, USD.

**Flow:** SAP CSV files → Data Factory → Bronze → Silver → Gold → Azure SQL Database → Power BI

**Where it stands (28 Dec 2026):** Bronze and Silver are built. Currency conversion, Gold, serving and Power BI are not started. Details and next steps are in [docs/status.md](docs/status.md).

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
| [Databricks setup](docs/setup/databricks_setup.md) | Storage access, Bronze and Silver runs |

## Run order

1. Data Factory pipeline `pl_ingest_sap_bronze`: copies the SAP files to Bronze
2. [`00_bronze_tables`](databricks/bronze/00_bronze_tables.py): registers the Bronze files
3. [`00b_bronze_incremental`](databricks/bronze/00b_bronze_incremental.py): loads them into Delta tables
4. [`01_silver_vbak`](databricks/silver/01_silver_vbak.py): builds Silver sales orders
5. [`02_silver_tables`](databricks/silver/02_silver_tables.py): builds the other 11 Silver tables

Step 1 runs steps 2 and 3 automatically; steps 4 and 5 are run by hand. Notebook details are in [databricks/README.md](databricks/README.md).

## Folders

| Folder | Contents |
|---|---|
| `adf/` | Data Factory definitions, [exported copies](adf/README.md) |
| `data/` | Source files, not versioned: `brd_tables/` in scope, `not_in_brd/` out of scope |
| `databricks/` | Notebooks: `bronze/`, `silver/`; `gold/`, `quality/` are empty |
| `docs/` | Requirements, setup logs, screenshots, status |
| `powerbi/` | Semantic model and reports (empty) |
| `sql/` | [SQL scripts](sql/README.md) |
| `tests/` | [New-table test](tests/new_table_test/README.md), ready but not run |
