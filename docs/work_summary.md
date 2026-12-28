# Work summary: stories 1.1 to 3.1

What was done, the problems met and how they were solved, as of 28 Dec 2026. Progress by story is in [status.md](status.md); full steps and screenshots are in the [setup documents](setup/databricks_setup.md).

## Result

One Data Factory run now copies all 19 SAP files to Bronze and starts the Databricks notebooks that load them. Before 28 Dec the notebooks were started by hand. The 12 BRD tables are cleaned in Silver for client 100; the Silver notebooks are still run by hand.

## Steps

| # | Step | Result |
|---|---|---|
| 1 | Checked the source files against the BRD | 12 of 14 tables present; KNVV and MVKE are missing |
| 2 | Created the Azure services and storage containers | Storage, Data Factory, Databricks and Azure SQL in use |
| 3 | Built the control table, log table and ADF pipeline | 19 files copied to Bronze, row counts match |
| 4 | Connected Databricks to the storage | Bronze tables readable in Databricks |
| 5 | Built Silver for client 100 | All 12 tables match their expected row counts; 0 invalid dates |
| 6 | Added failure logging, safe reruns and incremental loads | Running again adds no duplicates |
| 7 | Changed the Bronze notebooks to take their table list from the control table | No table names in the code |
| 8 | Gave ADF access to Databricks: Contributor role and network policy `sdotc-policy` | Connection test successful |
| 9 | Created the job `job_bronze_load` and added `Run_Bronze_Job` to the pipeline | 41 of 41 activities succeeded, 19 of 19 tables loaded; published |
| 10 | Exported the ADF definitions and saved the SQL scripts | In [`adf/`](../adf/README.md) and [`sql/`](../sql/README.md) |

## Main issues and fixes

| Issue | Cause | Fix |
|---|---|---|
| ADF could not connect to Databricks (error 9512) | The default Databricks network policy blocks API calls | `sdotc-policy` lets only `adf-sdotc` use the API |
| Could not sign in to the Databricks account console | Personal (Gmail) accounts were not accepted | Signed in with a directory user, `dbx-admin`; its Global Administrator role was removed afterwards |
| Notebook activities did not suit the ADF connection | A Serverless connection supports only Job activities | Both notebooks put in one job |
| `No tables received` in the Bronze notebooks | They were run by hand, without the table list from ADF | ADF now sends the list |
| `PARSE_SYNTAX_ERROR` near `FOR` | Azure SQL code was run in Databricks | Control table queries are run in Azure SQL |
| Bronze files held CSV text in `.parquet` files | The ADF sink used the wrong format | Sink changed to Parquet and the files loaded again |
| Failed table copies were not logged | The pipeline logged only successes | `Log_Ingestion_Failure` added |

Smaller problems are listed in [Databricks setup](setup/databricks_setup.md#problems-met) and [ADF ingestion](setup/adf_ingestion.md#issues).

## Still open

- Run the [new-table test](../tests/new_table_test/README.md) to finish story 2.2
- Send the [BA questions](ba_questions.md). Client 100 is used for now, until the BA confirms it
- Update the Jira board
