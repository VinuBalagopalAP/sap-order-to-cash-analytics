# New-table test (Jira 2.2)

Shows that a table can be added through the control table only, with no code change. The data is made up and is not SAP data. **Not run yet.**

1. Upload `zz_test_table.csv` to the `landing-sap` container in `stgsdotc`
2. Run `1_add_row.sql` in Azure SQL: 20 active tables
3. Run `pl_ingest_sap_bronze` in ADF
4. Run `2_check_result.sql` in Databricks: 20 tables succeeded, the dummy table has 3 rows
5. Run `3_switch_off.sql` in Azure SQL: 19 active tables
