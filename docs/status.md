# Project status

As of 31 Dec 2026. Based on the code, documents and screenshots in this folder; the live Azure resources were not checked.

## Progress against Jira

| Story | Status | Open |
|---|---|---|
| 1.1 Profile source files | Done | |
| 1.2 Azure environment | Done | SQL moved to Basic on 28 Dec; run the pipeline once to confirm |
| 2.1 Landing and Bronze storage | Done | |
| 2.2 Metadata-driven ingestion | Partly | New-table test. ADF now runs the Bronze notebooks (19 of 19, published 28 Dec) |
| 2.3 Reruns and incremental loads | Done | BA to confirm files are complete extracts |
| 3.1 Identifiers, client, dates | Done | BA to confirm client 100 |
| 3.2, 3.3 Duplicates, deletes, Silver | Mostly done | Orphan logging |
| 4.1 Decode & profile exchange rates | Done | Run 31 Dec 2026: `silver.tcurx` (64), `silver.exchange_rates` (11,901) |
| 4.2 Reusable `convert_to_usd()` & DQ table | Done | Run 31 Dec 2026: `quality.dq_exceptions` created; self-tests passed |
| 4.3 Convert SD amounts to USD | Done | Run 31 Dec 2026: all 6 `*_usd` tables reconciled `OK`; 0 missing rates |
| Epics 5 to 10 | Not started | |

The Jira board export of 23 Dec is older than this and needs updating.

## Next steps

To finish story 2.2: run the [new-table test](../tests/new_table_test/README.md). The files are ready; it has not been run.

Then: send the [BA questions](ba_questions.md), and build the dimensions (Epic 5).

## Known gaps

| Area | Gap |
|---|---|
| BRD 8, referential integrity | Orphan VBAP, LIPS and VBRP items are not logged |
| BRD 8, reconciliation | Silver compares row counts, not `sum(NETWR)`; client-filtered rows are not itemised |
| BRD 9, daily run | No trigger; `02_silver_tables` stops when row counts differ from the 24 Dec load |
| Incremental load | If complete extracts drop old row versions, later loads are refused as having fewer rows |
| SCD Type 2 (BR-05, BR-06) | Silver keeps only the latest version, so Gold dimensions must be merged into, not rebuilt |
| Azure SQL size | Basic allows 2 GB. Check the size of Gold before loading it ([how to change the tier](setup/azure_setup.md#sql-tier-general-purpose-to-basic-28-dec-2026)) |
| Design | The Data Architecture Document has not been received |
