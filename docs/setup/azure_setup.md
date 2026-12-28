# Azure setup

Jira: SOTCAP-15 "1.2 – Set up and validate the Azure project environment" (In Progress on the 23 Dec export).
Screenshots taken 25 Dec 2026; checks updated 28 Dec 2026. Ingestion is in [adf_ingestion.md](adf_ingestion.md), the Databricks connection in [databricks_setup.md](databricks_setup.md).

| Service | Name | Region | Status |
|---|---|---|---|
| Resource group | `rg-SDOTC` (Azure subscription 1) | Central India | Created |
| Storage account (ADLS Gen2) | `stgsdotc` | Central India | Created |
| Data Factory | `adf-sdotc` | **East US** | Created |
| Databricks workspace | `databricks-sdotc` | Central India | Created (Premium, Hybrid) |
| Azure SQL Database | `sql-sdotc` / `sqldb-sdotc` | | In use (creation not captured) |

## To check

- **SQL names.** The creation screenshots show `sql-stodc` / `sqldb-stodc`; later ones use `sql-sdotc` / `sqldb-sdotc`. On 27 Dec 2026 only the `sdotc` pair is in `rg-SDOTC` ([screenshot](../screenshots/databricks/06-resource-group-with-ac-sdotc.png)). The `stodc` database was estimated at 247.19 USD a month.
- **SQL tier.** `sqldb-sdotc` was moved to Basic on 28 Dec 2026 ([details and how to switch back](#sql-tier-general-purpose-to-basic-28-dec-2026)). Still to do: run the pipeline once on Basic.
- **Data Factory region.** It is in East US, the other resources in Central India. The debug run's integration runtime resolved to Central India.
- **Storage access.** `ls_adls` uses the account key, so the managed identity role is not what connects it.

## Resource group

Basics
![Basics tab](../screenshots/azure_adf/01_rg_basics.png)

Review + create (no tags)
![Review tab](../screenshots/azure_adf/02_rg_review.png)

Created
![Resource group list](../screenshots/azure_adf/03_rg_list.png)

Empty at creation (24 Dec)
![Resource group overview](../screenshots/azure_adf/04_rg_overview.png)

## Storage account `stgsdotc`

Marketplace
![storage_marketplace](../screenshots/azure_adf/05_storage_marketplace.png)

Basics: `rg-SDOTC`, Central India, Blob / Data Lake Storage
![storage_basics](../screenshots/azure_adf/06_storage_basics.png)

Advanced: hierarchical namespace on (ADLS Gen2), Hot tier
![storage_advanced](../screenshots/azure_adf/07_storage_advanced.png)

## Data Factory `adf-sdotc`

Marketplace
![adf_marketplace](../screenshots/azure_adf/08_adf_marketplace.png)

Review + create: East US, V2, public endpoint
![adf_review](../screenshots/azure_adf/09_adf_review.png)

## Databricks workspace `databricks-sdotc`

Basics
![dbx_basics_empty](../screenshots/azure_adf/10_dbx_basics_empty.png)

Name entered; Premium tier, Central India
![dbx_basics_named](../screenshots/azure_adf/11_dbx_basics_named.png)

Review + create: workspace type Hybrid
![dbx_review](../screenshots/azure_adf/12_dbx_review.png)

Deploying
![dbx_deploying](../screenshots/azure_adf/13_dbx_deploying.png)

Deployment complete
![dbx_complete](../screenshots/azure_adf/14_dbx_complete.png)

## Azure SQL Database (first created as `sql-stodc` / `sqldb-stodc`)

Marketplace
![sql_marketplace](../screenshots/azure_adf/15_sql_marketplace.png)

Server: SQL authentication
![sql_server](../screenshots/azure_adf/16_sql_server.png)

Compute: General Purpose, provisioned, 2 vCores
![sql_tier](../screenshots/azure_adf/17_sql_tier.png)

Review + create: estimated 247.19 USD a month
![sql_review](../screenshots/azure_adf/18_sql_review.png)

Deployment complete
![sql_complete](../screenshots/azure_adf/19_sql_complete.png)

## SQL tier: General Purpose to Basic (28 Dec 2026)

| | Before | Now |
|---|---|---|
| Tier | General Purpose, provisioned, 2 vCores (`GP_Gen5_2`) | Basic |
| Size limit | 16 GB | 2 GB |
| Estimated cost a month | 247.19 USD | About 5 USD (not read from the portal) |

**Why:** the database holds only the `ctl` control and log tables, and the portal showed 0% use. Provisioned compute is billed every hour, used or not. No reason for the original tier is recorded.

**Checked:** the tier query below returned `Basic`, `Basic`, `2`. **Not yet checked:** a run of `pl_ingest_sap_bronze` on Basic.

**Before loading Gold:** check its size. If it needs more than 2 GB or loads too slowly, move up.

### Change the tier, or switch back

The server, database name, logins and data stay the same. Connections drop briefly at the end, so do not run the pipeline during the change.

1. In the portal, open `sqldb-sdotc` > **Query editor**.
2. Run **one** of these on its own:

   ```sql
   -- Standard S0: the next step up, about 15 USD a month
   ALTER DATABASE [sqldb-sdotc]
   MODIFY (EDITION = 'Standard', MAXSIZE = 250 GB, SERVICE_OBJECTIVE = 'S0');
   ```

   ```sql
   -- Original tier: General Purpose, 2 vCores
   ALTER DATABASE [sqldb-sdotc]
   MODIFY (EDITION = 'GeneralPurpose', MAXSIZE = 16 GB, SERVICE_OBJECTIVE = 'GP_Gen5_2');
   ```

   ```sql
   -- Basic: the current tier. The data must fit in 2 GB
   ALTER DATABASE [sqldb-sdotc]
   MODIFY (EDITION = 'Basic', MAXSIZE = 2 GB, SERVICE_OBJECTIVE = 'Basic');
   ```

   "Query executed successfully" means only that the request was accepted. The editor may underline `EDITION` in red; the command still runs.
3. Wait a few minutes (the move to Basic took about 5), then check. The old tier shows until the change finishes:

   ```sql
   SELECT DATABASEPROPERTYEX('sqldb-sdotc', 'Edition')          AS edition,
          DATABASEPROPERTYEX('sqldb-sdotc', 'ServiceObjective') AS tier,
          CAST(DATABASEPROPERTYEX('sqldb-sdotc', 'MaxSizeInBytes') AS bigint) / 1073741824 AS max_gb;
   ```

4. Run `SELECT COUNT(*) FROM ctl.ingestion_config WHERE is_active = 1;` (19 on 28 Dec 2026), then run `pl_ingest_sap_bronze` once.

If the tier has not changed after 15 minutes, look for a failed update in **Activity log**.

The same change can be made in **Compute + storage**: choose the service tier, check the estimated cost, then **Apply**.

**If you return to General Purpose,** check **Azure Hybrid Benefit** in **Compute + storage**. It was set to Yes, which requires a SQL Server license with Software Assurance. Without one, set it to No; the estimate is then about 393 USD a month.

## Storage access for Data Factory

Access control (IAM) on `stgsdotc`
![iam](../screenshots/azure_adf/20_iam.png)

Role: Storage Blob Data Contributor
![iam_role](../screenshots/azure_adf/21_iam_role.png)

Managed identity `adf-sdotc`
![iam_identity](../screenshots/azure_adf/22_iam_identity.png)

Member added (the final Review + assign is not captured)
![iam_member](../screenshots/azure_adf/23_iam_member.png)

## Resources after creation

Five resources in `rg-SDOTC`, with the SQL names still `stodc`
![rg_resources](../screenshots/azure_adf/24_rg_resources.png)

## Containers and source files

Before: only `$logs`
![containers_before](../screenshots/azure_adf/25_containers_before.png)

`landing-sap`, `bronze`, `silver`, `gold`, `control`
![containers_after](../screenshots/azure_adf/26_containers_after.png)

Upload to `landing-sap`
![upload_blob](../screenshots/azure_adf/27_upload_blob.png)

19 files in `landing-sap`
![landing_files](../screenshots/azure_adf/28_landing_files.png)
