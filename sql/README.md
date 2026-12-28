# SQL scripts

For `sqldb-sdotc`, run in the Azure portal query editor. All are safe to run again.

| Script | Purpose | State |
|---|---|---|
| [`schema/ctl_create_tables.sql`](schema/ctl_create_tables.sql) | Creates `ctl.ingestion_config` (21 rows) and `ctl.ingestion_log` | Rebuilt from the live tables 28 Dec 2026, not run |
| [`schema/ctl_add_mandt_to_business_keys.sql`](schema/ctl_add_mandt_to_business_keys.sql) | Adds `mandt` to `business_keys` | Applied 28 Dec 2026 |
| [`schema/ctl_set_load_type.sql`](schema/ctl_set_load_type.sql) | Restores `load_type` values | Not needed: values already matched on 28 Dec 2026 |
| [`procedures/usp_log_ingestion.sql`](procedures/usp_log_ingestion.sql) | Logs each table copy in `ctl.ingestion_log` | Copied from Azure 28 Dec 2026, already in use |

To set up a new database, run `ctl_create_tables.sql`, then `usp_log_ingestion.sql`. The other two scripts are then not needed.

The original script in the Azure query editor drops and recreates the control table. If it is ever run, run the `mandt` and `load_type` scripts after it.
