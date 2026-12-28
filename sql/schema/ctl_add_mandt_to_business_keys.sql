-- ctl.ingestion_config: include mandt in business_keys for tables that have a client.
-- Applied 28 Dec 2026. Safe to run again. Run it again if the control table script is re-run,
-- because that script drops and recreates the table.
UPDATE ctl.ingestion_config
SET business_keys = 'mandt,' + business_keys
WHERE has_mandt = 1
  AND business_keys <> 'mandt'
  AND business_keys NOT LIKE 'mandt,%';
