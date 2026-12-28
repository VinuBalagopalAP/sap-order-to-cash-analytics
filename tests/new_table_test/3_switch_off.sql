-- Azure SQL (sqldb-sdotc). Switches the dummy table off, so later runs skip it.
UPDATE ctl.ingestion_config SET is_active = 0 WHERE table_name = 'zz_test_table';

-- Expect 19
SELECT COUNT(*) AS active_tables FROM ctl.ingestion_config WHERE is_active = 1;
