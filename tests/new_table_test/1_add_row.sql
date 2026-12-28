-- Azure SQL (sqldb-sdotc). Adds the dummy table to the control table, or switches it on again.
IF NOT EXISTS (SELECT 1 FROM ctl.ingestion_config WHERE table_name = 'zz_test_table')
    INSERT INTO ctl.ingestion_config (
        table_name, source_container, source_folder, source_file, bronze_container, bronze_folder,
        business_keys, has_mandt, load_type, expected_raw_rows, is_active)
    VALUES (
        'zz_test_table', 'landing-sap', '', 'zz_test_table.csv', 'bronze', 'sap/zz_test_table',
        'mandt,test_id', 1, 'INCREMENTAL', 3, 1);
ELSE
    UPDATE ctl.ingestion_config SET is_active = 1 WHERE table_name = 'zz_test_table';

-- Expect 20
SELECT COUNT(*) AS active_tables FROM ctl.ingestion_config WHERE is_active = 1;
