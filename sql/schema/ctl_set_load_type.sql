-- ctl.ingestion_config: how 00b_bronze_incremental loads each table. Safe to run again.
-- FULL where recordstamp is not reliable (vbak, likp, lips, vbfa) or not yet checked (knvv, mvke).
UPDATE ctl.ingestion_config
SET load_type = CASE WHEN table_name IN ('vbak', 'likp', 'lips', 'vbfa', 'knvv', 'mvke')
                     THEN 'FULL' ELSE 'INCREMENTAL' END,
    updated_at = SYSUTCDATETIME();

SELECT table_name, bronze_folder, load_type, is_active
FROM ctl.ingestion_config
ORDER BY config_id;
