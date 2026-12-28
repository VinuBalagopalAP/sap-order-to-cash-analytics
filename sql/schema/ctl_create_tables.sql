-- Schema ctl: control table and log table for pl_ingest_sap_bronze.
-- Rebuilt on 28 Dec 2026 from the live tables in sqldb-sdotc; not the original script, which dropped and recreated the control table.
-- Safe to run again: it creates only what is missing and never changes or deletes existing rows.
-- Afterwards run procedures/usp_log_ingestion.sql. The mandt keys and load types are already included.
IF SCHEMA_ID('ctl') IS NULL
    EXEC('CREATE SCHEMA ctl');
GO

-- One row per SAP table to load
IF OBJECT_ID('ctl.ingestion_config') IS NULL
    CREATE TABLE ctl.ingestion_config (
        config_id         INT             IDENTITY(1,1) NOT NULL PRIMARY KEY,
        table_name        VARCHAR(50)     NOT NULL UNIQUE,
        source_container  VARCHAR(100)    NOT NULL,
        source_folder     VARCHAR(200)    NOT NULL,
        source_file       VARCHAR(100)    NOT NULL,
        bronze_container  VARCHAR(100)    NOT NULL,
        bronze_folder     VARCHAR(200)    NOT NULL,
        business_keys     VARCHAR(200)    NOT NULL,
        has_mandt         BIT             NOT NULL,
        watermark_col     VARCHAR(50)     NOT NULL DEFAULT 'recordstamp',
        last_watermark    VARCHAR(50)     NOT NULL DEFAULT '1900-01-01 00:00:00',
        load_type         VARCHAR(20)     NOT NULL DEFAULT 'FULL',
        expected_raw_rows INT             NULL,
        is_active         BIT             NOT NULL DEFAULT 1,
        created_at        DATETIME2(7)    NOT NULL DEFAULT SYSUTCDATETIME(),
        updated_at        DATETIME2(7)    NOT NULL DEFAULT SYSUTCDATETIME()
    );
GO

-- One row per table and pipeline run
IF OBJECT_ID('ctl.ingestion_log') IS NULL
    CREATE TABLE ctl.ingestion_log (
        log_id            BIGINT          IDENTITY(1,1) NOT NULL PRIMARY KEY,
        pipeline_run_id   VARCHAR(100)    NOT NULL,
        table_name        VARCHAR(50)     NOT NULL,
        load_type         VARCHAR(20)     NOT NULL,
        rows_read         BIGINT          NULL,
        rows_copied       BIGINT          NULL,
        status            VARCHAR(30)     NOT NULL,
        error_message     NVARCHAR(MAX)   NULL,
        started_at        DATETIME2(7)    NULL,
        logged_at         DATETIME2(7)    NOT NULL DEFAULT SYSUTCDATETIME()
    );
GO

-- knvv and mvke are inactive until their files arrive
INSERT INTO ctl.ingestion_config (
    table_name, source_container, source_folder, source_file, bronze_container, bronze_folder, business_keys,
    has_mandt, watermark_col, last_watermark, load_type, expected_raw_rows, is_active)
SELECT v.table_name, v.source_container, v.source_folder, v.source_file, v.bronze_container, v.bronze_folder, v.business_keys,
    v.has_mandt, v.watermark_col, v.last_watermark, v.load_type, v.expected_raw_rows, v.is_active
FROM (VALUES
    (1, 'vbak', 'landing-sap', '', 'vbak.csv', 'bronze', 'sap/vbak', 'mandt,vbeln', 1, 'recordstamp', '1900-01-01 00:00:00', 'FULL', 39910, 1),
    (2, 'vbap', 'landing-sap', '', 'vbap.csv', 'bronze', 'sap/vbap', 'mandt,vbeln,posnr', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 67429, 1),
    (3, 'likp', 'landing-sap', '', 'likp.csv', 'bronze', 'sap/likp', 'mandt,vbeln', 1, 'recordstamp', '1900-01-01 00:00:00', 'FULL', 100124, 1),
    (4, 'lips', 'landing-sap', '', 'lips.csv', 'bronze', 'sap/lips', 'mandt,vbeln,posnr', 1, 'recordstamp', '1900-01-01 00:00:00', 'FULL', 114864, 1),
    (5, 'vbrk', 'landing-sap', '', 'vbrk.csv', 'bronze', 'sap/vbrk', 'mandt,vbeln', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 89692, 1),
    (6, 'vbrp', 'landing-sap', '', 'vbrp.csv', 'bronze', 'sap/vbrp', 'mandt,vbeln,posnr', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 119282, 1),
    (7, 'vbfa', 'landing-sap', '', 'vbfa.csv', 'bronze', 'sap/vbfa', 'mandt,vbelv,posnv,vbeln,posnn,vbtyp_n', 1, 'recordstamp', '1900-01-01 00:00:00', 'FULL', 251109, 1),
    (8, 'kna1', 'landing-sap', '', 'kna1.csv', 'bronze', 'sap/kna1', 'mandt,kunnr', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 20209, 1),
    (9, 'mara', 'landing-sap', '', 'mara.csv', 'bronze', 'sap/mara', 'mandt,matnr', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 23897, 1),
    (10, 'makt', 'landing-sap', '', 'makt.csv', 'bronze', 'sap/makt', 'mandt,matnr,spras', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 117442, 1),
    (11, 'tcurr', 'landing-sap', '', 'tcurr.csv', 'bronze', 'sap/tcurr', 'mandt,kurst,fcurr,tcurr,gdatu', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 157465, 1),
    (12, 'tcurf', 'landing-sap', '', 'tcurf.csv', 'bronze', 'sap/tcurf', 'mandt,kurst,fcurr,tcurr,gdatu', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 6872, 1),
    (13, 'tcurx', 'landing-sap', '', 'tcurx.csv', 'bronze', 'sap/tcurx', 'currkey', 0, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 64, 1),
    (14, 'tvko', 'landing-sap', '', 'tvko.csv', 'bronze', 'sap/tvko', 'mandt,vkorg', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 30, 1),
    (15, 'tvkot', 'landing-sap', '', 'tvkot.csv', 'bronze', 'sap/tvkot', 'mandt,spras,vkorg', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 37, 1),
    (16, 'tvtw', 'landing-sap', '', 'tvtw.csv', 'bronze', 'sap/tvtw', 'mandt,vtweg', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 19, 1),
    (17, 'tvtwt', 'landing-sap', '', 'tvtwt.csv', 'bronze', 'sap/tvtwt', 'mandt,spras,vtweg', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 32, 1),
    (18, 't023t', 'landing-sap', '', 't023t.csv', 'bronze', 'sap/t023t', 'mandt,spras,matkl', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 7322, 1),
    (19, 't134t', 'landing-sap', '', 't134t.csv', 'bronze', 'sap/t134t', 'mandt,spras,mtart', 1, 'recordstamp', '1900-01-01 00:00:00', 'INCREMENTAL', 2298, 1),
    (20, 'knvv', 'landing-sap', '', 'knvv.csv', 'bronze', 'sap/knvv', 'mandt,kunnr,vkorg,vtweg,spart', 1, 'recordstamp', '1900-01-01 00:00:00', 'FULL', NULL, 0),
    (21, 'mvke', 'landing-sap', '', 'mvke.csv', 'bronze', 'sap/mvke', 'mandt,matnr,vkorg,vtweg', 1, 'recordstamp', '1900-01-01 00:00:00', 'FULL', NULL, 0)
) AS v (sort_order, table_name, source_container, source_folder, source_file, bronze_container, bronze_folder, business_keys, has_mandt, watermark_col, last_watermark, load_type, expected_raw_rows, is_active)
WHERE NOT EXISTS (SELECT 1 FROM ctl.ingestion_config c WHERE c.table_name = v.table_name)
ORDER BY v.sort_order;
