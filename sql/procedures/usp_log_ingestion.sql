-- ctl.usp_log_ingestion: adds one row to ctl.ingestion_log for each table copied by pl_ingest_sap_bronze.
-- Called by Log_Ingestion_Success and Log_Ingestion_Failure.
-- Copied from sqldb-sdotc on 28 Dec 2026. Only change: CREATE is now CREATE OR ALTER, so it is safe to run again.
CREATE OR ALTER PROCEDURE ctl.usp_log_ingestion
    @pipeline_run_id VARCHAR(100),
    @table_name      VARCHAR(50),
    @load_type       VARCHAR(20),
    @rows_read       BIGINT = NULL,
    @rows_copied     BIGINT = NULL,
    @status          VARCHAR(30),
    @error_message   NVARCHAR(MAX) = NULL,
    @started_at      DATETIME2 = NULL
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO ctl.ingestion_log (
        pipeline_run_id, table_name, load_type,
        rows_read, rows_copied, status, error_message, started_at
    )
    VALUES (
        @pipeline_run_id, @table_name, @load_type,
        @rows_read, @rows_copied, @status, @error_message, @started_at
    );
END
