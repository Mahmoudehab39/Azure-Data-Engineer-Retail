-- ============================================================
-- Azure Retail Project - Step 9
-- Audit insert statements for pl_master_orchestration
-- Paste each block into its ADF Script activity, one at a time.
-- ============================================================

-- Block 1: Log_Start activity
INSERT INTO dw.etl_audit_log
    (pipeline_name, stage_name, source_name, rows_read, rows_written, status)
VALUES
    ('pl_master_orchestration', 'Master', 'ADF', NULL, NULL, 'Started');
GO

-- Block 2: Log_Success activity
INSERT INTO dw.etl_audit_log
    (pipeline_name, stage_name, source_name, rows_read, rows_written, status, end_time)
SELECT
    'pl_master_orchestration',
    'Master',
    'dw.fact_sales',
    COUNT(*),
    COUNT(*),
    'Succeeded',
    SYSDATETIME()
FROM dw.fact_sales;
GO

-- Block 3: Log_Failure activity
INSERT INTO dw.etl_audit_log
    (pipeline_name, stage_name, source_name, rows_read, rows_written, status, end_time, error_message)
VALUES
    ('pl_master_orchestration', 'Master', 'ADF', NULL, NULL, 'Failed', SYSDATETIME(), 'Master pipeline stage failed, check ADF Monitor');
GO
