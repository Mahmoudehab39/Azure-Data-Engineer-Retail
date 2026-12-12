-- ============================================================
-- Azure Retail Project - Step 9
-- Audit log table in Azure SQL, schema dw
-- Database: retaildb
-- Run in Portal Query Editor, one block at a time.
-- ============================================================

-- Block 1: audit log table
CREATE TABLE dw.etl_audit_log (
    audit_id INT IDENTITY(1,1) PRIMARY KEY,
    pipeline_name NVARCHAR(100) NOT NULL,
    stage_name NVARCHAR(100) NOT NULL,
    source_name NVARCHAR(100),
    rows_read INT,
    rows_written INT,
    status NVARCHAR(20) NOT NULL,
    start_time DATETIME2 NOT NULL DEFAULT SYSDATETIME(),
    end_time DATETIME2,
    error_message NVARCHAR(1000)
);
GO

-- Block 2: verification, run LAST
-- Expected: audit_rows 0
SELECT COUNT(*) AS audit_rows FROM dw.etl_audit_log;
GO
