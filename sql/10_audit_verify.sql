-- ============================================================
-- Azure Retail Project - Step 9 audit verification
-- Database: retaildb
-- Expected: 2 rows, Started then Succeeded with rows 35
-- ============================================================

SELECT
    audit_id,
    pipeline_name,
    stage_name,
    source_name,
    rows_read,
    rows_written,
    status,
    start_time,
    end_time
FROM dw.etl_audit_log
ORDER BY audit_id;
GO
