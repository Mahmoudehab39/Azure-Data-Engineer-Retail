-- ============================================================
-- Azure Retail Project - Step 8 diagnosis
-- Fact insert failed on FK to dw.dim_date(date_key).
-- Check what actually landed in SQL before rerunning anything.
-- ============================================================

-- Block 1: counts
SELECT 'dim_date' AS tbl, COUNT(*) AS cnt FROM dw.dim_date
UNION ALL SELECT 'fact_sales', COUNT(*) FROM dw.fact_sales;
GO

-- Block 2: latest dates in dim_date
SELECT TOP 10 date_key, [date], [year], [month], [day]
FROM dw.dim_date
ORDER BY [date] DESC;
GO

-- Block 3: latest fact rows
SELECT TOP 10 transaction_id, date_key, transaction_date, quantity, total_amount
FROM dw.fact_sales
ORDER BY transaction_id DESC;
GO
