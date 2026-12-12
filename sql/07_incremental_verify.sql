-- ============================================================
-- Azure Retail Project - Step 8 final verification
-- Database: retaildb, schema dw
-- Run in Portal Query Editor, one block at a time.
-- ============================================================

-- Block 1: row counts
-- Expected: dim_customer 50, dim_product 10, dim_store 5, dim_date 34, fact_sales 35
SELECT 'dim_customer' AS tbl, COUNT(*) AS cnt FROM dw.dim_customer
UNION ALL SELECT 'dim_product', COUNT(*) FROM dw.dim_product
UNION ALL SELECT 'dim_store', COUNT(*) FROM dw.dim_store
UNION ALL SELECT 'dim_date', COUNT(*) FROM dw.dim_date
UNION ALL SELECT 'fact_sales', COUNT(*) FROM dw.fact_sales;
GO

-- Block 2: fact totals after Batch 2
-- Expected: total_quantity 113, total_amount 147208.74
SELECT
    SUM(quantity) AS total_quantity,
    SUM(total_amount) AS total_amount
FROM dw.fact_sales;
GO

-- Block 3: join fact to all dimensions
-- Expected: joined_rows 35, total_quantity 113, total_amount 147208.74
SELECT
    COUNT(*) AS joined_rows,
    SUM(f.quantity) AS total_quantity,
    SUM(f.total_amount) AS total_amount
FROM dw.fact_sales AS f
JOIN dw.dim_customer AS c ON f.customer_key = c.customer_key
JOIN dw.dim_product AS p ON f.product_key = p.product_key
JOIN dw.dim_store AS s ON f.store_key = s.store_key
JOIN dw.dim_date AS d ON f.date_key = d.date_key;
GO
