-- ============================================================
-- Azure Retail Project — Step 2 (DO NOT RUN YET)
-- Source tables, FIXED version of the tutorial SQL
-- Database: retaildb (Free SQL) — Schema: src
-- Run this ONLY in Step 2, one block at a time, in SSMS
-- and report the last line before running the next block.
-- ============================================================
-- 3-SOURCE MAP (approved 2026-11-28 13:57):
-- 1) Azure SQL DB: products (10) + stores (5) — THIS FILE
-- 2) REST API (GitHub raw customers.json): customers (50)
--    — NOT in this file, comes via ADF in the ingestion step
-- 3) Blob CSV: transactions (30) — in transactions.csv,
--    NOT in this file, comes via ADF in the ingestion step
-- Fixes vs the original SCRIPT SQL.txt:
-- 1) Original transactions table had double commas: INT,, -> INT,
--    but transactions is no longer a SQL table at all.
-- 2) Original had NO customers table in SQL — correct, customers
--    are an API source, not a SQL source.
-- Expected counts after this file: products 10, stores 5.
-- ============================================================

-- Block 1: schemas
CREATE SCHEMA src;
GO
CREATE SCHEMA dw;
GO

-- Block 2: products (10 rows)
CREATE TABLE src.products (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(100),
    category VARCHAR(50),
    price DECIMAL(10,2)
);
GO

INSERT INTO src.products VALUES
(1, 'Wireless Mouse', 'Electronics', 799.99),
(2, 'Bluetooth Speaker', 'Electronics', 1299.49),
(3, 'Yoga Mat', 'Fitness', 499.00),
(4, 'Laptop Stand', 'Accessories', 999.99),
(5, 'Notebook Set', 'Stationery', 149.00),
(6, 'Water Bottle', 'Fitness', 299.00),
(7, 'Smartwatch', 'Electronics', 4999.00),
(8, 'Desk Organizer', 'Accessories', 399.00),
(9, 'Dumbbell Set', 'Fitness', 1999.00),
(10, 'Pen Drive 32GB', 'Electronics', 599.00);
GO

-- Block 3: stores (5 rows)
CREATE TABLE src.stores (
    store_id INT PRIMARY KEY,
    store_name VARCHAR(100),
    location VARCHAR(100)
);
GO

INSERT INTO src.stores VALUES
(1, 'City Mall Store', 'Mumbai'),
(2, 'High Street Store', 'Delhi'),
(3, 'Tech World Outlet', 'Bangalore'),
(4, 'Downtown Mini Store', 'Pune'),
(5, 'Mega Plaza', 'Chennai');
GO

-- Block 4: verification — run this LAST in Step 2
-- Expected: products 10, stores 5
SELECT 'products' AS tbl, COUNT(*) AS cnt FROM src.products
UNION ALL SELECT 'stores', COUNT(*) FROM src.stores;
GO
