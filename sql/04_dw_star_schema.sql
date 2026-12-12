-- ============================================================
-- Azure Retail Project - Step 7
-- Star Schema tables in Azure SQL, schema dw
-- Database: retaildb
-- Run in Portal Query Editor, one block at a time.
-- Expected counts after Block 1 and Block 3: all tables 0 rows.
-- Data load from Gold Delta happens after this, through ADF.
-- ============================================================

-- Block 1: dimension and fact tables
CREATE TABLE dw.dim_customer (
    customer_key INT PRIMARY KEY,
    customer_id INT NOT NULL UNIQUE,
    first_name NVARCHAR(100),
    last_name NVARCHAR(100),
    full_name NVARCHAR(200),
    email NVARCHAR(200),
    phone NVARCHAR(50),
    city NVARCHAR(100),
    registration_date DATE,
    source_system NVARCHAR(50),
    gold_processed_at DATETIME2
);
GO

CREATE TABLE dw.dim_product (
    product_key INT PRIMARY KEY,
    product_id INT NOT NULL UNIQUE,
    product_name NVARCHAR(100),
    category NVARCHAR(50),
    price DECIMAL(10,2),
    source_system NVARCHAR(50),
    gold_processed_at DATETIME2
);
GO

CREATE TABLE dw.dim_store (
    store_key INT PRIMARY KEY,
    store_id INT NOT NULL UNIQUE,
    store_name NVARCHAR(100),
    location NVARCHAR(100),
    source_system NVARCHAR(50),
    gold_processed_at DATETIME2
);
GO

CREATE TABLE dw.dim_date (
    date_key INT PRIMARY KEY,
    [date] DATE NOT NULL UNIQUE,
    [year] INT,
    [month] INT,
    month_name NVARCHAR(20),
    [quarter] INT,
    [day] INT,
    day_name NVARCHAR(20),
    gold_processed_at DATETIME2
);
GO

CREATE TABLE dw.fact_sales (
    transaction_id INT PRIMARY KEY,
    customer_key INT NOT NULL REFERENCES dw.dim_customer(customer_key),
    product_key INT NOT NULL REFERENCES dw.dim_product(product_key),
    store_key INT NOT NULL REFERENCES dw.dim_store(store_key),
    date_key INT NOT NULL REFERENCES dw.dim_date(date_key),
    transaction_date DATE,
    quantity INT,
    unit_price DECIMAL(10,2),
    total_amount DECIMAL(12,2),
    source_system NVARCHAR(50),
    gold_processed_at DATETIME2
);
GO

-- Block 2: let ADF write to the dw tables
-- ADF managed identity user was created in Step 5 with db_datareader.
-- Loading Gold into dw needs db_datawriter as well.
ALTER ROLE db_datawriter ADD MEMBER [adf-retail-projectRe01];
GO

-- Block 3: verification, run LAST
-- Expected: dim_customer 0, dim_product 0, dim_store 0, dim_date 0, fact_sales 0
SELECT 'dim_customer' AS tbl, COUNT(*) AS cnt FROM dw.dim_customer
UNION ALL SELECT 'dim_product', COUNT(*) FROM dw.dim_product
UNION ALL SELECT 'dim_store', COUNT(*) FROM dw.dim_store
UNION ALL SELECT 'dim_date', COUNT(*) FROM dw.dim_date
UNION ALL SELECT 'fact_sales', COUNT(*) FROM dw.fact_sales;
GO
