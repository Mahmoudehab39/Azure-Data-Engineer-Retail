# Azure Data Engineer Retail Project

End-to-end Azure data engineering project built from Manish's tutorial
"End-to-End Azure Data Engineering PROJECT | ADF + DATABRICKS + POWER BI",
implemented hands-on and extended with incremental loading, data quality
with quarantine, orchestration with audit logging, and Azure Key Vault.

## Architecture

- Sources: Azure SQL Database (products, stores), REST API (customers),
  Blob CSV (transactions)
- Ingestion: Azure Data Factory copy pipelines into ADLS Gen2 Bronze (Parquet)
- Transformation: Azure Databricks PySpark, Bronze to Silver with data
  quality rules and quarantine, Silver to Gold Star Schema (Delta Lake)
- Serving: Gold Delta exported to Parquet, loaded by ADF into Azure SQL
  `dw` Star Schema tables
- Incremental load: watermark-based, Batch 2 (transaction_id 31-35) loaded
  once, rerun loads 0 new rows
- Orchestration: ADF master pipeline runs Bronze incremental, then the
  Databricks incremental notebook through Managed Identity, then loads Gold
  only when new rows exist (If Condition), with success/failure audit logging
  in `dw.etl_audit_log`
- Security: Managed Identity everywhere, no secrets in code; Azure Key Vault
  stores project configuration, read by ADF through Managed Identity with
  least-privilege RBAC

## Verified numbers

- Sources: customers 50, products 10, stores 5, transactions 30
- Silver: products 10, stores 5, customers 50, transactions 30, quarantine 0
- Gold: dim_customer 50, dim_product 10, dim_store 5, dim_date 29,
  fact_sales 30
- After incremental Batch 2: fact_sales 35, dim_date 34,
  total quantity 113, total amount 147208.74, watermark 35

## Repository layout

- `notebooks/` Databricks PySpark notebooks
- `sql/` Azure SQL source, warehouse, verification, and audit scripts
- `data/` transaction CSV batches
- `.github/workflows/ci.yml` GitHub Actions CI: notebook syntax validation,
  required-file checks, transaction row-count checks, artifact upload

## Design decisions

- Gold Delta is the source of truth. ADF Copy datasets for ADLS Gen2 do not
  offer a Delta format, so Databricks exports a Parquet serving copy that ADF
  loads into Azure SQL. The Azure Databricks Delta Lake connector exists and
  reads Delta through Databricks compute; it was not chosen because the tables
  are small, the Parquet route is verified, and direct Delta reading adds cost
  and complexity at this scale. In production with large continuously updated
  Delta tables, direct Delta reading may be preferable.
- Existing interactive Databricks cluster is used by ADF orchestration for
  cost and simplicity; a new job cluster per run is the production trade-off.
- Manual trigger instead of a daily schedule, to respect a strict learning
  budget; scheduled orchestration is documented as design.

## Power BI and interactive demo

- Power BI Desktop report connected to Azure SQL `dw` Star Schema with DAX
  measures: Total Sales, Total Orders, Total Quantity, Average Order Value.
  Verified totals: sales 147208.74, orders 35, quantity 113.
- Data Quality page reads `dw.etl_audit_log`: 8 entries, Started 4,
  Succeeded 3, Failed 1.
- `dashboard.html` is an interactive browser demo of the same verified
  results, built with AI assistance for presentation. The primary report is
  Power BI; the HTML demo is not connected to Azure SQL.
- Azure Key Vault stores project configuration and is read by ADF through
  Managed Identity with least-privilege RBAC.
- Delta Lake Time Travel and OPTIMIZE were demonstrated on Gold fact_sales:
  version 0 = 30 rows, current = 35 rows, unchanged after OPTIMIZE.

## Screenshots

![Power BI Sales Dashboard](screenshots/powerbi-sales-dashboard.png)

![Power BI Data Quality](screenshots/powerbi-data-quality.png)

![ADF Master Pipeline](screenshots/adf-master-pipeline.png)

![ADF Monitor](screenshots/adf-monitor.png)

![Azure Resource Group](screenshots/azure-resource-group.png)

![ADLS Containers](screenshots/adls-containers.png)
