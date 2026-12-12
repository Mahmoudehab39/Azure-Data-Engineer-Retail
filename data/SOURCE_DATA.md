# Source data map

- Customers (50): REST API JSON from the tutorial repository, read by ADF
  through `ls_rest_customers`:
  https://raw.githubusercontent.com/manish040596/azure-data-engineer---multi-source/refs/heads/main/customers.json
- Products (10) and Stores (5): Azure SQL source tables `src.products` and
  `src.stores`, created and populated by `sql/02_sql_source_fixed.sql`.
- Transactions (30 + 5 incremental): `data/transactions.csv` and
  `data/transactions_batch2.csv`, uploaded to the ADLS `landing` container
  and ingested by ADF into Bronze.
