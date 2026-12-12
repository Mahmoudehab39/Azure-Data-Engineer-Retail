# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze check
# MAGIC Read the 4 Bronze Parquet files written by ADF in Step 5 and verify the row counts.
# MAGIC Expected: products 10, stores 5, customers 50, transactions 30.

# COMMAND ----------

bronze_base = "abfss://bronze@stretailproject01.dfs.core.windows.net"

paths = {
    "products": f"{bronze_base}/sql/products/products.parquet",
    "stores": f"{bronze_base}/sql/stores/stores.parquet",
    "customers": f"{bronze_base}/api/customers/customers.parquet",
    "transactions": f"{bronze_base}/csv/transactions/transactions.parquet",
}

# COMMAND ----------

for name, path in paths.items():
    df = spark.read.parquet(path)
    print(name, df.count())
    df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Expected output
# MAGIC - products 10
# MAGIC - stores 5
# MAGIC - customers 50
# MAGIC - transactions 30
