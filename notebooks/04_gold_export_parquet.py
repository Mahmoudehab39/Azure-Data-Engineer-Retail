# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold Delta to Parquet export for ADF
# MAGIC ADF Copy datasets for ADLS Gen2 do not offer a Delta format.
# MAGIC Gold Delta stays the source of truth in the gold container.
# MAGIC This notebook writes a Parquet serving copy under gold/export,
# MAGIC which ADF copies into the Azure SQL dw tables.
# MAGIC Expected: dim_customer 50, dim_product 10, dim_store 5, dim_date 29, fact_sales 30.

# COMMAND ----------

gold_base = "abfss://gold@stretailproject01.dfs.core.windows.net"

tables = ["dim_customer", "dim_product", "dim_store", "dim_date", "fact_sales"]

for name in tables:
    df = spark.read.format("delta").load(f"{gold_base}/{name}")
    print(name, df.count())
    (
        df.coalesce(1)
        .write.format("parquet")
        .mode("overwrite")
        .save(f"{gold_base}/export/{name}")
    )

print("gold parquet export done")
