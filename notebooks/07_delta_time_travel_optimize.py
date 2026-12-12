# Databricks notebook source
# Delta Lake Time Travel + OPTIMIZE demo on Gold fact_sales.
# Expected: current fact_sales = 35 rows.
# Version 0 (first Gold load) = 30 rows, before incremental Batch 2.

# COMMAND ----------

from delta.tables import DeltaTable

gold_base = "abfss://gold@stretailproject01.dfs.core.windows.net"
fact_path = f"{gold_base}/fact_sales"

# COMMAND ----------
# 1) Show the Delta transaction history for fact_sales.
# Every write (first load, incremental append) is a new version.

history = DeltaTable.forPath(spark, fact_path).history()
display(history.select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------
# 2) Time Travel: read the table as it was at version 0.
# This is the first Gold load, before Batch 2 was appended.

fact_v0 = (
    spark.read.format("delta")
    .option("versionAsOf", 0)
    .load(fact_path)
)
print("fact_sales version 0 rows:", fact_v0.count())

# COMMAND ----------
# 3) Read the current version for comparison.

fact_current = spark.read.format("delta").load(fact_path)
print("fact_sales current rows:", fact_current.count())

# COMMAND ----------
# 4) OPTIMIZE: compact small Parquet files into larger ones.
# This improves read performance without changing the data.

optimize_result = DeltaTable.forPath(spark, fact_path).optimize().executeCompaction()
display(optimize_result)

# COMMAND ----------
# 5) Verify the data is unchanged after OPTIMIZE,
# and show the new history entry created by OPTIMIZE.

fact_after = spark.read.format("delta").load(fact_path)
print("fact_sales rows after OPTIMIZE:", fact_after.count())

history_after = DeltaTable.forPath(spark, fact_path).history()
display(history_after.select("version", "timestamp", "operation", "operationMetrics"))

print("delta time travel and optimize demo done")
