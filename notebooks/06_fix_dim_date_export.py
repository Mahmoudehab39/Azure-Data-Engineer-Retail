# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Fix dim_date incremental export
# MAGIC Gold dim_date already has the 5 new July 2025 dates (34 rows total),
# MAGIC but the Parquet export under gold/export_incremental/dim_date is empty.
# MAGIC Cause: the export write re-evaluated a lazy anti-join after the Delta append.
# MAGIC This notebook re-exports only the new dates from Gold Delta.
# MAGIC Expected: exported dim_date rows 5, parquet read back 5.

# COMMAND ----------

from pyspark.sql import functions as F

gold_base = "abfss://gold@stretailproject01.dfs.core.windows.net"

dim_date = spark.read.format("delta").load(f"{gold_base}/dim_date")
print("gold dim_date total", dim_date.count())

new_dim_date = dim_date.filter(F.col("date_key") > 20250608).orderBy("date")
print("new dim_date rows to export", new_dim_date.count())
new_dim_date.show()

# COMMAND ----------

(
    new_dim_date.coalesce(1)
    .write.format("parquet")
    .mode("overwrite")
    .save(f"{gold_base}/export_incremental/dim_date")
)

exported = spark.read.parquet(f"{gold_base}/export_incremental/dim_date")
print("exported parquet rows read back", exported.count())
exported.show()
