# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Incremental Silver and Gold
# MAGIC Process only transactions with transaction_id greater than the watermark.
# MAGIC First run expected: watermark 30 -> 35, new valid rows 5,
# MAGIC silver transactions 30 -> 35, gold fact_sales 30 -> 35, dim_date 29 -> 34.
# MAGIC Running the same batch again expected: new valid rows 0, counts unchanged.

# COMMAND ----------

from pyspark.sql import functions as F

bronze_base = "abfss://bronze@stretailproject01.dfs.core.windows.net"
silver_base = "abfss://silver@stretailproject01.dfs.core.windows.net"
gold_base = "abfss://gold@stretailproject01.dfs.core.windows.net"

watermark_path = f"{silver_base}/control/watermark"

silver_transactions_before = spark.read.format("delta").load(f"{silver_base}/transactions")
gold_fact_before = spark.read.format("delta").load(f"{gold_base}/fact_sales")
gold_dim_date_before = spark.read.format("delta").load(f"{gold_base}/dim_date")

print("silver transactions before", silver_transactions_before.count())
print("gold fact_sales before", gold_fact_before.count())
print("gold dim_date before", gold_dim_date_before.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Watermark
# MAGIC The watermark is the last transaction_id processed successfully.
# MAGIC On the first incremental run it starts from the maximum id already in Silver.

# COMMAND ----------

try:
    watermark_df = spark.read.format("delta").load(watermark_path)
    watermark_before = watermark_df.select(F.max("last_transaction_id")).collect()[0][0]
except Exception:
    watermark_before = silver_transactions_before.select(F.max("transaction_id")).collect()[0][0]
    (
        spark.createDataFrame(
            [("transactions_incremental", int(watermark_before))],
            ["pipeline_name", "last_transaction_id"],
        )
        .withColumn("updated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .save(watermark_path)
    )

print("watermark before", watermark_before)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Batch 2 from Bronze and keep only new rows

# COMMAND ----------

batch2_bronze = spark.read.parquet(
    f"{bronze_base}/csv/transactions_batch2/transactions_batch2.parquet"
)

batch2_clean = (
    batch2_bronze
    .withColumn("transaction_id", F.col("transaction_id").cast("int"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("store_id", F.col("store_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("transaction_date", F.to_date(F.col("transaction_date")))
    .dropDuplicates(["transaction_id"])
)

batch2_new = batch2_clean.filter(F.col("transaction_id") > watermark_before)

print("batch2 rows in bronze", batch2_clean.count())
print("batch2 new rows after watermark", batch2_new.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate new rows against Silver dimensions

# COMMAND ----------

customers = spark.read.format("delta").load(f"{silver_base}/customers")
products = spark.read.format("delta").load(f"{silver_base}/products")
stores = spark.read.format("delta").load(f"{silver_base}/stores")

customer_ids = customers.select(F.col("customer_id").alias("valid_customer_id"))
product_ids = products.select(F.col("product_id").alias("valid_product_id"))
store_ids = stores.select(F.col("store_id").alias("valid_store_id"))

batch2_checked = (
    batch2_new
    .join(customer_ids, batch2_new.customer_id == customer_ids.valid_customer_id, "left")
    .join(product_ids, batch2_new.product_id == product_ids.valid_product_id, "left")
    .join(store_ids, batch2_new.store_id == store_ids.valid_store_id, "left")
)

new_valid = (
    batch2_checked
    .filter(
        F.col("transaction_id").isNotNull()
        & F.col("valid_customer_id").isNotNull()
        & F.col("valid_product_id").isNotNull()
        & F.col("valid_store_id").isNotNull()
        & (F.col("quantity") > 0)
        & F.col("transaction_date").isNotNull()
    )
    .select(
        "transaction_id",
        "customer_id",
        "product_id",
        "store_id",
        "quantity",
        "transaction_date",
    )
    .withColumn("source_system", F.lit("Blob CSV"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

new_quarantine = (
    batch2_checked
    .filter(
        F.col("transaction_id").isNull()
        | F.col("valid_customer_id").isNull()
        | F.col("valid_product_id").isNull()
        | F.col("valid_store_id").isNull()
        | (F.col("quantity") <= 0)
        | F.col("quantity").isNull()
        | F.col("transaction_date").isNull()
    )
    .select(
        "transaction_id",
        "customer_id",
        "product_id",
        "store_id",
        "quantity",
        "transaction_date",
    )
    .withColumn("rejection_reason", F.lit("missing foreign key or quantity is not greater than 0 or transaction_date is invalid"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

new_valid_count = new_valid.count()
new_quarantine_count = new_quarantine.count()

print("new valid rows", new_valid_count)
print("new quarantine rows", new_quarantine_count)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Append new rows to Silver and Gold, export only new rows for SQL
# MAGIC If there are no new valid rows, nothing is appended and the watermark does not move.

# COMMAND ----------

if new_valid_count > 0:
    new_valid.write.format("delta").mode("append").save(f"{silver_base}/transactions")

    if new_quarantine_count > 0:
        new_quarantine.write.format("delta").mode("append").save(
            f"{silver_base}/quarantine/transactions"
        )

    dim_customer = spark.read.format("delta").load(f"{gold_base}/dim_customer")
    dim_product = spark.read.format("delta").load(f"{gold_base}/dim_product")
    dim_store = spark.read.format("delta").load(f"{gold_base}/dim_store")
    dim_date_existing = spark.read.format("delta").load(f"{gold_base}/dim_date")

    new_dim_date = (
        new_valid
        .select(F.col("transaction_date").alias("date"))
        .dropDuplicates(["date"])
        .join(dim_date_existing.select("date"), on="date", how="left_anti")
        .withColumn("date_key", F.date_format(F.col("date"), "yyyyMMdd").cast("int"))
        .withColumn("year", F.year(F.col("date")))
        .withColumn("month", F.month(F.col("date")))
        .withColumn("month_name", F.date_format(F.col("date"), "MMMM"))
        .withColumn("quarter", F.quarter(F.col("date")))
        .withColumn("day", F.dayofmonth(F.col("date")))
        .withColumn("day_name", F.date_format(F.col("date"), "EEEE"))
        .select("date_key", "date", "year", "month", "month_name", "quarter", "day", "day_name")
        .withColumn("gold_processed_at", F.current_timestamp())
    )

    # Cache before appending: new_dim_date is a lazy anti-join against dim_date.
    # Without caching, the export write re-evaluates the anti-join after the
    # append, finds the new dates already in dim_date, and exports 0 rows.
    new_dim_date = new_dim_date.cache()
    print("new dim_date rows", new_dim_date.count())

    new_dim_date.write.format("delta").mode("append").save(f"{gold_base}/dim_date")
    (
        new_dim_date.coalesce(1)
        .write.format("parquet")
        .mode("overwrite")
        .save(f"{gold_base}/export_incremental/dim_date")
    )

    new_fact = (
        new_valid.alias("t")
        .join(dim_customer.alias("c"), F.col("t.customer_id") == F.col("c.customer_id"), "inner")
        .join(dim_product.alias("p"), F.col("t.product_id") == F.col("p.product_id"), "inner")
        .join(dim_store.alias("s"), F.col("t.store_id") == F.col("s.store_id"), "inner")
        .select(
            F.col("t.transaction_id"),
            F.col("c.customer_key"),
            F.col("p.product_key"),
            F.col("s.store_key"),
            F.date_format(F.col("t.transaction_date"), "yyyyMMdd").cast("int").alias("date_key"),
            F.col("t.transaction_date"),
            F.col("t.quantity"),
            F.col("p.price").alias("unit_price"),
            (F.col("t.quantity") * F.col("p.price")).cast("decimal(12,2)").alias("total_amount"),
            F.col("t.source_system"),
        )
        .withColumn("gold_processed_at", F.current_timestamp())
    )

    print("new fact_sales rows", new_fact.count())

    new_fact.write.format("delta").mode("append").save(f"{gold_base}/fact_sales")
    (
        new_fact.coalesce(1)
        .write.format("parquet")
        .mode("overwrite")
        .save(f"{gold_base}/export_incremental/fact_sales")
    )

    watermark_after = new_valid.select(F.max("transaction_id")).collect()[0][0]

    (
        spark.createDataFrame(
            [("transactions_incremental", int(watermark_after))],
            ["pipeline_name", "last_transaction_id"],
        )
        .withColumn("updated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .save(watermark_path)
    )

    print("watermark after", watermark_after)
else:
    print("no new valid rows, nothing appended")
    print("watermark after", watermark_before)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify counts after

# COMMAND ----------

print("silver transactions after", spark.read.format("delta").load(f"{silver_base}/transactions").count())
print("gold fact_sales after", spark.read.format("delta").load(f"{gold_base}/fact_sales").count())
print("gold dim_date after", spark.read.format("delta").load(f"{gold_base}/dim_date").count())
print(
    "watermark stored",
    spark.read.format("delta").load(watermark_path).select(F.max("last_transaction_id")).collect()[0][0],
)

# COMMAND ----------

# Return the number of new valid rows to ADF.
# The master pipeline If Condition uses this value to decide
# whether to run the Gold-to-SQL incremental load.
dbutils.notebook.exit(str(new_valid_count))
