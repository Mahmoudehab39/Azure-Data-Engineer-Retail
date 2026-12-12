# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze to Silver
# MAGIC Clean and validate the 4 Bronze tables, write valid rows as Delta to Silver,
# MAGIC and write rejected rows to Quarantine with a rejection reason.
# MAGIC Expected from the verified source data:
# MAGIC products 10 valid / 0 quarantine, stores 5 / 0, customers 50 / 0, transactions 30 / 0.

# COMMAND ----------

from pyspark.sql import functions as F

bronze_base = "abfss://bronze@stretailproject01.dfs.core.windows.net"
silver_base = "abfss://silver@stretailproject01.dfs.core.windows.net"

products_bronze = spark.read.parquet(f"{bronze_base}/sql/products/products.parquet")
stores_bronze = spark.read.parquet(f"{bronze_base}/sql/stores/stores.parquet")
customers_bronze = spark.read.parquet(f"{bronze_base}/api/customers/customers.parquet")
transactions_bronze = spark.read.parquet(f"{bronze_base}/csv/transactions/transactions.parquet")

print("bronze products", products_bronze.count())
print("bronze stores", stores_bronze.count())
print("bronze customers", customers_bronze.count())
print("bronze transactions", transactions_bronze.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Products
# MAGIC Rules: product_id is not null, price is greater than 0, no duplicate product_id.

# COMMAND ----------

products_clean = (
    products_bronze
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("product_name", F.trim(F.col("product_name")))
    .withColumn("category", F.trim(F.col("category")))
    .withColumn("price", F.col("price").cast("decimal(10,2)"))
    .dropDuplicates(["product_id"])
)

products_valid = (
    products_clean
    .filter(F.col("product_id").isNotNull() & (F.col("price") > 0))
    .withColumn("source_system", F.lit("Azure SQL"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

products_quarantine = (
    products_clean
    .filter(F.col("product_id").isNull() | (F.col("price") <= 0) | F.col("price").isNull())
    .withColumn("rejection_reason", F.lit("product_id is null or price is not greater than 0"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

print("silver products valid", products_valid.count())
print("silver products quarantine", products_quarantine.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stores
# MAGIC Rules: store_id is not null, no duplicate store_id.

# COMMAND ----------

stores_clean = (
    stores_bronze
    .withColumn("store_id", F.col("store_id").cast("int"))
    .withColumn("store_name", F.trim(F.col("store_name")))
    .withColumn("location", F.trim(F.col("location")))
    .dropDuplicates(["store_id"])
)

stores_valid = (
    stores_clean
    .filter(F.col("store_id").isNotNull())
    .withColumn("source_system", F.lit("Azure SQL"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

stores_quarantine = (
    stores_clean
    .filter(F.col("store_id").isNull())
    .withColumn("rejection_reason", F.lit("store_id is null"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

print("silver stores valid", stores_valid.count())
print("silver stores quarantine", stores_quarantine.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customers
# MAGIC Rules: customer_id is not null, email contains @, registration_date is a valid date,
# MAGIC no duplicate customer_id. Email is trimmed and lowercased.

# COMMAND ----------

customers_clean = (
    customers_bronze
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("first_name", F.trim(F.col("first_name")))
    .withColumn("last_name", F.trim(F.col("last_name")))
    .withColumn("email", F.lower(F.trim(F.col("email"))))
    .withColumn("phone", F.trim(F.col("phone")))
    .withColumn("city", F.trim(F.col("city")))
    .withColumn("registration_date", F.to_date(F.col("registration_date")))
    .dropDuplicates(["customer_id"])
)

customers_valid = (
    customers_clean
    .filter(
        F.col("customer_id").isNotNull()
        & F.col("email").contains("@")
        & F.col("registration_date").isNotNull()
    )
    .withColumn("source_system", F.lit("REST API"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

customers_quarantine = (
    customers_clean
    .filter(
        F.col("customer_id").isNull()
        | ~F.col("email").contains("@")
        | F.col("registration_date").isNull()
    )
    .withColumn("rejection_reason", F.lit("customer_id is null or email is invalid or registration_date is invalid"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

print("silver customers valid", customers_valid.count())
print("silver customers quarantine", customers_quarantine.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transactions
# MAGIC Bronze transactions are all strings because the source was a CSV file.
# MAGIC Silver casts ids and quantity to int and transaction_date to date.
# MAGIC Rules: ids are not null, quantity is greater than 0, transaction_date is a valid date,
# MAGIC and customer_id, product_id, store_id exist in the Silver dimension tables.

# COMMAND ----------

transactions_clean = (
    transactions_bronze
    .withColumn("transaction_id", F.col("transaction_id").cast("int"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("store_id", F.col("store_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("transaction_date", F.to_date(F.col("transaction_date")))
    .dropDuplicates(["transaction_id"])
)

customer_ids = customers_valid.select(F.col("customer_id").alias("valid_customer_id"))
product_ids = products_valid.select(F.col("product_id").alias("valid_product_id"))
store_ids = stores_valid.select(F.col("store_id").alias("valid_store_id"))

transactions_checked = (
    transactions_clean
    .join(customer_ids, transactions_clean.customer_id == customer_ids.valid_customer_id, "left")
    .join(product_ids, transactions_clean.product_id == product_ids.valid_product_id, "left")
    .join(store_ids, transactions_clean.store_id == store_ids.valid_store_id, "left")
)

transactions_valid = (
    transactions_checked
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

transactions_quarantine = (
    transactions_checked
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

print("silver transactions valid", transactions_valid.count())
print("silver transactions quarantine", transactions_quarantine.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Silver Delta tables and Quarantine
# MAGIC First load uses overwrite. Incremental load is Step 8.

# COMMAND ----------

products_valid.write.format("delta").mode("overwrite").save(f"{silver_base}/products")
stores_valid.write.format("delta").mode("overwrite").save(f"{silver_base}/stores")
customers_valid.write.format("delta").mode("overwrite").save(f"{silver_base}/customers")
transactions_valid.write.format("delta").mode("overwrite").save(f"{silver_base}/transactions")

products_quarantine.write.format("delta").mode("overwrite").save(f"{silver_base}/quarantine/products")
stores_quarantine.write.format("delta").mode("overwrite").save(f"{silver_base}/quarantine/stores")
customers_quarantine.write.format("delta").mode("overwrite").save(f"{silver_base}/quarantine/customers")
transactions_quarantine.write.format("delta").mode("overwrite").save(f"{silver_base}/quarantine/transactions")

print("silver write done")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Silver back and verify counts

# COMMAND ----------

for name in ["products", "stores", "customers", "transactions"]:
    df = spark.read.format("delta").load(f"{silver_base}/{name}")
    print("silver", name, df.count())
    df.printSchema()

for name in ["products", "stores", "customers", "transactions"]:
    df = spark.read.format("delta").load(f"{silver_base}/quarantine/{name}")
    print("quarantine", name, df.count())
