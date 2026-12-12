# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver to Gold (Star Schema)
# MAGIC Build dim_customer, dim_product, dim_store, dim_date and fact_sales
# MAGIC from the Silver Delta tables, and write them as Delta to the Gold container.
# MAGIC Expected: dim_customer 50, dim_product 10, dim_store 5,
# MAGIC dim_date 29 distinct transaction dates, fact_sales 30.
# MAGIC Expected fact totals: quantity 101, total_amount 134570.74.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

silver_base = "abfss://silver@stretailproject01.dfs.core.windows.net"
gold_base = "abfss://gold@stretailproject01.dfs.core.windows.net"

products = spark.read.format("delta").load(f"{silver_base}/products")
stores = spark.read.format("delta").load(f"{silver_base}/stores")
customers = spark.read.format("delta").load(f"{silver_base}/customers")
transactions = spark.read.format("delta").load(f"{silver_base}/transactions")

print("silver products", products.count())
print("silver stores", stores.count())
print("silver customers", customers.count())
print("silver transactions", transactions.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensions with surrogate keys
# MAGIC The surrogate key is generated in Gold. The natural id from the source is kept.

# COMMAND ----------

dim_customer = (
    customers
    .withColumn("customer_key", F.row_number().over(Window.orderBy("customer_id")))
    .select(
        "customer_key",
        "customer_id",
        "first_name",
        "last_name",
        F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias("full_name"),
        "email",
        "phone",
        "city",
        "registration_date",
        "source_system",
    )
    .withColumn("gold_processed_at", F.current_timestamp())
)

dim_product = (
    products
    .withColumn("product_key", F.row_number().over(Window.orderBy("product_id")))
    .select(
        "product_key",
        "product_id",
        "product_name",
        "category",
        "price",
        "source_system",
    )
    .withColumn("gold_processed_at", F.current_timestamp())
)

dim_store = (
    stores
    .withColumn("store_key", F.row_number().over(Window.orderBy("store_id")))
    .select(
        "store_key",
        "store_id",
        "store_name",
        "location",
        "source_system",
    )
    .withColumn("gold_processed_at", F.current_timestamp())
)

print("dim_customer", dim_customer.count())
print("dim_product", dim_product.count())
print("dim_store", dim_store.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Date dimension
# MAGIC One row per distinct transaction_date. date_key is YYYYMMDD as an integer.

# COMMAND ----------

dim_date = (
    transactions
    .select(F.col("transaction_date").alias("date"))
    .dropDuplicates(["date"])
    .withColumn("date_key", F.date_format(F.col("date"), "yyyyMMdd").cast("int"))
    .withColumn("year", F.year(F.col("date")))
    .withColumn("month", F.month(F.col("date")))
    .withColumn("month_name", F.date_format(F.col("date"), "MMMM"))
    .withColumn("quarter", F.quarter(F.col("date")))
    .withColumn("day", F.dayofmonth(F.col("date")))
    .withColumn("day_name", F.date_format(F.col("date"), "EEEE"))
    .select("date_key", "date", "year", "month", "month_name", "quarter", "day", "day_name")
    .orderBy("date")
    .withColumn("gold_processed_at", F.current_timestamp())
)

print("dim_date", dim_date.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fact sales
# MAGIC One row per transaction, with surrogate keys from the dimensions.
# MAGIC unit_price comes from dim_product price.
# MAGIC total_amount = quantity * unit_price.

# COMMAND ----------

fact_sales = (
    transactions.alias("t")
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

print("fact_sales", fact_sales.count())
fact_sales.agg(
    F.sum("quantity").alias("total_quantity"),
    F.sum("total_amount").alias("total_amount"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Gold Delta tables
# MAGIC First load uses overwrite. Incremental load is Step 8.

# COMMAND ----------

dim_customer.write.format("delta").mode("overwrite").save(f"{gold_base}/dim_customer")
dim_product.write.format("delta").mode("overwrite").save(f"{gold_base}/dim_product")
dim_store.write.format("delta").mode("overwrite").save(f"{gold_base}/dim_store")
dim_date.write.format("delta").mode("overwrite").save(f"{gold_base}/dim_date")
fact_sales.write.format("delta").mode("overwrite").save(f"{gold_base}/fact_sales")

print("gold write done")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Gold back and verify counts

# COMMAND ----------

for name in ["dim_customer", "dim_product", "dim_store", "dim_date", "fact_sales"]:
    df = spark.read.format("delta").load(f"{gold_base}/{name}")
    print("gold", name, df.count())
    df.printSchema()
