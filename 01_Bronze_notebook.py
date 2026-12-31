# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC
# MAGIC # 01 - Bronze Layer: Source Data Ingestion
# MAGIC
# MAGIC ## Objective
# MAGIC Ingest raw banking data into Delta tables using the Medallion Architecture.
# MAGIC
# MAGIC ## Source Datasets
# MAGIC - Customer data
# MAGIC - Account data
# MAGIC - Transaction data
# MAGIC
# MAGIC ## Processing
# MAGIC 1. Create source DataFrames.
# MAGIC 2. Load initial records into Bronze Delta tables.
# MAGIC 3. Append incoming records during incremental ingestion.
# MAGIC 4. Validate record counts.
# MAGIC
# MAGIC **Target tables:**
# MAGIC - banking.bronze.bronze_customer
# MAGIC - banking.bronze.bronze_account
# MAGIC - banking.bronze.bronze_transaction
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from delta.tables import DeltaTable
from datetime import datetime

# COMMAND ----------

customers = [
    (101, "Amit", "Pune", "Savings", "2026-12-01"),
    (102, "Priya", "Mumbai", "Current", "2026-12-02"),
    (103, "Rahul", "Delhi", "Savings", "2026-12-03"),
    (104, "Sneha", "Hyderabad", "Current", "2026-12-04"),
    (105, "Neha", "Pune", "Savings", "2026-12-05"),
    (102, "Priya Sharma", "Mumbai", "Current", "2026-12-10")
]

customer_columns = [
    "customer_id",
    "customer_name",
    "city",
    "account_type",
    "updated_at"
]

customer_df = spark.createDataFrame(
    customers, customer_columns
)

display(customer_df)

# COMMAND ----------

accounts = [
    (1001, 101, 25000.0, "ACTIVE"),
    (1002, 102, 50000.0, "ACTIVE"),
    (1003, 103, 15000.0, "CLOSED"),
    (1004, 104, 80000.0, "ACTIVE"),
    (1005, 105, 12000.0, "ACTIVE"),
    (1006, 999, 30000.0, "ACTIVE")
]

account_columns = [
    "account_id",
    "customer_id",
    "balance",
    "account_status"
]

account_df = spark.createDataFrame(
    accounts, account_columns
)

display(account_df)

# COMMAND ----------

transactions = [
    (5001, 1001, 5000.0, "CREDIT", "2026-12-01"),
    (5002, 1001, 1500.0, "DEBIT", "2026-12-02"),
    (5003, 1002, 10000.0, "CREDIT", "2026-12-03"),
    (5004, 1003, 2000.0, "DEBIT", "2026-12-04"),
    (5005, 1004, 7000.0, "CREDIT", "2026-12-05"),
    (5006, 1005, 2500.0, "DEBIT", "2026-12-06"),
    (5002, 1001, 1500.0, "DEBIT", "2026-12-02"),
    (5007, 1002, -500.0, "DEBIT", "2026-12-07"),
    (5008, 9999, 3000.0, "CREDIT", "2026-12-08")
]

transaction_columns = [
    "transaction_id",
    "account_id",
    "amount",
    "transaction_type",
    "transaction_date"
]

transaction_df = spark.createDataFrame(
    transactions, transaction_columns
)

display(transaction_df)

# COMMAND ----------

# customer_df.write.format("delta").mode("overwrite").saveAsTable("banking.bronze.bronze_customer")

# account_df.write.format("delta").mode("overwrite").saveAsTable("banking.bronze.bronze_account")

# transaction_df.write.format("delta").mode("overwrite").saveAsTable("banking.bronze.bronze_transaction")

# COMMAND ----------

print("Customer count:", spark.table("banking.bronze.bronze_customer").count())

print("Account count:", spark.table("banking.bronze.bronze_account").count())

print("Transaction count:", spark.table("banking.bronze.bronze_transaction").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Bronze Data Inspection
# MAGIC
# MAGIC Inspect the raw Bronze tables to understand the incoming source data.
# MAGIC
# MAGIC The Bronze layer preserves:
# MAGIC - Duplicate customer and transaction records.
# MAGIC - Invalid customer and account references.
# MAGIC - Negative transaction amounts.
# MAGIC
# MAGIC These records will be handled through data-quality checks in the Silver layer.

# COMMAND ----------

# MAGIC %md
# MAGIC Implement incremental ingestion into Bronze

# COMMAND ----------

incremental_customer_data = [
    (101, "Amit", "Bangalore", "Savings", "2026-12-30"),
    (106, "Riya", "Chennai", "Current", "2026-12-30")
]

incremental_customer_df = spark.createDataFrame(
    incremental_customer_data,
    customer_columns
)
incremental_customer_df = incremental_customer_df.withColumn(
    "batch_id", lit("CUSTOMER_BATCH_001")
)
display(incremental_customer_df)

# COMMAND ----------

#spark.sql("""
#ALTER TABLE banking.bronze.bronze_customer
#ADD COLUMNS (batch_id STRING)
#""")

# COMMAND ----------

existing_batch = (
    spark.table("banking.bronze.bronze_customer")
    .filter(col("batch_id") == "CUSTOMER_BATCH_001")
    .count()
)

if existing_batch > 0:
    print("Batch already exists. Skipping ingestion.")
else:
    incremental_customer_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("banking.bronze.bronze_customer")

    print("New batch ingested successfully.")

# COMMAND ----------

spark.table("banking.bronze.bronze_customer") \
    .filter(col("batch_id") == "CUSTOMER_BATCH_001") \
    .count()

# COMMAND ----------

bronze_customer = spark.table("banking.bronze.bronze_customer")

print("Total customer records:", bronze_customer.count())

display(bronze_customer.orderBy("customer_id", "updated_at"))

# COMMAND ----------

#def bronze_ingestion(source_df, target_table):
 #   incoming_count = source_df.count()

  #  source_df.write.format("delta").mode("append").saveAsTable(
   #     target_table
    #)

    #print(f"Successfully ingested {incoming_count} records into {target_table}")

# COMMAND ----------

new_account_data = [
    (1007, 106, 40000.0, "ACTIVE"),
    (1008, 101, 20000.0, "ACTIVE")
]

new_account_df = spark.createDataFrame(
    new_account_data,
    account_columns
)

new_account_df = new_account_df.withColumn(
    "batch_id", lit("ACCOUNT_BATCH_001")
)

display(new_account_df)

# COMMAND ----------

#spark.sql("""
#ALTER TABLE banking.bronze.bronze_account
#ADD COLUMNS (batch_id STRING)
#""")

# COMMAND ----------

existing_account_batch = (
    spark.table("banking.bronze.bronze_account")
    .filter(col("batch_id") == "ACCOUNT_BATCH_001")
    .count()
)

if existing_account_batch > 0:
    print("Account batch already exists. Skipping ingestion.")
else:
    new_account_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("banking.bronze.bronze_account")

    print("New account batch ingested successfully.")

# COMMAND ----------

bronze_account = spark.table("banking.bronze.bronze_account")

print("Total account records:", bronze_account.count())

display(bronze_account.orderBy("account_id"))

# COMMAND ----------

new_transaction_data = [
    (5009, 1007, 6000.0, "CREDIT", "2026-12-30"),
    (5010, 1008, 3000.0, "DEBIT", "2026-12-30")
]

new_transaction_df = spark.createDataFrame(
    new_transaction_data,
    transaction_columns
)

new_transaction_df = new_transaction_df.withColumn(
    "batch_id", lit("TRANSACTION_BATCH_001")
)

display(new_transaction_df)

# COMMAND ----------

#spark.sql("""
#ALTER TABLE banking.bronze.bronze_transaction
#ADD COLUMNS (batch_id STRING)
#""")

# COMMAND ----------

existing_transaction_batch = (
    spark.table("banking.bronze.bronze_transaction")
    .filter(col("batch_id") == "TRANSACTION_BATCH_001")
    .count()
)

if existing_transaction_batch > 0:
    print("Transaction batch already exists. Skipping ingestion.")
else:
    new_transaction_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("banking.bronze.bronze_transaction")

    print("New transaction batch ingested successfully.")

# COMMAND ----------

bronze_transaction = spark.table("banking.bronze.bronze_transaction")

print("Total account records:", bronze_transaction.count())

display(bronze_transaction.orderBy("transaction_id"))

# COMMAND ----------

for table in [
    "banking.bronze.bronze_customer",
    "banking.bronze.bronze_account",
    "banking.bronze.bronze_transaction"
]:
    df = spark.table(table)

    print(f"\nTable: {table}")
    print("Total records:", df.count())
    print("Records with batch ID:", df.filter(col("batch_id").isNotNull()).count())
    print("Distinct batch IDs:", df.select("batch_id").distinct().count())

# COMMAND ----------

print("========== BRONZE INGESTION SUMMARY ==========")

print("Customer records:", spark.table("banking.bronze.bronze_customer").count())

print("Account records:", spark.table("banking.bronze.bronze_account").count())

print("Transaction records:", spark.table("banking.bronze.bronze_transaction").count())

print("==============================================")

# COMMAND ----------

new_customer_batch_002 = [
    (107, "Arjun", "Pune", "Savings", "2026-12-31"),
    (108, "Meera", "Mumbai", "Current", "2026-12-31")
]

customer_batch_002_df = spark.createDataFrame(
    new_customer_batch_002,
    customer_columns
).withColumn("batch_id", lit("CUSTOMER_BATCH_002"))

# COMMAND ----------

existing_batch = (
    spark.table("banking.bronze.bronze_customer")
    .filter(col("batch_id") == "CUSTOMER_BATCH_002")
    .count()
)

if existing_batch > 0:
    print("Batch already exists. Skipping ingestion.")
else:
    customer_batch_002_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("banking.bronze.bronze_customer")

    print("CUSTOMER_BATCH_002 ingested successfully!")

# COMMAND ----------

new_account_batch_002 = [
    (1009, 107, 35000.0, "ACTIVE"),
    (1010, 108, 25000.0, "ACTIVE")
]

account_batch_002_df = (
    spark.createDataFrame(
        new_account_batch_002,
        account_columns
    )
    .withColumn("batch_id", lit("ACCOUNT_BATCH_002"))
)

print("Account Batch 002 DataFrame created!")

# COMMAND ----------

existing_account_batch = (
    spark.table("banking.bronze.bronze_account")
    .filter(col("batch_id") == "ACCOUNT_BATCH_002")
    .count()
)

if existing_account_batch == 0:
    account_batch_002_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("banking.bronze.bronze_account")

    print("ACCOUNT_BATCH_002 ingested successfully!")
else:
    print("ACCOUNT_BATCH_002 already exists. Skipping ingestion.")

# COMMAND ----------

display(
    spark.table("banking.bronze.bronze_account")
    .filter(col("batch_id") == "ACCOUNT_BATCH_002")
)

# COMMAND ----------

new_transaction_batch_002 = [
    (5011, 1009, 8000.0, "CREDIT", "2026-12-31"),
    (5012, 1010, 2000.0, "DEBIT", "2026-12-31"),
    (5013, 1009, 1500.0, "DEBIT", "2026-12-31")
]

transaction_batch_002_df = (
    spark.createDataFrame(
        new_transaction_batch_002,
        transaction_columns
    )
    .withColumn("batch_id", lit("TRANSACTION_BATCH_002"))
)

print("Transaction Batch 002 DataFrame created!")

# COMMAND ----------

existing_transaction_batch = (
    spark.table("banking.bronze.bronze_transaction")
    .filter(col("batch_id") == "TRANSACTION_BATCH_002")
    .count()
)

if existing_transaction_batch == 0:
    transaction_batch_002_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("banking.bronze.bronze_transaction")

    print("TRANSACTION_BATCH_002 ingested successfully!")
else:
    print("TRANSACTION_BATCH_002 already exists. Skipping ingestion.")

# COMMAND ----------

display(
    spark.table("banking.bronze.bronze_transaction")
    .filter(col("batch_id") == "TRANSACTION_BATCH_002")
)

# COMMAND ----------

# new_customer_batch_003 = [
#     (109, "Karan", "Bangalore", "Savings", "2026-12-31"),
#     (110, "Ananya", "Pune", "Current", "2026-12-31")
# ]

# customer_batch_003_df = spark.createDataFrame(
#     new_customer_batch_003,
#     customer_columns
# ).withColumn(
#     "batch_id",
#     lit("CUSTOMER_BATCH_003")
# )

# customer_batch_003_df.write \
#     .format("delta") \
#     .mode("append") \
#     .saveAsTable("banking.bronze.bronze_customer")

# print("Customer Batch 003 ingested successfully!")

# COMMAND ----------

# display(
#     spark.table("banking.bronze.bronze_customer")
#     .filter(col("batch_id") == "CUSTOMER_BATCH_003")
# )

# COMMAND ----------

# new_account_batch_003 = [
#     (1011, 109, 45000.0, "ACTIVE"),
#     (1012, 110, 30000.0, "ACTIVE")
# ]

# account_batch_003_df = spark.createDataFrame(
#     new_account_batch_003,
#     account_columns
# ).withColumn(
#     "batch_id",
#     lit("ACCOUNT_BATCH_003")
# )

# account_batch_003_df.write \
#     .format("delta") \
#     .mode("append") \
#     .saveAsTable("banking.bronze.bronze_account")

# print("Account Batch 003 ingested successfully!")

# COMMAND ----------

# display(
#     spark.table("banking.bronze.bronze_account")
#     .filter(col("batch_id") == "ACCOUNT_BATCH_003")
# )

# COMMAND ----------

# new_transaction_batch_003 = [
#     (5014, 1011, 12000.0, "CREDIT", "2026-12-31"),
#     (5015, 1012, 4000.0, "DEBIT", "2026-12-31"),
#     (5016, 1011, 2500.0, "DEBIT", "2026-12-31")
# ]

# transaction_batch_003_df = spark.createDataFrame(
#     new_transaction_batch_003,
#     transaction_columns
# ).withColumn(
#     "batch_id",
#     lit("TRANSACTION_BATCH_003")
# )

# transaction_batch_003_df.write \
#     .format("delta") \
#     .mode("append") \
#     .saveAsTable("banking.bronze.bronze_transaction")

# print("Transaction Batch 003 ingested successfully!")

# COMMAND ----------

# display(
#     spark.table("banking.bronze.bronze_transaction")
#     .filter(col("batch_id") == "TRANSACTION_BATCH_003")
# )
