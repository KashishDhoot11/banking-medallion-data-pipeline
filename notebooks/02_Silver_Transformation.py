# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Layer: Data Quality and Transformation
# MAGIC
# MAGIC ## Objective
# MAGIC Cleanse and transform raw Bronze data into reliable Silver Delta tables.
# MAGIC
# MAGIC ## Processing Steps
# MAGIC 1. Read data from Bronze tables.
# MAGIC 2. Identify duplicate records.
# MAGIC 3. Validate customer and account references.
# MAGIC 4. Validate transaction amounts.
# MAGIC 5. Separate valid and rejected records.
# MAGIC 6. Merge valid incremental records into Silver tables.
# MAGIC
# MAGIC ## Source Tables
# MAGIC - banking.bronze.bronze_customer
# MAGIC - banking.bronze.bronze_account
# MAGIC - banking.bronze.bronze_transaction
# MAGIC
# MAGIC ## Target Tables
# MAGIC - banking.silver.silver_customer
# MAGIC - banking.silver.silver_account
# MAGIC - banking.silver.silver_transaction

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import datetime

# COMMAND ----------

bronze_customer = spark.table("banking.bronze.bronze_customer").drop("batch_id")

bronze_account = spark.table("banking.bronze.bronze_account").drop("batch_id")

bronze_transaction = spark.table("banking.bronze.bronze_transaction").drop("batch_id")

print("Customer records:", bronze_customer.count())
print("Account records:", bronze_account.count())
print("Transaction records:", bronze_transaction.count())

# COMMAND ----------

# 1. CUSTOMER DEDUPLICATION
customer_window = Window.partitionBy("customer_id").orderBy(
    col("updated_at").desc()
)

customer_deduplicated = bronze_customer.withColumn(
    "row_num", row_number().over(customer_window)
)

valid_customer = (
    customer_deduplicated
    .filter(col("row_num") == 1)
    .drop("row_num")
)

rejected_customer = (
    customer_deduplicated
    .filter(col("row_num") > 1)
    .withColumn("rejection_reason", lit("OLDER_DUPLICATE_RECORD"))
    .drop("row_num")
)

print("CUSTOMER")
print("Valid:", valid_customer.count())
print("Rejected:", rejected_customer.count())

# COMMAND ----------

# 2. ACCOUNT VALIDATION
valid_account = bronze_account.join(
    valid_customer.select("customer_id"),
    on="customer_id",
    how="inner"
)

rejected_account = (
    bronze_account
    .join(
        valid_customer.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )
    .withColumn("rejection_reason", lit("INVALID_CUSTOMER_REFERENCE"))
)

print("\nACCOUNT")
print("Valid:", valid_account.count())
print("Rejected:", rejected_account.count())

# COMMAND ----------

duplicate_account_count = (
    valid_account.groupBy("account_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

if duplicate_account_count > 0:
    raise Exception("Duplicate account IDs detected in Silver!")

print("Account uniqueness validation passed!")

# COMMAND ----------

print("Total valid accounts:", valid_account.count())
print("Distinct account IDs:", valid_account.select("account_id").distinct().count())

# COMMAND ----------

# 3. TRANSACTION DEDUPLICATION
transaction_window = Window.partitionBy("transaction_id").orderBy(
    col("transaction_date").desc()
)

transaction_deduplicated = bronze_transaction.withColumn(
    "row_num", row_number().over(transaction_window)
)

valid_transaction_dedup = (
    transaction_deduplicated
    .filter(col("row_num") == 1)
    .drop("row_num")
)

rejected_duplicate_transaction = (
    transaction_deduplicated
    .filter(col("row_num") > 1)
    .withColumn("rejection_reason", lit("DUPLICATE_TRANSACTION_ID"))
    .drop("row_num")
)


# 4. TRANSACTION VALIDATION
valid_account_ids = valid_account.select("account_id").distinct()

invalid_transaction = (
    valid_transaction_dedup
    .join(valid_account_ids, on="account_id", how="left_anti")
    .withColumn("rejection_reason", lit("INVALID_ACCOUNT_REFERENCE"))
)

negative_transaction = (
    valid_transaction_dedup
    .filter(col("amount") <= 0)
    .withColumn("rejection_reason", lit("INVALID_TRANSACTION_AMOUNT"))
)

rejected_transaction = (
    rejected_duplicate_transaction
    .unionByName(invalid_transaction)
    .unionByName(negative_transaction)
)

valid_transaction = (
    valid_transaction_dedup
    .filter(col("amount") > 0)
    .join(valid_account_ids, on="account_id", how="inner")
)




print("\nTRANSACTION")
print("Valid:", valid_transaction.count())
print("Rejected:", rejected_transaction.count())

# COMMAND ----------

# # Valid records
# valid_customer.write.format("delta").mode("overwrite").saveAsTable(
#     "banking.silver.silver_customer"
# )

# valid_account.write.format("delta").mode("overwrite").saveAsTable(
#     "banking.silver.silver_account"
# )

# valid_transaction.write.format("delta").mode("overwrite").saveAsTable(
#     "banking.silver.silver_transaction"
# )

# # Rejected records
# rejected_customer.write.format("delta").mode("overwrite").saveAsTable(
#     "banking.silver.rejected_customer"
# )

# rejected_account.write.format("delta").mode("overwrite").saveAsTable(
#     "banking.silver.rejected_account"
# )

# rejected_transaction.write.format("delta").mode("overwrite").saveAsTable(
#     "banking.silver.rejected_transaction"
# )

# print("All Silver tables created successfully!")

# COMMAND ----------

tables = [
    "banking.silver.silver_customer",
    "banking.silver.silver_account",
    "banking.silver.silver_transaction",
    "banking.silver.rejected_customer",
    "banking.silver.rejected_account",
    "banking.silver.rejected_transaction"
]

for table in tables:
    print(f"{table}: {spark.table(table).count()} records")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable incremental MERGE function 
# MAGIC Instead of overwriting Silver tables whenever new data arrives, we'll use Delta MERGE to:
# MAGIC - Update existing records when the key already exists.
# MAGIC - Insert new records when the key doesn't exist.
# MAGIC - Avoid inserting duplicate records on repeated runs.

# COMMAND ----------

# def incremental_merge(source_df, target_table, key_column):

#     start_time = datetime.now()

#     try:
#         print(f"Pipeline started: {start_time}")
#         print(f"Target table: {target_table}")

#         incoming_count = source_df.count()
#         print(f"Incoming records: {incoming_count}")

#         target = DeltaTable.forName(spark, target_table)

#         (
#             target.alias("target")
#             .merge(
#                 source_df.alias("source"),
#                 f"target.{key_column} = source.{key_column}"
#             )
#             .whenMatchedUpdateAll()
#             .whenNotMatchedInsertAll()
#             .execute()
#         )

#         print("Pipeline status: SUCCESS")

#     except Exception as e:
#         print("Pipeline status: FAILED")
#         print(f"Error: {str(e)}")
#         raise

#     finally:
#         end_time = datetime.now()
#         print(f"Pipeline completed: {end_time}")
#         print(f"Execution duration: {end_time - start_time}")

# COMMAND ----------

# MAGIC %md
# MAGIC Why are we doing this?
# MAGIC
# MAGIC Whenever new customer records arrive:
# MAGIC - Existing customers should retain their latest details.
# MAGIC - New customers should be inserted.
# MAGIC - Older duplicate records should not reach the Silver table.
# MAGIC For example, Amit's latest city should be Bangalore, not Pune.

# COMMAND ----------

# # Read the latest Bronze customer data
# bronze_customer = spark.table("banking.bronze.bronze_customer")

# # Identify the latest record for each customer
# customer_window = Window.partitionBy("customer_id").orderBy(
#     col("updated_at").desc()
# )

# incremental_valid_customer = (
#     bronze_customer
#     .withColumn("row_num", row_number().over(customer_window))
#     .filter(col("row_num") == 1)
#     .drop("row_num")
# )

# display(incremental_valid_customer.orderBy("customer_id"))

# COMMAND ----------

# incremental_merge(
#     incremental_valid_customer,
#     "banking.silver.silver_customer",
#     "customer_id"
# )

# COMMAND ----------

# # Read latest Bronze account data
# bronze_account = spark.table("banking.bronze.bronze_account")

# # Get valid customer IDs from Silver
# valid_customer_ids = (
#     spark.table("banking.silver.silver_customer")
#     .select("customer_id")
#     .distinct()
# )

# # Separate valid and rejected accounts
# incremental_valid_account = bronze_account.join(
#     valid_customer_ids,
#     on="customer_id",
#     how="inner"
# )

# incremental_rejected_account = (
#     bronze_account
#     .join(valid_customer_ids, on="customer_id", how="left_anti")
#     .withColumn(
#         "rejection_reason",
#         lit("INVALID_CUSTOMER_REFERENCE")
#     )
# )

# print("Valid accounts:", incremental_valid_account.count())
# print("Rejected accounts:", incremental_rejected_account.count())

# display(incremental_valid_account.orderBy("account_id"))

# COMMAND ----------

# incremental_merge(
#     incremental_valid_account,
#     "banking.silver.silver_account",
#     "account_id"
# )

# COMMAND ----------

display(
    spark.table("banking.silver.silver_account")
    .orderBy("account_id")
)

# COMMAND ----------

# # Read latest Bronze transactions
# bronze_transaction = spark.table("banking.bronze.bronze_transaction")

# # Deduplicate transactions
# transaction_window = Window.partitionBy("transaction_id").orderBy(
#     col("transaction_date").desc()
# )

# transaction_deduplicated = (
#     bronze_transaction
#     .withColumn("row_num", row_number().over(transaction_window))
#     .filter(col("row_num") == 1)
#     .drop("row_num")
# )

# # Get valid account IDs
# valid_account_ids = (
#     spark.table("banking.silver.silver_account")
#     .select("account_id")
#     .distinct()
# )

# # Identify invalid account references
# invalid_transaction = (
#     transaction_deduplicated
#     .join(valid_account_ids, "account_id", "left_anti")
#     .withColumn("rejection_reason", lit("INVALID_ACCOUNT_REFERENCE"))
# )

# # Identify invalid amounts
# negative_transaction = (
#     transaction_deduplicated
#     .filter(col("amount") <= 0)
#     .withColumn("rejection_reason", lit("INVALID_TRANSACTION_AMOUNT"))
# )

# # Prepare valid transactions
# incremental_valid_transaction = (
#     transaction_deduplicated
#     .filter(col("amount") > 0)
#     .join(valid_account_ids, "account_id", "inner")
# )

# print("Valid transactions:", incremental_valid_transaction.count())
# print("Invalid account references:", invalid_transaction.count())
# print("Invalid amounts:", negative_transaction.count())

# display(incremental_valid_transaction.orderBy("transaction_id"))

# COMMAND ----------

# incremental_merge(
#     incremental_valid_transaction,
#     "banking.silver.silver_transaction",
#     "transaction_id"
# )

# COMMAND ----------

silver_transaction = spark.table("banking.silver.silver_transaction")

print("Total Silver transactions:", silver_transaction.count())

display(silver_transaction.orderBy("transaction_id"))

# COMMAND ----------

silver_tables = [
    "banking.silver.silver_customer",
    "banking.silver.silver_account",
    "banking.silver.silver_transaction"
]

for table in silver_tables:
    df = spark.table(table)
    print(f"{table}: {df.count()} records")

# COMMAND ----------

print("LATEST CUSTOMER RECORDS")
display(
    spark.table("banking.silver.silver_customer")
    .filter(col("customer_id").isin(101, 106))
    .orderBy("customer_id")
)

print("NEW TRANSACTIONS")
display(
    spark.table("banking.silver.silver_transaction")
    .filter(col("transaction_id").isin(5009, 5010))
)

# COMMAND ----------

dq_summary = [
    ("Customer", valid_customer.count(), rejected_customer.count()),
    ("Account", valid_account.count(), rejected_account.count()),
    ("Transaction", valid_transaction.count(), rejected_transaction.count())
]

dq_summary_df = spark.createDataFrame(
    dq_summary,
    ["dataset", "valid_records", "rejected_records"]
)

display(dq_summary_df)

# COMMAND ----------

for table in [
    "banking.bronze.bronze_customer",
    "banking.bronze.bronze_account",
    "banking.bronze.bronze_transaction"
]:
    print(f"\n{table}")
    spark.table(table).groupBy("batch_id").count().show()

# COMMAND ----------

# Create batch-control table if it doesn't exist
spark.sql("""
CREATE TABLE IF NOT EXISTS banking.silver.pipeline_batch_control (
    dataset STRING,
    batch_id STRING,
    status STRING,
    processed_at TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------

from delta.tables import DeltaTable

initial_batches = [
    ("Customer", "INITIAL_LOAD", "SUCCESS"),
    ("Customer", "CUSTOMER_BATCH_001", "SUCCESS"),
    ("Account", "INITIAL_LOAD", "SUCCESS"),
    ("Account", "ACCOUNT_BATCH_001", "SUCCESS"),
    ("Transaction", "INITIAL_LOAD", "SUCCESS"),
    ("Transaction", "TRANSACTION_BATCH_001", "SUCCESS")
]

batch_df = (
    spark.createDataFrame(
        initial_batches,
        ["dataset", "batch_id", "status"]
    )
    .withColumn("processed_at", current_timestamp())
)

control_table = DeltaTable.forName(
    spark, "banking.silver.pipeline_batch_control"
)

(
    control_table.alias("target")
    .merge(
        batch_df.alias("source"),
        """
        target.dataset = source.dataset
        AND target.batch_id = source.batch_id
        """
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

display(
    spark.table("banking.silver.pipeline_batch_control")
    .orderBy("dataset", "batch_id")
)

# COMMAND ----------

customer_batches = (
    spark.table("banking.bronze.bronze_customer")
    .filter(col("batch_id").isNotNull())
    .select("batch_id")
    .distinct()
    .withColumn("dataset", lit("Customer"))
)

account_batches = (
    spark.table("banking.bronze.bronze_account")
    .filter(col("batch_id").isNotNull())
    .select("batch_id")
    .distinct()
    .withColumn("dataset", lit("Account"))
)

transaction_batches = (
    spark.table("banking.bronze.bronze_transaction")
    .filter(col("batch_id").isNotNull())
    .select("batch_id")
    .distinct()
    .withColumn("dataset", lit("Transaction"))
)

all_batches = (
    customer_batches
    .unionByName(account_batches)
    .unionByName(transaction_batches)
)

processed_batches = (
    spark.table("banking.silver.pipeline_batch_control")
    .filter(col("status") == "SUCCESS")
    .select("dataset", "batch_id")
)

pending_batches = all_batches.join(
    processed_batches,
    ["dataset", "batch_id"],
    "left_anti"
)

display(pending_batches)

# COMMAND ----------

# customer_batch_id = "CUSTOMER_BATCH_002"

# # Check whether the batch is already processed
# already_processed = (
#     spark.table("banking.silver.pipeline_batch_control")
#     .filter(
#         (col("dataset") == "Customer") &
#         (col("batch_id") == customer_batch_id) &
#         (col("status") == "SUCCESS")
#     )
#     .count() > 0
# )

# if already_processed:
#     print(f"{customer_batch_id} is already processed. Skipping...")

# else:
#     # Read only the new customer batch
#     customer_batch_df = (
#         spark.table("banking.bronze.bronze_customer")
#         .filter(col("batch_id") == customer_batch_id)
#         .drop("batch_id")
#     )

#     # Remove duplicate customer IDs within this batch
#     customer_window = Window.partitionBy("customer_id").orderBy(
#         col("updated_at").desc()
#     )

#     customer_batch_clean = (
#         customer_batch_df
#         .withColumn("row_num", row_number().over(customer_window))
#         .filter(col("row_num") == 1)
#         .drop("row_num")
#     )

#     # Merge into existing Silver customer table
#     silver_customer_target = DeltaTable.forName(
#         spark, "banking.silver.silver_customer"
#     )

#     (
#         silver_customer_target.alias("target")
#         .merge(
#             customer_batch_clean.alias("source"),
#             "target.customer_id = source.customer_id"
#         )
#         .whenMatchedUpdateAll()
#         .whenNotMatchedInsertAll()
#         .execute()
#     )

#     # Mark batch as successfully processed
#     batch_status_df = (
#         spark.createDataFrame(
#             [("Customer", customer_batch_id, "SUCCESS")],
#             ["dataset", "batch_id", "status"]
#         )
#         .withColumn("processed_at", current_timestamp())
#     )

#     control_target = DeltaTable.forName(
#         spark, "banking.silver.pipeline_batch_control"
#     )

#     (
#         control_target.alias("target")
#         .merge(
#             batch_status_df.alias("source"),
#             """
#             target.dataset = source.dataset
#             AND target.batch_id = source.batch_id
#             """
#         )
#         .whenMatchedUpdateAll()
#         .whenNotMatchedInsertAll()
#         .execute()
#     )

#     print("Customer batch processed successfully!")

# COMMAND ----------

# account_batch_id = "ACCOUNT_BATCH_002"

# # Check whether the batch is already processed
# already_processed = (
#     spark.table("banking.silver.pipeline_batch_control")
#     .filter(
#         (col("dataset") == "Account") &
#         (col("batch_id") == account_batch_id) &
#         (col("status") == "SUCCESS")
#     )
#     .count() > 0
# )

# if already_processed:
#     print(f"{account_batch_id} is already processed. Skipping...")

# else:
#     # Read only the new account batch
#     account_batch_df = (
#         spark.table("banking.bronze.bronze_account")
#         .filter(col("batch_id") == account_batch_id)
#         .drop("batch_id")
#     )

#     # Validate customer references against Silver customers
#     valid_customer_ids = (
#         spark.table("banking.silver.silver_customer")
#         .select("customer_id")
#         .distinct()
#     )

#     valid_account_batch = account_batch_df.join(
#         valid_customer_ids,
#         "customer_id",
#         "inner"
#     )

#     rejected_account_batch = (
#         account_batch_df.join(
#             valid_customer_ids,
#             "customer_id",
#             "left_anti"
#         )
#         .withColumn(
#             "rejection_reason",
#             lit("INVALID_CUSTOMER_REFERENCE")
#         )
#     )

#     # Merge valid accounts into Silver
#     silver_account_target = DeltaTable.forName(
#         spark, "banking.silver.silver_account"
#     )

#     (
#         silver_account_target.alias("target")
#         .merge(
#             valid_account_batch.alias("source"),
#             "target.account_id = source.account_id"
#         )
#         .whenMatchedUpdateAll()
#         .whenNotMatchedInsertAll()
#         .execute()
#     )

#     # Save rejected accounts
#     if rejected_account_batch.count() > 0:
#         rejected_account_batch.write \
#             .format("delta") \
#             .mode("append") \
#             .saveAsTable("banking.silver.rejected_account")

#     # Mark batch as successfully processed
#     batch_status_df = (
#         spark.createDataFrame(
#             [("Account", account_batch_id, "SUCCESS")],
#             ["dataset", "batch_id", "status"]
#         )
#         .withColumn("processed_at", current_timestamp())
#     )

#     control_target = DeltaTable.forName(
#         spark, "banking.silver.pipeline_batch_control"
#     )

#     (
#         control_target.alias("target")
#         .merge(
#             batch_status_df.alias("source"),
#             """
#             target.dataset = source.dataset
#             AND target.batch_id = source.batch_id
#             """
#         )
#         .whenMatchedUpdateAll()
#         .whenNotMatchedInsertAll()
#         .execute()
#     )

#     print("Account batch processed successfully!")

# COMMAND ----------

# transaction_batch_id = "TRANSACTION_BATCH_002"

# # Check whether batch is already processed
# already_processed = (
#     spark.table("banking.silver.pipeline_batch_control")
#     .filter(
#         (col("dataset") == "Transaction") &
#         (col("batch_id") == transaction_batch_id) &
#         (col("status") == "SUCCESS")
#     )
#     .count() > 0
# )

# if already_processed:
#     print(f"{transaction_batch_id} is already processed. Skipping...")

# else:
#     # Read only the new transaction batch
#     transaction_batch_df = (
#         spark.table("banking.bronze.bronze_transaction")
#         .filter(col("batch_id") == transaction_batch_id)
#         .drop("batch_id")
#     )

#     # Remove duplicate transaction IDs
#     transaction_window = Window.partitionBy("transaction_id").orderBy(
#         col("transaction_date").desc()
#     )

#     transaction_batch_clean = (
#         transaction_batch_df
#         .withColumn("row_num", row_number().over(transaction_window))
#         .filter(col("row_num") == 1)
#         .drop("row_num")
#     )

#     # Get valid account IDs from Silver
#     valid_account_ids = (
#         spark.table("banking.silver.silver_account")
#         .select("account_id")
#         .distinct()
#     )

#     # Validate account references
#     valid_account_transactions = transaction_batch_clean.join(
#         valid_account_ids,
#         "account_id",
#         "inner"
#     )

#     rejected_invalid_account = (
#         transaction_batch_clean.join(
#             valid_account_ids,
#             "account_id",
#             "left_anti"
#         )
#         .withColumn(
#             "rejection_reason",
#             lit("INVALID_ACCOUNT_REFERENCE")
#         )
#     )

#     # Validate transaction amounts
#     valid_transactions = valid_account_transactions.filter(
#         col("amount") > 0
#     )

#     rejected_invalid_amount = (
#         valid_account_transactions.filter(col("amount") <= 0)
#         .withColumn(
#             "rejection_reason",
#             lit("INVALID_TRANSACTION_AMOUNT")
#         )
#     )

#     # Combine rejected records
#     rejected_transaction_batch = (
#         rejected_invalid_account.unionByName(rejected_invalid_amount)
#     )

#     # Merge valid transactions into Silver
#     silver_transaction_target = DeltaTable.forName(
#         spark, "banking.silver.silver_transaction"
#     )

#     (
#         silver_transaction_target.alias("target")
#         .merge(
#             valid_transactions.alias("source"),
#             "target.transaction_id = source.transaction_id"
#         )
#         .whenMatchedUpdateAll()
#         .whenNotMatchedInsertAll()
#         .execute()
#     )

#     # Save rejected transactions if any
#     if rejected_transaction_batch.count() > 0:
#         rejected_transaction_batch.write \
#             .format("delta") \
#             .mode("append") \
#             .saveAsTable("banking.silver.rejected_transaction")

#     # Mark batch as successfully processed
#     batch_status_df = (
#         spark.createDataFrame(
#             [("Transaction", transaction_batch_id, "SUCCESS")],
#             ["dataset", "batch_id", "status"]
#         )
#         .withColumn("processed_at", current_timestamp())
#     )

#     control_target = DeltaTable.forName(
#         spark, "banking.silver.pipeline_batch_control"
#     )

#     (
#         control_target.alias("target")
#         .merge(
#             batch_status_df.alias("source"),
#             """
#             target.dataset = source.dataset
#             AND target.batch_id = source.batch_id
#             """
#         )
#         .whenMatchedUpdateAll()
#         .whenNotMatchedInsertAll()
#         .execute()
#     )

#     print("Transaction batch processed successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC # ==========================================
# MAGIC # DYNAMIC INCREMENTAL SILVER PROCESSING
# MAGIC # ==========================================

# COMMAND ----------

def is_batch_processed(dataset, batch_id):

    return (
        spark.table("banking.silver.pipeline_batch_control")
        .filter(
            (col("dataset") == dataset) &
            (col("batch_id") == batch_id) &
            (col("status") == "SUCCESS")
        )
        .count() > 0
    )


def mark_batch_processed(dataset, batch_id):

    batch_status_df = (
        spark.createDataFrame(
            [(dataset, batch_id, "SUCCESS")],
            ["dataset", "batch_id", "status"]
        )
        .withColumn("processed_at", current_timestamp())
    )

    control_target = DeltaTable.forName(
        spark, "banking.silver.pipeline_batch_control"
    )

    (
        control_target.alias("target")
        .merge(
            batch_status_df.alias("source"),
            """
            target.dataset = source.dataset
            AND target.batch_id = source.batch_id
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"{dataset} batch {batch_id} marked as SUCCESS")


def get_pending_batches(dataset, bronze_table):

    batch_ids = (
        spark.table(bronze_table)
        .filter(col("batch_id").isNotNull())
        .select("batch_id")
        .distinct()
        .collect()
    )

    pending_batches = [
        row["batch_id"]
        for row in batch_ids
        if not is_batch_processed(dataset, row["batch_id"])
    ]

    return sorted(pending_batches)


def process_customer_batch(batch_id):

    print(f"\nProcessing Customer batch: {batch_id}")

    # Read only the selected batch
    customer_batch_df = (
        spark.table("banking.bronze.bronze_customer")
        .filter(col("batch_id") == batch_id)
        .drop("batch_id")
    )

    # Deduplicate customer IDs using latest update date
    customer_window = Window.partitionBy("customer_id").orderBy(
        col("updated_at").desc()
    )

    customer_batch_clean = (
        customer_batch_df
        .withColumn("row_num", row_number().over(customer_window))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    # Merge into Silver
    silver_customer_target = DeltaTable.forName(
        spark, "banking.silver.silver_customer"
    )

    (
        silver_customer_target.alias("target")
        .merge(
            customer_batch_clean.alias("source"),
            "target.customer_id = source.customer_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Mark batch successful only after MERGE completes
    mark_batch_processed("Customer", batch_id)

    print(f"Customer batch {batch_id} completed successfully!")


def merge_rejected_records(source_df, target_table, key_column):

    if source_df.count() > 0:

        target = DeltaTable.forName(spark, target_table)

        (
            target.alias("target")
            .merge(
                source_df.alias("source"),
                f"target.{key_column} = source.{key_column}"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"Rejected records merged into {target_table}")

    else:
        print(f"No rejected records for {target_table}")



def process_account_batch(batch_id):

    print(f"\nProcessing Account batch: {batch_id}")

    # Read only the selected batch
    account_batch_df = (
        spark.table("banking.bronze.bronze_account")
        .filter(col("batch_id") == batch_id)
        .drop("batch_id")
    )

    # Remove duplicate account IDs, keeping the latest record
    account_window = Window.partitionBy("account_id").orderBy(
        col("updated_at").desc()
    )

    account_batch_df = (
        account_batch_df
        .withColumn("row_num", row_number().over(account_window))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    # Validate customer references
    valid_customer_ids = (
        spark.table("banking.silver.silver_customer")
        .select("customer_id")
        .distinct()
    )

    valid_account_batch = account_batch_df.join(
        valid_customer_ids,
        "customer_id",
        "inner"
    )

    rejected_account_batch = (
        account_batch_df.join(
            valid_customer_ids,
            "customer_id",
            "left_anti"
        )
        .withColumn(
            "rejection_reason",
            lit("INVALID_CUSTOMER_REFERENCE")
        )
    )

    # Merge valid accounts into Silver
    silver_account_target = DeltaTable.forName(
        spark, "banking.silver.silver_account"
    )

    (
        silver_account_target.alias("target")
        .merge(
            valid_account_batch.alias("source"),
            "target.account_id = source.account_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Save rejected accounts
    merge_rejected_records(
        rejected_account_batch,
        "banking.silver.rejected_account",
        "account_id"
    )      

    mark_batch_processed("Account", batch_id)

    print(f"Account batch {batch_id} completed successfully!")


def process_transaction_batch(batch_id):

    print(f"\nProcessing Transaction batch: {batch_id}")

    # Read only the selected batch
    transaction_batch_df = (
        spark.table("banking.bronze.bronze_transaction")
        .filter(col("batch_id") == batch_id)
        .drop("batch_id")
    )

    # Deduplicate transaction IDs
    transaction_window = Window.partitionBy("transaction_id").orderBy(
        col("transaction_date").desc()
    )

    transaction_ranked = transaction_batch_df.withColumn(
        "row_num", row_number().over(transaction_window)
    )

    transaction_batch_clean = (
        transaction_ranked
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    rejected_duplicates = (
        transaction_ranked
        .filter(col("row_num") > 1)
        .drop("row_num")
        .withColumn(
            "rejection_reason",
            lit("DUPLICATE_TRANSACTION_ID")
        )
    )

    # Get valid account IDs
    valid_account_ids = (
        spark.table("banking.silver.silver_account")
        .select("account_id")
        .distinct()
    )

    # Identify invalid account references
    invalid_account_transactions = (
        transaction_batch_clean
        .join(valid_account_ids, "account_id", "left_anti")
        .withColumn(
            "rejection_reason",
            lit("INVALID_ACCOUNT_REFERENCE")
        )
    )

    # Keep transactions with valid account references
    account_valid_transactions = transaction_batch_clean.join(
        valid_account_ids,
        "account_id",
        "inner"
    )

    # Identify invalid transaction amounts
    invalid_amount_transactions = (
        account_valid_transactions
        .filter(col("amount") <= 0)
        .withColumn(
            "rejection_reason",
            lit("INVALID_TRANSACTION_AMOUNT")
        )
    )

    # Prepare valid transactions
    valid_transactions = account_valid_transactions.filter(
        col("amount") > 0
    )

    # Combine rejected transactions
    rejected_transaction_batch = (
        rejected_duplicates
        .unionByName(invalid_account_transactions)
        .unionByName(invalid_amount_transactions)
    )

    # Merge valid transactions into Silver
    silver_transaction_target = DeltaTable.forName(
        spark, "banking.silver.silver_transaction"
    )

    (
        silver_transaction_target.alias("target")
        .merge(
            valid_transactions.alias("source"),
            "target.transaction_id = source.transaction_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Save rejected transactions
    merge_rejected_records(
        rejected_transaction_batch,
        "banking.silver.rejected_transaction",
        "transaction_id"
    )

    mark_batch_processed("Transaction", batch_id)

    print(f"Transaction batch {batch_id} completed successfully!")

def run_silver_incremental_pipeline():

    print("\n========== SILVER PIPELINE STARTED ==========")

    # 1. Process pending Customer batches
    customer_batches = get_pending_batches(
        "Customer",
        "banking.bronze.bronze_customer"
    )

    print("\nPending Customer batches:", customer_batches)

    for batch_id in customer_batches:
        process_customer_batch(batch_id)

    # 2. Process pending Account batches
    account_batches = get_pending_batches(
        "Account",
        "banking.bronze.bronze_account"
    )

    print("\nPending Account batches:", account_batches)

    for batch_id in account_batches:
        process_account_batch(batch_id)

    # 3. Process pending Transaction batches
    transaction_batches = get_pending_batches(
        "Transaction",
        "banking.bronze.bronze_transaction"
    )

    print("\nPending Transaction batches:", transaction_batches)

    for batch_id in transaction_batches:
        process_transaction_batch(batch_id)

    print("\n========== SILVER PIPELINE COMPLETED ==========")

# COMMAND ----------

run_silver_incremental_pipeline()

# COMMAND ----------

display(
    spark.table("banking.silver.silver_account")
    .orderBy("account_id")
)
display(
    spark.table("banking.silver.silver_transaction")
    .orderBy("transaction_id")
)

# COMMAND ----------

tables = [
    "banking.silver.silver_customer",
    "banking.silver.silver_account",
    "banking.silver.silver_transaction",
    "banking.silver.rejected_customer",
    "banking.silver.rejected_account",
    "banking.silver.rejected_transaction"
]

for table in tables:
    print(f"{table}: {spark.table(table).count()} records")

# COMMAND ----------

display(
    spark.table("banking.silver.silver_transaction")
    .filter(col("transaction_id").isin(5011, 5012, 5013))
)

# COMMAND ----------

display(
    spark.table("banking.silver.pipeline_batch_control")
    .filter(
        (col("dataset") == "Transaction") &
        (col("batch_id") == "TRANSACTION_BATCH_002")
    )
)

# COMMAND ----------

display(
    spark.table("banking.silver.silver_account")
    .filter(col("account_id").isin(1009, 1010))
)

# COMMAND ----------

display(
    spark.table("banking.silver.pipeline_batch_control")
    .filter(
        (col("dataset") == "Account") &
        (col("batch_id") == "ACCOUNT_BATCH_002")
    )
)

# COMMAND ----------

silver_customer = spark.table("banking.silver.silver_customer")

print("Total Silver customers:", silver_customer.count())

display(
    silver_customer
    .filter(col("customer_id").isin(107, 108))
)

# COMMAND ----------

display(
    spark.table("banking.silver.pipeline_batch_control")
    .filter(
        (col("dataset") == "Customer") &
        (col("batch_id") == "CUSTOMER_BATCH_002")
    )
)
