# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Layer: Business Aggregation
# MAGIC
# MAGIC ## Objective
# MAGIC Create business-ready aggregated datasets using validated Silver tables.
# MAGIC
# MAGIC ## Processing Steps
# MAGIC 1. Read Silver customer, account and transaction tables.
# MAGIC 2. Calculate customer-wise account balances.
# MAGIC 3. Calculate credit and debit totals.
# MAGIC 4. Calculate transaction counts.
# MAGIC 5. Combine aggregations into a Gold summary table.
# MAGIC
# MAGIC ## Source Tables
# MAGIC - banking.silver.silver_customer
# MAGIC - banking.silver.silver_account
# MAGIC - banking.silver.silver_transaction
# MAGIC
# MAGIC ## Target Table
# MAGIC - banking.gold.gold_customer_summary

# COMMAND ----------

from pyspark.sql.functions import *

silver_customer = spark.table("banking.silver.silver_customer")
silver_account = spark.table("banking.silver.silver_account")
silver_transaction = spark.table("banking.silver.silver_transaction")

print("Customers:", silver_customer.count())
print("Accounts:", silver_account.count())
print("Transactions:", silver_transaction.count())

# COMMAND ----------

account_summary = (
    silver_account
    .groupBy("customer_id")
    .agg(
        sum("balance").alias("total_balance"),
        count("account_id").alias("total_accounts")
    )
)

display(account_summary.orderBy("customer_id"))

# COMMAND ----------

transaction_summary = (
    silver_transaction
    .join(
        silver_account.select("account_id", "customer_id"),
        on="account_id",
        how="inner"
    )
    .groupBy("customer_id")
    .agg(
        sum("amount").alias("total_transaction_amount"),
        sum(
            when(col("transaction_type") == "CREDIT", col("amount"))
            .otherwise(0)
        ).alias("total_credit"),
        sum(
            when(col("transaction_type") == "DEBIT", col("amount"))
            .otherwise(0)
        ).alias("total_debit"),
        count("transaction_id").alias("transaction_count")
    )
)

display(transaction_summary.orderBy("customer_id"))

# COMMAND ----------

gold_customer_summary = (
    silver_customer
    .join(account_summary, on="customer_id", how="left")
    .join(transaction_summary, on="customer_id", how="left")
    .fillna({
        "total_balance": 0,
        "total_accounts": 0,
        "total_transaction_amount": 0,
        "total_credit": 0,
        "total_debit": 0,
        "transaction_count": 0
    })
)

display(gold_customer_summary.orderBy("customer_id"))

# COMMAND ----------

gold_customer_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("banking.gold.gold_customer_summary")

print("Gold table refreshed successfully!")

# COMMAND ----------

display(
    spark.table("banking.gold.gold_customer_summary")
    .orderBy("customer_id")
)

# COMMAND ----------

gold_df = spark.table("banking.gold.gold_customer_summary")

gold_df.agg(
    count("*").alias("total_customers"),
    sum("total_balance").alias("total_balance"),
    sum("total_accounts").alias("total_accounts"),
    sum("total_transaction_amount").alias("total_transaction_amount"),
    sum("total_credit").alias("total_credit"),
    sum("total_debit").alias("total_debit"),
    sum("transaction_count").alias("total_transactions")
).display()
