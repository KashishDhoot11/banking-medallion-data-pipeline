# Banking Medallion Data Pipeline

A hands-on Banking Data Engineering project built using **Databricks, PySpark, Spark SQL, and Delta Lake**, implementing the Medallion Architecture (Bronze, Silver, and Gold).

## Project Overview

This project demonstrates an end-to-end data pipeline that ingests banking customer, account, and transaction data, performs data quality checks and incremental processing, and generates business-ready customer summaries.

The pipeline is orchestrated using Databricks notebooks and supports incremental data processing.

## Architecture

**Bronze → Silver → Gold**

- **Bronze:** Ingests raw customer, account, and transaction data into Delta tables.
- **Silver:** Performs data cleaning, deduplication, validation, incremental processing, and separates rejected records.
- **Gold:** Aggregates customer-level account balances and transaction metrics for reporting and analysis.

## Technology Stack

- Databricks
- PySpark
- Python
- Spark SQL
- Delta Lake
- Databricks Notebooks
- Databricks Jobs

## Project Structure

```text
banking-medallion-data-pipeline/
│
├── 01_Bronze_Ingestion.py
├── 02_Silver_Transformation.py
├── 03_Gold_Aggregation.py
├── 04_Pipeline_Orchestration.ipynb
│
└── README.md
```

## Pipeline Implementation

### 1. Bronze – Data Ingestion

- Ingests customer, account, and transaction datasets.
- Stores raw data in Delta tables.
- Supports incremental batch ingestion.

### 2. Silver – Data Transformation

- Performs data validation and cleansing.
- Handles duplicate records.
- Validates account and customer references.
- Separates invalid records into rejected-record tables.
- Uses Delta MERGE for incremental inserts and updates.
- Tracks processed batches using a pipeline control table.

### 3. Gold – Business Aggregation

Creates a customer-level summary containing:

- Total account balance
- Total number of accounts
- Total transaction amount
- Total credit amount
- Total debit amount
- Transaction count

### 4. Pipeline Orchestration

Uses `dbutils.notebook.run()` to execute the Bronze, Silver, and Gold notebooks sequentially.

Includes:
- Exception handling
- Pipeline execution status
- Execution start and end timestamps
- Total pipeline duration
- Record-count verification

## Delta Tables

| Layer | Tables |
|---|---|
| Bronze | bronze_customer, bronze_account, bronze_transaction |
| Silver | silver_customer, silver_account, silver_transaction |
| Rejected | rejected_customer, rejected_account, rejected_transaction |
| Control | pipeline_batch_control |
| Gold | gold_customer_summary |

All tables are stored in the `banking` catalog.

## Pipeline Execution Results

The end-to-end pipeline was successfully executed.

| Validation | Records |
|---|---:|
| Silver Customers | 10 |
| Silver Accounts | 11 |
| Silver Transactions | 14 |
| Rejected Customers | 2 |
| Rejected Accounts | 1 |
| Rejected Transactions | 3 |

**Pipeline status:** SUCCESS

**Execution duration:** Approximately 2 minutes 14 seconds.

## Key Concepts Demonstrated

- Medallion Architecture
- Incremental Data Processing
- Delta Lake MERGE Operations
- Data Quality Validation
- Deduplication
- Rejected Record Handling
- Batch Processing and Tracking
- PySpark Transformations and Aggregations
- Databricks Notebook Orchestration
- Error Handling and Pipeline Monitoring

## Disclaimer

This is a personal hands-on learning project developed using sample banking data. It does not contain real customer or confidential banking information.

## Author

**Kashish Dhoot**

Databricks Certified Data Engineer Associate

[GitHub Profile](https://github.com/KashishDhoot11)
