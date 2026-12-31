# Banking Medallion Data Pipeline

An end-to-end hands-on Banking Data Engineering project built using **Databricks, PySpark, Spark SQL, and Delta Lake**, implementing the Medallion Architecture (Bronze, Silver, and Gold).

## Project Overview

This project demonstrates an end-to-end banking data pipeline that ingests customer, account, and transaction data, performs data quality checks, supports incremental processing, and generates business-ready customer summaries.

The pipeline is orchestrated using Databricks notebooks and demonstrates practical data engineering concepts through a sample banking dataset.

## Architecture

**Bronze → Silver → Gold**

| Layer | Description |
|---|---|
| Bronze | Raw customer, account, and transaction data ingestion into Delta tables. |
| Silver | Data cleaning, deduplication, validation, incremental processing, and rejected-record handling. |
| Gold | Customer-level aggregations for business reporting and analysis. |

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
├── notebooks/
│   ├── 01_Bronze_Ingestion.py
│   ├── 02_Silver_Transformation.py
│   ├── 03_Gold_Aggregation.py
│   └── 04_Pipeline_Orchestration.ipynb
│
├── Screenshots/
│   ├── pipeline_success.png
│   ├── silver_validation.png
│   └── Gold_table.csv
│
└── README.md
```

## Pipeline Implementation

### 1. Bronze – Data Ingestion

- Ingests customer, account, and transaction datasets.
- Stores raw data in Delta tables.
- Supports incremental batch ingestion.
- Maintains raw data for downstream processing.

### 2. Silver – Data Transformation

- Performs data validation and cleansing.
- Handles duplicate records.
- Validates customer and account references.
- Separates invalid records into rejected-record tables.
- Uses Delta Lake MERGE operations for incremental inserts and updates.
- Tracks processed batches using a pipeline control table.
- Prevents successfully processed batches from being reprocessed.

### 3. Gold – Business Aggregation

Creates a customer-level summary containing:

- Total account balance
- Total number of accounts
- Total transaction amount
- Total credit amount
- Total debit amount
- Transaction count

The final Gold table is stored as a Delta table for downstream reporting and analysis.

### 4. Pipeline Orchestration

Uses `dbutils.notebook.run()` to execute Bronze, Silver, and Gold notebooks sequentially.

Includes:

- Sequential notebook execution
- Exception handling using try-except
- Pipeline execution status
- Execution start and end timestamps
- Total pipeline duration
- Record-count verification

## Delta Tables

| Layer | Tables |
|---|---|
| Bronze | `bronze_customer`, `bronze_account`, `bronze_transaction` |
| Silver | `silver_customer`, `silver_account`, `silver_transaction` |
| Rejected | `rejected_customer`, `rejected_account`, `rejected_transaction` |
| Control | `pipeline_batch_control` |
| Gold | `gold_customer_summary` |

All tables are stored under the `banking` catalog.

## Pipeline Execution Results

The complete end-to-end pipeline was successfully executed.

| Metric | Result |
|---|---:|
| Pipeline Status | SUCCESS |
| Execution Duration | 2 min 15 sec |
| Valid Customers | 10 |
| Valid Accounts | 11 |
| Valid Transactions | 14 |
| Rejected Customers | 2 |
| Rejected Accounts | 1 |
| Rejected Transactions | 3 |

### Pipeline Execution

![Pipeline Success](Screenshots/pipeline_success.png)

### Silver Data Validation

The following record counts were verified in the Silver and rejected-record tables.

| Table | Records |
|---|---:|
| `silver_customer` | 10 |
| `silver_account` | 11 |
| `silver_transaction` | 14 |
| `rejected_customer` | 2 |
| `rejected_account` | 1 |
| `rejected_transaction` | 3 |

![Silver Validation](Screenshots/silver_validation.png)

### Gold Customer Summary

The Gold customer summary contains aggregated banking metrics for all valid customers.

[View / Download Gold Customer Summary CSV](Screenshots/Gold_table.csv)

## Key Concepts Demonstrated

- Medallion Architecture
- Incremental Data Processing
- Delta Lake MERGE Operations
- Data Quality Validation
- Data Deduplication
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

[Project Repository](https://github.com/KashishDhoot11/banking-medallion-data-pipeline)
