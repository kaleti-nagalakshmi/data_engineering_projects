# Manufacturing Production & Quality Analytics
### End-to-End Data Engineering Project

##  Project Overview

This project focuses on building an end-to-end manufacturing data pipeline using **Databricks, PySpark, Delta Lake, and Lakeflow Spark Declarative Pipelines**.

The objective is to process manufacturing data from multiple CSV files, perform data cleaning and validation, create business-ready analytics tables, and develop an interactive dashboard to monitor production performance, machine efficiency, product quality, and downtime.

##  Business Problem

Manufacturing companies collect operational data from different factories, machines, production activities, quality inspections, and machine downtime records.

Managing these datasets manually can lead to:
- Missing and duplicate records.
- Inconsistent factory and product information.
- Invalid production quantities.
- Incorrect quality metrics.
- Unreliable machine downtime reporting.

This project addresses these challenges by developing an automated and structured data pipeline.

##  Technologies Used

- **Databricks** – Data engineering platform
- **PySpark** – Data processing and transformation
- **Delta Lake** – Data storage
- **Lakeflow Spark Declarative Pipelines** – Pipeline development
- **Auto Loader** – Incremental file ingestion
- **Databricks Workflows** – Job orchestration
- **Databricks AI/BI Dashboard** – Data visualization

##  Source Datasets

The project uses four CSV files:

| Dataset | Description |
|---|---|
| machines.csv | Machine and factory details |
| production.csv | Production activities and output |
| quality_inspections.csv | Product quality inspection records |
| machine_downtime.csv | Machine downtime information |

##  Project Architecture
![Architecture](images/Architecture.png)


### 1. Bronze Layer – Raw Data Ingestion

- Ingested four CSV files using Auto Loader.
- Preserved original source records.
- Added ingestion timestamp and source file name.
- Stored data as Delta streaming tables.

### 2. Silver Layer – Data Cleaning & Validation

- Removed unwanted spaces and standardized text.
- Converted columns into appropriate data types.
- Validated missing and duplicate records.
- Applied business validation rules.
- Separated valid and rejected records.
- Added validation reasons for rejected records.

### 3. Gold Layer – Business Analytics

Created four analytical tables:

| Gold Table | Purpose |
|---|---|
| gold_daily_production | Daily production analysis |
| gold_machine_performance | Machine performance analysis |
| gold_quality_analysis | Product quality analysis |
| gold_downtime_analysis | Machine downtime analysis |

##  Data Pipeline Workflow

![Data Pipeline Workflow](images/manufacturing_ETL_pipeline.png)

**CSV Files → Bronze → Silver → Gold → Lakeflow SDP → Databricks Workflows → AI/BI Dashboard**

Lakeflow Spark Declarative Pipelines manages the dependencies between data layers, while Databricks Workflows orchestrates pipeline execution and validation tasks.

##  Key Performance Indicators (KPIs)

The project focuses on the following manufacturing metrics:

- Total Production
- Ideal Production
- Output vs Ideal Percentage
- Total Production Runs
- Total Run Minutes
- Total Downtime
- Total Inspected Units
- Total Defective Units
- Total Good Units
- Defect Rate Percentage

##  Dashboard

The manufacturing analytics dashboard is organized into three reporting pages.

### Page 1: Production Overview
- Total production output
- Actual vs ideal production
- Factory-wise production
- Product category-wise production
- Daily production trends

### Page 2: Machine Performance
- Machine-wise production output
- Machine performance percentage
- Total downtime
- Machine performance comparison

### Page 3: Quality & Downtime
- Total inspected units
- Total defective units
- Total good units
- Defect rate percentage
- Defect type distribution
- Downtime by reason
- Machine-wise downtime

### Dashboard Filters
- Production Date
- Factory
- Product Category
- Machine
- Production Line
- Defect Type
- Downtime Reason

##  Business Questions Answered

1. How many units were produced?
2. What is the actual output compared with ideal production?
3. Which factory produced the highest output?
4. Which product category contributes the most production?
5. Which machine produced the highest output?
6. Which machines have the highest downtime?
7. What is the overall defect rate?
8. Which defect type occurs most frequently?
9. Which products have the highest defective units?
10. What are the major reasons for downtime?
11. How many records were rejected?
12. How much source data was successfully processed?

##  Data Quality & Validation

Implemented validation checks for:

- Missing identifiers.
- Duplicate primary keys.
- Invalid dates and timestamps.
- Negative production quantities.
- Invalid production durations.
- Defective units exceeding inspected units.
- Quality unit mismatches.
- Invalid downtime durations.
- Invalid maintenance flags.

**Data reconciliation:**

Bronze Records = Valid Records + Rejected Records

This ensures data consistency across the pipeline.

##  Final Deliverables

- Four Bronze raw ingestion tables.
- Silver validated, valid, and rejected datasets.
- Four Gold analytical tables.
- One Lakeflow Spark Declarative Pipeline.
- One Databricks Workflow.
- One optional validation notebook.
- One AI/BI Dashboard with three pages.

##  Project Outcome

This project demonstrates an end-to-end data engineering solution for manufacturing analytics.

It transforms raw operational data into structured, validated, and business-ready datasets, helping manufacturing teams monitor production output, evaluate machine performance, identify quality issues, and understand downtime.

---

**Project Domain:** Manufacturing & Data Engineering

**Architecture:** Medallion Architecture (Bronze, Silver, Gold)

**Platform:** Databricks

**Processing:** PySpark

**Reporting:** Databricks AI/BI Dashboard
