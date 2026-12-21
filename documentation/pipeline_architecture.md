# Global Partners Analytics – Data Pipeline Architecture

## 1. Pipeline Overview

The project uses AWS Glue to extract restaurant transaction data from Amazon RDS SQL Server, process it through Bronze, Silver, and Gold Delta Lake layers in Amazon S3, and make the resulting analytical tables available through a Streamlit dashboard.

**Pipeline Flow:**

Amazon RDS SQL Server → AWS Glue → S3 Bronze → S3 Silver → S3 Gold → Streamlit Dashboard

| Component | Responsibility |
|---|---|
| Amazon RDS SQL Server | Stores the three source tables: `order_items`, `order_item_options`, and `date_dim`. |
| AWS Glue | Extracts, transforms, and processes the source data. |
| Bronze | Stores extracted source data with ingestion metadata where applicable. |
| Silver | Cleans, standardizes, validates, and prepares data for analysis. |
| Gold | Produces seven analytical tables for business reporting. |
| Streamlit | Loads Gold tables and displays interactive business metrics and insights. |

## 2. Bronze – Raw Data Ingestion

**Glue Job:** global-partners-bronze

The Bronze job extracts all three source tables from RDS. Processing strategies differ based on the structure and reliability of each table's record identifiers.

| Source Table | Write Strategy | Processing |
|---|---|---|
| `order_items` | Hash comparison + Delta MERGE | Compares source records with existing Bronze records to identify new and modified records. |
| `order_item_options` | Full overwrite | Replaces the existing Bronze dataset with the latest complete source extraction while preserving repeated records. |
| `date_dim` | Full processing | Uses the source calendar as a reference for calendar generation. |

For `order_items`, row hashes identify changes in record contents. Delta MERGE inserts new records and updates modified records using the composite business key `ORDER_ID + LINEITEM_ID`.

Two ingestion timestamps are maintained:

- `bronze_ingested_at`: Timestamp when a record first enters Bronze.
- `bronze_updated_at`: Timestamp when a record is initially ingested or subsequently modified.

The original ingestion timestamp is preserved when an existing record is updated.

## 3. Silver – Data Cleaning and Transformation

Three separate AWS Glue jobs process the Bronze tables.

| Silver Table | Processing Strategy | Write Strategy |
|---|---|---|
| `silver_order_items` | Incremental processing using `bronze_updated_at`, followed by cleaning, validation, and quarantine handling. | Delta MERGE |
| `silver_order_item_options` | Full dataset processing, data type standardization, validation, and parent-child relationship checks. | Full overwrite |
| `silver_date_dim` | Generates and validates the complete 2020–2024 calendar, including date attributes and US holidays. | Full overwrite |

**Incremental Processing – order_items**

The Silver job uses `bronze_updated_at` as its watermark to identify new and modified Bronze records. Valid records are inserted or updated in Silver, invalid records are directed to Quarantine, and deletion markers are propagated where applicable.

The watermark advances only after successful Silver processing.

**Full Processing – order_item_options**

The complete Bronze dataset is read and processed on each run. This job runs after the `order_items` Silver job successfully completes because it depends on the processed parent records for its parent-child relationship checks.

Repeated source records are preserved, and unmatched parent-child relationships are flagged for downstream review.

**Full Processing – date_dim**

The calendar is generated for January 1, 2020, through December 31, 2024. Calendar attributes, weekends, and US holiday dates are derived and validated before the Silver table is overwritten.

## 4. Gold – Analytical Processing

**Glue Job:** global-partners-gold

The Gold job reads the complete Silver datasets, performs the required joins and aggregations, and rebuilds all seven analytical tables.

| Gold Table | Purpose |
|---|---|
| `date_dim` | Shared calendar dimension for time-based analysis. |
| `customer_analytics` | Customer lifetime value, RFM segmentation, and churn-risk indicators. |
| `location_analytics` | Restaurant revenue, order volume, and average order value. |
| `daily_sales_trends` | Daily revenue and order metrics. |
| `weekly_sales_trends` | Weekly revenue and order metrics. |
| `monthly_sales_trends` | Monthly revenue and order metrics. |
| `loyalty_analytics` | Customer purchasing metrics grouped by recorded loyalty status. |

**Write Strategy: Full Overwrite**

All seven Gold tables are fully overwritten during each successful pipeline run.

This approach ensures that analytical metrics are recalculated from the complete Silver datasets, including changes that may affect historical aggregations and customer classifications. A Silver-to-Gold watermark is therefore unnecessary.

## 5. Orchestration

An AWS Glue Workflow coordinates the Bronze, Silver, and Gold jobs.

![Global Partners ETL Workflow](../diagrams/global-partners-etl-workflow.png)

- Bronze extraction runs first.
- The `order_items` Silver job runs before the `order_item_options` Silver job.
- The `order_item_options` job runs only after `order_items` successfully completes because it requires the processed parent records for its relationship checks.
- The `date_dim` Silver job processes the calendar independently.
- Gold processing runs after all required Silver jobs complete successfully.
- The Streamlit dashboard reads the resulting Gold tables.

The separate Silver jobs allow the source datasets to be processed independently where dependencies permit while maintaining the required processing order before Gold aggregation.

## 6. Key Processing Decisions

| Decision | Reason |
|---|---|
| Hash comparison and Delta MERGE for `order_items` | The composite business key is usable for identifying existing records and detecting changes in record contents. |
| Full overwrite for `order_item_options` | No reliable unique record identifier exists for incremental matching. Repeated records are preserved rather than deduplicated. |
| Full overwrite for `date_dim` | The calendar is a small, generated reference table with a fixed date range. |
| Full overwrite for Gold | Recalculating from complete Silver datasets keeps analytical metrics consistent without requiring downstream watermarks. |
| Exclusion of discount effectiveness | The source data does not provide sufficient confirmed discount information to measure discount impact reliably. |
