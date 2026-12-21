# Global Partners Analytics 

An end-to-end data engineering and business intelligence project using restaurant sales data. The project takes source data from SQL Server, processes it through an AWS data pipeline, and makes the results easier to explore through a Streamlit dashboard.

## About the Project

The source data consists of restaurant sales records stored in Amazon RDS SQL Server. AWS Glue extracts and processes the data, organizing it into Bronze, Silver, and Gold layers in Amazon S3 using Delta Lake.

The dashboard uses the Gold tables to display business metrics and insights across six areas:

- **Revenue Trends** – How daily, weekly, and monthly revenue and order patterns change over time.
- **Customer Segmentation** – How customers are grouped by lifetime value, purchasing behavior, and loyalty activity.
- **Customer Retention** – How customer recency and purchasing behavior relate to churn risk.
- **Loyalty Program Analysis** – How lifetime value, average spend, and repeat purchase rates compare across recorded loyalty statuses.
- **Location Performance** – How restaurant locations compare in revenue and order volume.
- **Holiday Sales Analysis** – How sales activity on recognized holidays compares with non-holiday dates.

## The Pipeline

Amazon RDS SQL Server → AWS Glue → Amazon S3 (Bronze → Silver → Gold) → Streamlit

The pipeline uses AWS Glue jobs to extract, transform, and organize the source data into Delta Lake tables. The Gold layer contains aggregated sales trends, customer analytics, location performance, loyalty metrics, and a shared date dimension. 

## Tools and Technologies

- AWS RDS, S3, Glue
- Python, SQL, and PySpark
- Delta Lake
- Streamlit, Pandas, and Plotly

## Repository Contents

- `app.py` – Main Streamlit business analytics dashboard.
- `data/` – Data loading utilities for retrieving Gold Delta tables from Amazon S3.
- `pages/` – Additional Streamlit dashboard pages.
- `.streamlit/` – Streamlit theme and application configuration. Local secrets are excluded from version control.
- `glue_jobs/` – AWS Glue Python scripts for Bronze ingestion, Silver transformations, and Gold analytical processing.
- `documentation/` – Data pipeline architecture and Gold Table Data Dictionary.
- `diagrams/` – ETL workflow architecture diagram.
- `images/` – Dashboard screenshots and visual documentation.
- `requirements.txt` – Python packages required to run the dashboard.
- `.gitignore` – Files and folders excluded from version control.
- `README.md` – Project overview, technologies, pipeline summary, and documentation links.

## Data Documentation

See the [Gold Table Data Dictionary](documentation/gold-table-dictionary.md) for table schemas, field definitions, metric calculations, and data population rules.

See the [Data Pipeline Architecture](documentation/pipeline_architecture.md) for the pipeline workflow, ETL processing strategies, orchestration, and key design decisions.

The dashboard is deployed through Streamlit Community Cloud and retrieves its Gold data directly from Amazon S3.

## Dashboard Preview

![Dashboard Screenshot 1](images/dashboard_1.png)

![Dashboard Screenshot 2](images/dashboard_2.png)

![Dashboard Screenshot 3](images/dashboard_3.png)

![Dashboard Screenshot 4](images/dashboard_4.png)

![Dashboard Screenshot 5](images/dashboard_5.png)

![Dashboard Screenshot 6](images/dashboard_6.png)

![Dashboard Screenshot 7](images/dashboard_7.png)

![Dashboard Screenshot 8](images/dashboard_8.png)

![Dashboard Screenshot 9](images/dashboard_9.png)

![Dashboard Screenshot 10](images/dashboard_10.png)

![Dashboard Screenshot 11](images/dashboard_11.png)

![Dashboard Screenshot 11](images/dashboard_12.png)

