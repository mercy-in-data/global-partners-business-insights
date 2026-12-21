import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,when, lit, max,
    sum, coalesce, to_date, countDistinct, round,
    add_months, datediff, percent_rank
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# --------------------------------------------------
# 1. Read Glue job parameters
# --------------------------------------------------

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "BUCKET_NAME"]
)

job_name = args["JOB_NAME"]
bucket_name = args["BUCKET_NAME"]

# --------------------------------------------------
# 2. Initialize Spark and Glue
# --------------------------------------------------
sc = SparkContext.getOrCreate()

glueContext = GlueContext(sc)

spark = glueContext.spark_session

job = Job(glueContext)

job.init(job_name, args)

# ==================================================
# GOLD 1: DATE_DIM
# ==================================================

# --------------------------------------------------
# 1. Read Silver date_dim and Write Gold date_dim
# --------------------------------------------------

silver_date_dim_path = f"s3://{bucket_name}/silver/date_dim/"
gold_date_dim_path = f"s3://{bucket_name}/gold/date_dim/"

silver_date_dim_df = (
    spark.read
    .format("delta")
    .load(silver_date_dim_path)
)

(
    silver_date_dim_df.write
    .format("delta")
    .mode("overwrite")
    .save(gold_date_dim_path)
)

print("Gold date_dim written successfully.")

gold_date_dim_df = (
    spark.read
    .format("delta")
    .load(gold_date_dim_path)
)

silver_count = silver_date_dim_df.count()
gold_count = gold_date_dim_df.count()

print(f"Silver records: {silver_count}")
print(f"Gold records: {gold_count}")

if silver_count != gold_count:
    raise ValueError("Gold date_dim record count does not match Silver.")

print("Gold date_dim verification passed.")

# ==================================================
# GOLD 2: DAILY_SALES_TRENDS
# ==================================================

# --------------------------------------------------
# 1. Read Silver order_items
# --------------------------------------------------

silver_order_items_path = f"s3://{bucket_name}/silver/order_items/"

order_items_df = (
    spark.read
    .format("delta")
    .load(silver_order_items_path)
)

# Exclude development records
order_items_df = order_items_df.filter(
    col("app_name") != "Alltown Fresh - DEVELOPMENT"
)

# --------------------------------------------------
# 2. Calculate Base Item Revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "base_item_revenue",
    col("item_price") * col("item_quantity")
)

# --------------------------------------------------
# 3. Read Silver order_item_options
# --------------------------------------------------

silver_options_path = f"s3://{bucket_name}/silver/order_item_options/"

options_df = (
    spark.read
    .format("delta")
    .load(silver_options_path)
)

# --------------------------------------------------
# 4. Calculate option revenue
# --------------------------------------------------

options_df = options_df.withColumn(
    "option_revenue",
    col("option_price") * col("option_quantity")
)

# --------------------------------------------------
# 5. Aggregate option revenue by order item
# --------------------------------------------------

options_revenue_df = (
    options_df
    .groupBy("order_id", "lineitem_id")
    .agg(
        sum("option_revenue").alias("total_option_revenue")
    )
)

# --------------------------------------------------
# 6. Join option revenue to order items
# --------------------------------------------------

order_items_df = order_items_df.join(
    options_revenue_df,
    on=["order_id", "lineitem_id"],
    how="left"
)

# --------------------------------------------------
# 7. Replace missing option revenue with zero
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "total_option_revenue",
    coalesce(col("total_option_revenue"), lit(0))
)

# --------------------------------------------------
# 8. Calculate total order item revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "total_item_revenue",
    col("base_item_revenue") + col("total_option_revenue")
)

# --------------------------------------------------
# 9. Derive transaction date
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "date",
    to_date(col("creation_time_utc"))
)

# --------------------------------------------------
# 10. Aggregate Daily Sales
# --------------------------------------------------

daily_sales_df = (
    order_items_df
    .groupBy("date")
    .agg(
        sum("total_item_revenue").alias("total_revenue"),
        countDistinct("order_id").alias("total_orders")
    )
    .withColumn(
        "average_order_value",
        round(col("total_revenue") / col("total_orders"), 2)
    )
)

# --------------------------------------------------
# 11. Write Gold Daily Sales Trends
# --------------------------------------------------

gold_daily_sales_path = f"s3://{bucket_name}/gold/daily_sales_trends/"

(
    daily_sales_df.write
    .format("delta")
    .mode("overwrite")
    .save(gold_daily_sales_path)
)

print("Gold daily_sales_trends written successfully.")

# ==================================================
# GOLD 3: WEEKLY_SALES_TRENDS
# ==================================================

# --------------------------------------------------
# 1. Assign year, month, and week to transactions
# --------------------------------------------------

order_items_df = order_items_df.join(
    silver_date_dim_df.select(
        col("full_date").alias("date"),
        col("year").alias("sales_year"),
        col("month").alias("sales_month"),
        col("week").alias("sales_week")
    ),
    on="date",
    how="inner"
)

# --------------------------------------------------
# 2. Aggregate weekly sales
# --------------------------------------------------

weekly_sales_df = (
    order_items_df
    .groupBy("sales_year", "sales_week")
    .agg(
        sum("total_item_revenue").alias("total_revenue"),
        countDistinct("order_id").alias("total_orders")
    )
    .withColumn(
        "average_order_value",
        round(col("total_revenue") / col("total_orders"), 2)
    )
)

# --------------------------------------------------
# 3. Write Gold Weekly Sales Trends
# --------------------------------------------------

gold_weekly_sales_path = f"s3://{bucket_name}/gold/weekly_sales_trends/"

(
    weekly_sales_df.write
    .format("delta")
    .mode("overwrite")
    .save(gold_weekly_sales_path)
)

print("Gold weekly_sales_trends written successfully.")

# ==================================================
# GOLD 4: MONTHLY_SALES_TRENDS
# ==================================================

# --------------------------------------------------
# 1. Aggregate Monthly Sales
# --------------------------------------------------

monthly_sales_df = (
    order_items_df
    .groupBy("sales_year", "sales_month")
    .agg(
        sum("total_item_revenue").alias("total_revenue"),
        countDistinct("order_id").alias("total_orders")
    )
    .withColumn(
        "average_order_value",
        round(col("total_revenue") / col("total_orders"), 2)
    )
)

# --------------------------------------------------
# 2. Write Gold Monthly Sales Trends
# --------------------------------------------------

gold_monthly_sales_path = f"s3://{bucket_name}/gold/monthly_sales_trends/"

(
    monthly_sales_df.write
    .format("delta")
    .mode("overwrite")
    .save(gold_monthly_sales_path)
)

print("Gold monthly_sales_trends written successfully.")

# ==================================================
# Gold 5: Customer_Analytics
# ==================================================

# --------------------------------------------------
# 1. Read Silver Order_Items
# --------------------------------------------------

order_items_df = (
    spark.read
    .format("delta")
    .load(silver_order_items_path)
)

order_items_df = order_items_df.filter(
    (col("app_name") != "Alltown Fresh - DEVELOPMENT") &
    (col("user_id").isNotNull())
)
# --------------------------------------------------
# 2. Calculate Base Item Revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "base_item_revenue",
    col("item_price") * col("item_quantity")
)

# --------------------------------------------------
# 3. Read Silver Order_Item_Options
# --------------------------------------------------

order_item_options_df = (
    spark.read
    .format("delta")
    .load(silver_options_path)
)

# --------------------------------------------------
# 4. Calculate Option Revenue
# --------------------------------------------------

order_item_options_df = order_item_options_df.withColumn(
    "option_revenue",
    col("option_price") * col("option_quantity")
)

# --------------------------------------------------
# 5. Aggregate Option Revenue by Order Item
# --------------------------------------------------

option_revenue_df = order_item_options_df.groupBy(
    "order_id",
    "lineitem_id"
).agg(
    sum("option_revenue").alias("total_option_revenue")
)

# --------------------------------------------------
# 6. Join Option Revenue to Order Items
# --------------------------------------------------

order_items_df = order_items_df.join(
    option_revenue_df,
    on=["order_id", "lineitem_id"],
    how="left"
)

# --------------------------------------------------
# 7. Calculate Total Order Item Revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "total_option_revenue",
    coalesce(col("total_option_revenue"), lit(0))
)

order_items_df = order_items_df.withColumn(
    "total_order_item_revenue",
    col("base_item_revenue") + col("total_option_revenue")
)

# --------------------------------------------------
# 8. Calculate Customer Purchasing Metrics
# --------------------------------------------------

# Define reference date and recent-period window
reference_date = to_date(lit("2024-02-21"))
recent_period_start = add_months(reference_date, -12)

# Convert transaction timestamp to calendar date
order_items_df = order_items_df.withColumn(
    "order_date",
    to_date(col("creation_time_utc"))
)

# Aggregate purchasing metrics by customer
customer_metrics_df = order_items_df.groupBy(
    "user_id"
).agg(
    sum("total_order_item_revenue").alias("total_lifetime_spend"),

    max("order_date").alias("last_order_date"),

    countDistinct(
        when(
            (col("order_date") >= recent_period_start) &
            (col("order_date") <= reference_date),
            col("order_id")
        )
    ).alias("frequency"),

    sum(
        when(
            (col("order_date") >= recent_period_start) &
            (col("order_date") <= reference_date),
            col("total_order_item_revenue")
        ).otherwise(lit(0))
    ).alias("monetary_value")
)

# Calculate days since the customer's last order
customer_metrics_df = customer_metrics_df.withColumn(
    "recency_days",
    datediff(reference_date, col("last_order_date"))
).drop("last_order_date")

# --------------------------------------------------
# 9. Assign CLV Segments
# --------------------------------------------------

clv_window = Window.orderBy(
    col("total_lifetime_spend")
)

customer_metrics_df = customer_metrics_df.withColumn(
    "clv_percentile",
    percent_rank().over(clv_window)
)

customer_metrics_df = customer_metrics_df.withColumn(
    "clv_segment",
    when(col("clv_percentile") >= 0.75, "High")
    .when(col("clv_percentile") >= 0.25, "Medium")
    .otherwise("Low")
).drop("clv_percentile")

# --------------------------------------------------
# 10. Calculate RFM Scores
# --------------------------------------------------

# Define ranking windows
recency_window = Window.orderBy(col("recency_days").desc())
frequency_window = Window.orderBy(col("frequency"))
monetary_window = Window.orderBy(col("monetary_value"))

# Calculate relative percentiles
customer_metrics_df = (
    customer_metrics_df
    .withColumn("recency_percentile", percent_rank().over(recency_window))
    .withColumn("frequency_percentile", percent_rank().over(frequency_window))
    .withColumn("monetary_percentile", percent_rank().over(monetary_window))
)

# Assign RFM scores
customer_metrics_df = (
    customer_metrics_df
    .withColumn(
        "recency_score",
        when(col("recency_percentile") >= 0.6667, 3)
        .when(col("recency_percentile") >= 0.3333, 2)
        .otherwise(1)
    )
    .withColumn(
        "frequency_score",
        when(col("frequency_percentile") >= 0.6667, 3)
        .when(col("frequency_percentile") >= 0.3333, 2)
        .otherwise(1)
    )
    .withColumn(
        "monetary_score",
        when(col("monetary_percentile") >= 0.6667, 3)
        .when(col("monetary_percentile") >= 0.3333, 2)
        .otherwise(1)
    )
    .drop(
        "recency_percentile",
        "frequency_percentile",
        "monetary_percentile"
    )
)

# --------------------------------------------------
# 11. Assign RFM Segments
# --------------------------------------------------

customer_metrics_df = customer_metrics_df.withColumn(
    "rfm_segment",
    when(
        (col("recency_score") == 3) &
        (col("frequency_score") == 3) &
        (col("monetary_score") == 3),
        "Best Customers"
    )
    .when(
        col("frequency_score") == 3,
        "Loyal Customers"
    )
    .when(
        (col("recency_score") == 3) &
        (col("frequency_score").isin(1, 2)),
        "Potential Customers"
    )
    .when(
        col("recency_score") == 1,
        "At-Risk Customers"
    )
    .otherwise("Other Customers")
)

# --------------------------------------------------
# 12. Assign Churn Risk Indicators
# --------------------------------------------------

customer_metrics_df = customer_metrics_df.withColumn(
    "churn_risk_indicator",
    when(col("recency_days") <= 30, "Low")
    .when(col("recency_days") <= 60, "Medium")
    .otherwise("High")
)

# --------------------------------------------------
# 13. Write Gold Customer_Analytics
# --------------------------------------------------

gold_customer_analytics_path = f"s3://{bucket_name}/gold/customer_analytics/"

# Select final Gold columns
customer_analytics_df = customer_metrics_df.select(
    "user_id",
    "total_lifetime_spend",
    "clv_segment",
    "recency_days",
    "frequency",
    "monetary_value",
    "rfm_segment",
    "churn_risk_indicator"
)

# Write customer analytics to Gold
customer_analytics_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_customer_analytics_path)

# --------------------------------------------------
# 14. Verify Gold Customer_Analytics
# --------------------------------------------------

gold_customer_analytics_df = (
    spark.read
    .format("delta")
    .load(gold_customer_analytics_path)
)

# Compare source and Gold customer counts
source_customer_count = order_items_df.select("user_id").distinct().count()
gold_customer_count = gold_customer_analytics_df.count()
unique_customer_count = gold_customer_analytics_df.select("user_id").distinct().count()

print(f"Source customers: {source_customer_count}")
print(f"Gold customers: {gold_customer_count}")
print(f"Unique Gold customers: {unique_customer_count}")

# Verify final schema
expected_columns = [
    "user_id",
    "total_lifetime_spend",
    "clv_segment",
    "recency_days",
    "frequency",
    "monetary_value",
    "rfm_segment",
    "churn_risk_indicator"
]

if gold_customer_analytics_df.columns != expected_columns:
    raise ValueError("Gold customer_analytics schema does not match expected columns.")

# Verify customer grain and record count
if source_customer_count != gold_customer_count:
    raise ValueError("Gold customer count does not match source customer count.")

if gold_customer_count != unique_customer_count:
    raise ValueError("Gold customer_analytics contains duplicate user_id values.")

if gold_customer_analytics_df.filter(col("user_id").isNull()).limit(1).count() > 0:
    raise ValueError("Gold customer_analytics contains null user_id values.")

print("Gold customer_analytics verification passed.")

# ==================================================
# GOLD 6: LOCATION_ANALYTICS
# ==================================================

# --------------------------------------------------
# 1. Read Silver Order_Items and Exclude Development Records
# --------------------------------------------------

order_items_df = (
    spark.read
    .format("delta")
    .load(silver_order_items_path)
)

order_items_df = order_items_df.filter(
    col("app_name") != "Alltown Fresh - DEVELOPMENT"
)

# --------------------------------------------------
# 2. Calculate Base Item Revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "base_item_revenue",
    col("item_price") * col("item_quantity")
)

# --------------------------------------------------
# 3. Read Silver Order_Item_Options and Calculate Option Revenue
# --------------------------------------------------

options_df = (
    spark.read
    .format("delta")
    .load(silver_options_path)
)

options_df = options_df.withColumn(
    "option_revenue",
    col("option_price") * col("option_quantity")
)

# --------------------------------------------------
# 4. Aggregate Option Revenue by Parent Order Item
# --------------------------------------------------

options_df = (
    options_df
    .groupBy("order_id", "lineitem_id")
    .agg(
        sum("option_revenue").alias("total_option_revenue")
    )
)

# --------------------------------------------------
# 5. Join Option Revenue to Parent Order Items
# --------------------------------------------------

order_items_df = order_items_df.join(
    options_df,
    on=["order_id", "lineitem_id"],
    how="left"
)

# --------------------------------------------------
# 6. Calculate Total Order Item Revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "total_option_revenue",
    coalesce(col("total_option_revenue"), lit(0))
)

order_items_df = order_items_df.withColumn(
    "total_order_item_revenue",
    col("base_item_revenue") + col("total_option_revenue")
)

# --------------------------------------------------
# 7. Aggregate Revenue, Orders, and AOV by Restaurant
# --------------------------------------------------

location_analytics_df = (
    order_items_df
    .groupBy("restaurant_id")
    .agg(
        sum("total_order_item_revenue").alias("total_revenue"),
        countDistinct("order_id").alias("total_orders")
    )
    .withColumn(
        "average_order_value",
        round(col("total_revenue") / col("total_orders"), 2)
    )
)

# --------------------------------------------------
# 8. Write Gold Location_Analytics
# --------------------------------------------------

gold_location_analytics_path = f"s3://{bucket_name}/gold/location_analytics/"

location_analytics_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_location_analytics_path)

# --------------------------------------------------
# 9. Verify Gold Location_Analytics
# --------------------------------------------------

gold_location_analytics_df = (
    spark.read
    .format("delta")
    .load(gold_location_analytics_path)
)

assert gold_location_analytics_df.count() == location_analytics_df.count()

assert gold_location_analytics_df.columns == [
    "restaurant_id",
    "total_revenue",
    "total_orders",
    "average_order_value"
]

# ==================================================
# GOLD 7: LOYALTY_ANALYTICS
# ==================================================

# --------------------------------------------------
# 1. Read Silver Order_Items and Exclude Development Records
# --------------------------------------------------

order_items_df = (
    spark.read
    .format("delta")
    .load(silver_order_items_path)
)

order_items_df = order_items_df.filter(
    (col("app_name") != "Alltown Fresh - DEVELOPMENT") &
    (col("user_id").isNotNull())
)

# --------------------------------------------------
# 2. Calculate Base Item Revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "base_item_revenue",
    col("item_price") * col("item_quantity")
)

# --------------------------------------------------
# 3. Read Silver Order_Item_Options and Calculate Option Revenue
# --------------------------------------------------

options_df = (
    spark.read
    .format("delta")
    .load(silver_options_path)
)

options_df = options_df.withColumn(
    "option_revenue",
    col("option_price") * col("option_quantity")
)

# --------------------------------------------------
# 4. Aggregate Option Revenue by Parent Order Item
# --------------------------------------------------

options_df = (
    options_df
    .groupBy("order_id", "lineitem_id")
    .agg(
        sum("option_revenue").alias("total_option_revenue")
    )
)

# --------------------------------------------------
# 5. Join Option Revenue to Parent Order Items
# --------------------------------------------------

order_items_df = order_items_df.join(
    options_df,
    on=["order_id", "lineitem_id"],
    how="left"
)

# --------------------------------------------------
# 6. Calculate Total Order Item Revenue
# --------------------------------------------------

order_items_df = order_items_df.withColumn(
    "total_option_revenue",
    coalesce(col("total_option_revenue"), lit(0))
)

order_items_df = order_items_df.withColumn(
    "total_order_item_revenue",
    col("base_item_revenue") + col("total_option_revenue")
)

# --------------------------------------------------
# 7. Aggregate Customer Spending by Loyalty Status
# --------------------------------------------------

loyalty_analytics_df = (
    order_items_df
    .groupBy("user_id", "is_loyalty")
    .agg(
        sum("total_order_item_revenue").alias("lifetime_value"),
        countDistinct("order_id").alias("total_orders")
    )
    .withColumn(
        "average_spend",
        round(col("lifetime_value") / col("total_orders"), 2)
    )
)

# --------------------------------------------------
# 8. Convert Loyalty Status to Descriptive Labels
# --------------------------------------------------

loyalty_analytics_df = loyalty_analytics_df.withColumn(
    "loyalty_status",
    when(col("is_loyalty") == True, lit("Loyalty"))
    .otherwise(lit("Non-Loyalty"))
).drop("is_loyalty")

loyalty_analytics_df = loyalty_analytics_df.select(
    "user_id",
    "loyalty_status",
    "lifetime_value",
    "total_orders",
    "average_spend"
)

# --------------------------------------------------
# 9. Write Gold Loyalty_Analytics
# --------------------------------------------------

gold_loyalty_analytics_path = f"s3://{bucket_name}/gold/loyalty_analytics/"

loyalty_analytics_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_loyalty_analytics_path)
    
# --------------------------------------------------
# 10. Verify Gold Loyalty_Analytics
# --------------------------------------------------

gold_loyalty_analytics_df = (
    spark.read
    .format("delta")
    .load(gold_loyalty_analytics_path)
)

assert gold_loyalty_analytics_df.count() == loyalty_analytics_df.count()

assert gold_loyalty_analytics_df.columns == [
    "user_id",
    "loyalty_status",
    "lifetime_value",
    "total_orders",
    "average_spend"
]

# ==================================================
# Mark the Glue job as successfully completed
# ==================================================

job.commit()