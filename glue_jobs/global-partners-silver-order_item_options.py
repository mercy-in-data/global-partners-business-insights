import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col, trim, when, lit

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

# --------------------------------------------------
# 3. Define S3 input and output paths
# --------------------------------------------------

bronze_order_item_options_path = (
    f"s3://{bucket_name}/bronze/order_item_options/"
)

silver_order_items_path = (
    f"s3://{bucket_name}/silver/order_items/"
)

silver_order_item_options_path = (
    f"s3://{bucket_name}/silver/order_item_options/"
)

quarantine_order_item_options_path = (
    f"s3://{bucket_name}/quarantine/order_item_options/"
)

# --------------------------------------------------
# 4. Read Bronze order_item_options
# --------------------------------------------------

bronze_df = (
    spark.read
    .format("delta")
    .load(bronze_order_item_options_path)
)

print("Bronze order_item_options count:", bronze_df.count())

# --------------------------------------------------
# 5. Rename columns to lowercase
# --------------------------------------------------
silver_df = bronze_df

for column in silver_df.columns:
    silver_df = silver_df.withColumnRenamed(column, column.lower())
    
# --------------------------------------------------
# 6. Convert column data types
# --------------------------------------------------

column_types = {
    "order_id": "string",
    "lineitem_id": "string",
    "option_group_name": "string",
    "option_name": "string",
    "option_price": "decimal(18,2)",
    "option_quantity": "integer"
}

for column, data_type in column_types.items():
    silver_df = silver_df.withColumn(
        column,
        col(column).cast(data_type)
    )

# --------------------------------------------------
# 7. Trim string columns
# --------------------------------------------------

columns_to_trim = [
    "order_id",
    "lineitem_id",
    "option_group_name",
    "option_name"
]

for column in columns_to_trim:
    silver_df = silver_df.withColumn(
        column,
        trim(col(column))
    )

# --------------------------------------------------
# 8. Validate required fields
# --------------------------------------------------

# Identify records with missing required values
required_failure_condition = (
    col("order_id").isNull() | (col("order_id") == "") |
    col("lineitem_id").isNull() | (col("lineitem_id") == "") |
    col("option_group_name").isNull() | (col("option_group_name") == "") |
    col("option_name").isNull() | (col("option_name") == "") |
    col("option_price").isNull() |
    col("option_quantity").isNull()
)

# Count records with missing required values
required_failure_count = (
    silver_df.filter(required_failure_condition).count()
)

# Stop the job if required values are missing
if required_failure_count > 0:
    raise ValueError(
        f"Silver job failed: {required_failure_count} records "
        "have missing required fields."
    )

print("Required-field validation passed.")

# --------------------------------------------------
# 9. Flag and quarantine records
# --------------------------------------------------

# Identify records with invalid option quantities
quarantine_condition = col("option_quantity") < 1

# Assign a reason to records that need quarantine
silver_df = silver_df.withColumn(
    "quarantine_reason",
    when(
        col("option_quantity") < 1,
        "INVALID_OPTION_QUANTITY"
    )
)

# Separate records that need quarantine
quarantine_df = silver_df.filter(quarantine_condition)

# Keep valid records for Silver
valid_silver_df = (
    silver_df
    .filter(~quarantine_condition)
    .drop("quarantine_reason")
)

# Report record counts
print("Quarantine records:", quarantine_df.count())
print("Valid Silver records:", valid_silver_df.count())

# Write invalid records to Quarantine
quarantine_count = quarantine_df.count()

if quarantine_count > 0:
    quarantine_df.write \
        .format("delta") \
        .mode("append") \
        .save(quarantine_order_item_options_path)

    print("Quarantine records written:", quarantine_count)
else:
    print("No records to quarantine.")

# --------------------------------------------------
# 10. Check parent-child relationship: find child records without a matching parent order_id + lineitem_id
# --------------------------------------------------

# Read the parent order items from Silver
parent_df = (
    spark.read
    .format("delta")
    .load(silver_order_items_path)
    .select("order_id", "lineitem_id")
    .dropDuplicates()
)

# LEFT-ANTI: Bring in only rows from the child table (order_item_options) that don't have any matching rows from the parent (order_items)
unmatched_df = valid_silver_df.join(
    parent_df,
    ["order_id", "lineitem_id"],
    "left_anti"
)

# Add a relationship flag to unmatched records
unmatched_df = unmatched_df.withColumn(
    "relationship_flag",
    lit("UNMATCHED_PARENT_ITEM")
)

# Add a null relationship flag to matched records
matched_df = valid_silver_df.join(
    parent_df,
    ["order_id", "lineitem_id"],
    "inner"
).withColumn(
    "relationship_flag",
    lit(None).cast("string")
)

# Combine matched and unmatched records
silver_df = matched_df.unionByName(unmatched_df)

# Count records without a matching parent
unmatched_count = unmatched_df.count()

print("Unmatched parent records:", unmatched_count)

# --------------------------------------------------
# 11. Write records to Silver
# --------------------------------------------------

# Overwrite the Silver table with the latest cleaned records
silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(silver_order_item_options_path)

print("Silver order_item_options table written successfully.")

# --------------------------------------------------
# 12. Verify Silver table
# --------------------------------------------------

# Read the Silver table
silver_check_df = (
    spark.read
    .format("delta")
    .load(silver_order_item_options_path)
)

# Check the total number of records
print("Silver record count:", silver_check_df.count())

# Count records without a matching parent
unmatched_count = silver_check_df.filter(
    col("relationship_flag") == "UNMATCHED_PARENT_ITEM"
).count()

print("Unmatched parent records:", unmatched_count)

# Confirm the relationship flag column exists
if "relationship_flag" not in silver_check_df.columns:
    raise ValueError("Silver is missing the relationship_flag column.")

print("Silver verification passed.")

# --------------------------------------------------
# Mark the Glue job as successfully completed
# --------------------------------------------------

job.commit()

print("Silver order_item_options job completed successfully.")