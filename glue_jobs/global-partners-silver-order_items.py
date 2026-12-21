import sys
import json
import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col, trim, when, lit, to_timestamp, max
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

# --------------------------------------------------
# 3. Define S3 input and output paths
# --------------------------------------------------
bronze_order_items_path = (
    f"s3://{bucket_name}/bronze/order_items/"
)

silver_order_items_path = (
    f"s3://{bucket_name}/silver/order_items/"
)

quarantine_order_items_path = (
    f"s3://{bucket_name}/quarantine/order_items/"
)
# --------------------------------------------------
# 4. Read Silver watermark
# --------------------------------------------------

s3_client = boto3.client("s3")

watermark_key = "metadata/watermarks/order_items.json"

try:
    response = s3_client.get_object(
        Bucket=bucket_name,
        Key=watermark_key
    )

    watermark_data = json.loads(
        response["Body"].read().decode("utf-8")
    )

    last_watermark = watermark_data[
        "last_processed_bronze_updated_at"
    ]

except s3_client.exceptions.NoSuchKey:
    last_watermark = None

print("Last processed Bronze watermark:", last_watermark)

# --------------------------------------------------
# 5. Read Bronze order_items Delta table
# --------------------------------------------------
bronze_df = (
    spark.read
    .format("delta")
    .load(bronze_order_items_path)
)

bronze_df.cache()

print("Bronze order_items count:", bronze_df.count())

# --------------------------------------------------
# 6. Configure UTC timezone
# --------------------------------------------------

spark.conf.set("spark.sql.session.timeZone", "UTC")

# --------------------------------------------------
# 7. Rename columns to lowercase
# --------------------------------------------------
silver_df = bronze_df

for column in silver_df.columns:
    silver_df = silver_df.withColumnRenamed(column, column.lower())

# --------------------------------------------------
# 8. Select new and modified Bronze records
# --------------------------------------------------

if last_watermark is not None:
    silver_df = silver_df.filter(
        col("bronze_updated_at") > to_timestamp(lit(last_watermark))
    )
    
# Retains all selected Bronze records and their metadata
selected_bronze_df = silver_df

# Separate deleted records from active records
tombstones_df = silver_df.filter(
    col("is_deleted") == True
)

tombstones_df = (
    tombstones_df
    .withColumn("order_id", trim(col("order_id").cast("string")))
    .withColumn("lineitem_id", trim(col("lineitem_id").cast("string")))
)

# Separates active records for Silver processing
silver_df = silver_df.filter(
    col("is_deleted") == False
).drop("is_deleted")

print("Active records selected for Silver:", silver_df.count())
print("Deletion markers selected for Silver:", tombstones_df.count())

# --------------------------------------------------
# 9. Convert data types
# --------------------------------------------------

column_types = {
    "order_id": "string",
    "lineitem_id": "string",
    "restaurant_id": "string",
    "user_id": "string",
    "item_category": "string",
    "item_name": "string",
    "is_loyalty": "boolean",
    "item_price": "decimal(18,2)",
    "item_quantity": "integer",
    "creation_time_utc": "timestamp",
    "currency": "string"
}

for column, data_type in column_types.items():
    silver_df = silver_df.withColumn(
        column,
        col(column).cast(data_type)
    )

# --------------------------------------------------
# 10. Standardize string values
# --------------------------------------------------

columns_to_trim = [
    "order_id",
    "lineitem_id",
    "restaurant_id",
    "user_id",
    "item_category",
    "item_name",
    "currency"
]

for column in columns_to_trim:
    silver_df = silver_df.withColumn(
        column,
        trim(col(column))
    )

# --------------------------------------------------
# 11. Clean item categories
# --------------------------------------------------

silver_df = silver_df.withColumn(
    "item_category_clean",
    when(
        col("item_category").isNull() |
        (col("item_category") == ""),
        lit("Unknown")
    )
    .when(
        col("item_category") == "BBQ Plateshttps://order.pxsweb.com/admin/restaurants/622289bc6863d23d066d56ff/menuitems#",
        "BBQ Plates"
    )
    .when(
        col("item_category") == "Bowls0",
        "Bowls"
    )
    .when(
        col("item_category") == "Sandwiches`1",
        "Sandwiches"
    )
    .when(
        col("item_category") == "Drip Chttps://www.opendining.net/admin/restaurants/62f2ce9824813746ce6f5140/menuitems#offee",
        "Drip Coffee"
    )
    .when(
        col("item_category") == "Kid'shttps://www.opendining.net/admin/restaurants/6054db3295b70198148b456d/menuitems#",
        "Kid's"
    )
    .otherwise(col("item_category"))
)

# --------------------------------------------------
# 12. Validate required fields
# --------------------------------------------------

required_failure_condition = (
    col("order_id").isNull() | (col("order_id") == "") |
    col("restaurant_id").isNull() | (col("restaurant_id") == "") |
    col("creation_time_utc").isNull() |
    col("item_price").isNull() |
    col("item_quantity").isNull() |
    col("is_loyalty").isNull() |
    col("currency").isNull() |
    (col("currency") != "USD")
)

required_failure_count = (
    silver_df.filter(required_failure_condition).count()
)

if required_failure_count > 0:
    raise ValueError(
        f"Silver job failed: {required_failure_count} records "
        "have missing or unsupported required fields."
    )

print("Required-field validation passed.")

# --------------------------------------------------
# 13. Flag and quarantine records
# --------------------------------------------------

silver_df = silver_df.withColumn(
    "missing_user_id",
    col("user_id").isNull() | (col("user_id") == "")
)

quarantine_condition = (
    col("lineitem_id").isNull() |
    (col("lineitem_id") == "") |
    (col("item_quantity") < 1)
)

silver_df = silver_df.withColumn(
    "quarantine_reason",
    when(
        col("lineitem_id").isNull() | (col("lineitem_id") == ""),
        "MISSING_LINEITEM_ID"
    )
    .when(
        col("item_quantity") < 1,
        "INVALID_ITEM_QUANTITY"
    )
)

quarantine_df = silver_df.filter(quarantine_condition)

valid_silver_df = (
    silver_df
    .filter(~quarantine_condition)
    .drop(
        "quarantine_reason",
        "row_hash",
        "bronze_ingested_at",
        "bronze_updated_at"
    )
)

print("Quarantine records:", quarantine_df.count())
print("Valid Silver records:", valid_silver_df.count())

# --------------------------------------------------
# 14. Flag outliers
# --------------------------------------------------

valid_silver_df = (
    valid_silver_df
    .withColumn(
        "item_price_outlier",
        col("item_price") > 133.35
    )
    .withColumn(
        "item_quantity_outlier",
        col("item_quantity") > 15
    )
)

# --------------------------------------------------
# 15. Validate key uniqueness
# --------------------------------------------------

duplicate_keys = (
    valid_silver_df
    .groupBy("order_id", "lineitem_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

if duplicate_keys > 0:
    raise ValueError(
        f"Silver job failed: {duplicate_keys} duplicate order-item keys found."
    )

print("Order-item key uniqueness validation passed.")

# --------------------------------------------------
# 16. Write quarantined records
# --------------------------------------------------

quarantine_count = quarantine_df.count()

if quarantine_df.count() > 0:
    quarantine_df.write.format("delta").mode("append").save(
        quarantine_order_items_path
    )
    print("Quarantine records written:", quarantine_df.count())
else:
    print("No records to quarantine.")
    
# --------------------------------------------------
# 17. Write valid records to Silver
# --------------------------------------------------

if valid_silver_df.count() > 0:

    if not DeltaTable.isDeltaTable(spark, silver_order_items_path):

        valid_silver_df.write \
            .format("delta") \
            .mode("overwrite") \
            .save(silver_order_items_path)

    else:

        silver_table = DeltaTable.forPath(
            spark,
            silver_order_items_path
        )

        silver_table.alias("target").merge(
            valid_silver_df.alias("source"),
            """
            target.order_id = source.order_id
            AND target.lineitem_id = source.lineitem_id
            """
        ).whenMatchedUpdateAll() \
         .whenNotMatchedInsertAll() \
         .execute()

    print("Valid records successfully written to Silver.")

else:
    print("No valid records to write to Silver.")
    
# --------------------------------------------------
# 18. Delete records from Silver when Bronze supplies tombstones; tombstones are deletion markers so that deletes propagate to silver
# --------------------------------------------------

if tombstones_df.count() > 0:

    if DeltaTable.isDeltaTable(spark, silver_order_items_path):

        silver_table = DeltaTable.forPath(
            spark,
            silver_order_items_path
        )

        silver_table.alias("target").merge(
            tombstones_df.alias("source"),
            """
            target.order_id = source.order_id
            AND target.lineitem_id = source.lineitem_id
            """
        ).whenMatchedDelete().execute()

    print("Deleted records successfully processed in Silver.")

else:
    print("No deletion markers to process.")

# Verify Silver Delta table
silver_check_df = spark.read.format("delta").load(silver_order_items_path)

print("Silver record count:", silver_check_df.count())

# Verify there are no duplicate business keys
duplicate_keys = (
    silver_check_df
    .groupBy("order_id", "lineitem_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

if duplicate_keys > 0:
    raise ValueError("Silver contains duplicate business keys.")

print("Silver verification passed.")


# --------------------------------------------------
# 19. Update Silver watermark
# --------------------------------------------------

max_bronze_updated_at = (
    selected_bronze_df
    .agg(max("bronze_updated_at").alias("max_updated_at"))
    .first()["max_updated_at"]
)

if max_bronze_updated_at is not None:

    new_watermark = max_bronze_updated_at.strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )

    watermark_data = {
        "table_name": "order_items",
        "last_processed_bronze_updated_at": new_watermark
    }

    s3_client.put_object(
        Bucket=bucket_name,
        Key=watermark_key,
        Body=json.dumps(watermark_data),
        ContentType="application/json"
    )

    print("Silver watermark updated:", new_watermark)

else:
    print("No new Bronze records. Watermark unchanged.")

# --------------------------------------------------
# 20. Mark the Glue job as successfully completed
# --------------------------------------------------

job.commit()
