import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import sha2, col, struct, to_json, current_timestamp, lit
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
# 3. Define SQLServer source tables
# --------------------------------------------------
source_tables = [
    "order_items",
    "order_item_options",
    "date_dim"
]

# --------------------------------------------------
# 4. Extract source tables and validate record counts
# --------------------------------------------------

source_dataframes = {}
source_counts = {}

for table in source_tables:

    # Include the total source count with each extracted record
    extraction_query = (
        f"SELECT *, COUNT_BIG(*) OVER() AS source_count "
        f"FROM dbo.{table}"
    )

    dynamic_frame = glueContext.create_dynamic_frame.from_options(
        connection_type="sqlserver",
        connection_options={
            "useConnectionProperties": "true",
            "connectionName": "Sqlserver connection",
            "dbtable": f"dbo.{table}",
            "sampleQuery": extraction_query
        }
    )

    # Convert and cache the extracted records
    df = dynamic_frame.toDF().cache()

    # Count the records received by Glue
    extracted_count = df.count()

    # Stop if the extraction is empty
    if extracted_count == 0:
        raise ValueError(f"{table} extraction returned zero records")

    # Retrieve the SQL Server count
    expected_count = df.select("source_count").first()["source_count"]

    # Stop if the counts do not match
    if extracted_count != expected_count:
        raise ValueError(
            f"{table} extraction mismatch: "
            f"SQL Server={expected_count}, Glue={extracted_count}"
        )

    # Store the validated source count and remove the temporary column
    source_counts[table] = expected_count
    source_dataframes[table] = df.drop("source_count")

    print(f"{table}: extraction validated ({extracted_count} records)")

# --------------------------------------------------
# 5. Validate order_items MERGE keys
# --------------------------------------------------

order_items_source = source_dataframes["order_items"]

# Check that ORDER_ID is never missing
if order_items_source.filter(col("ORDER_ID").isNull()).limit(1).count() > 0:
    raise ValueError("order_items contains a missing ORDER_ID")

# Check for duplicate composite keys
duplicate_keys = (
    order_items_source
    .groupBy("ORDER_ID", "LINEITEM_ID")
    .count()
    .filter(col("count") > 1)
    .limit(1)
    .count()
)

if duplicate_keys > 0:
    raise ValueError("order_items contains duplicate composite keys")

print("order_items: composite key validation passed")
    
# --------------------------------------------------
# 6. Define Bronze S3 Path Destinations
# --------------------------------------------------
bronze_path = f"s3://{bucket_name}/bronze"

bronze_paths = {
    "order_items": f"{bronze_path}/order_items/",
    "order_item_options": f"{bronze_path}/order_item_options/",
    "date_dim": f"{bronze_path}/date_dim/"
}

# --------------------------------------------------
# 7. Write order_item_options to Bronze
# --------------------------------------------------
order_item_options_df = source_dataframes["order_item_options"]

order_item_options_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(bronze_paths["order_item_options"])
    
# --------------------------------------------------
# 8. Write date_dim to Bronze
# --------------------------------------------------
date_dim_df = source_dataframes["date_dim"]

date_dim_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(bronze_paths["date_dim"])
    
# --------------------------------------------------
# 9. order_items: Calculate source row hash
# --------------------------------------------------

# Get the names of all source columns
source_columns = source_dataframes["order_items"].columns

# Calculate a SHA-256 hash from all source column values
order_items_df = source_dataframes["order_items"].withColumn(
    "row_hash",
    sha2(
        to_json(
            struct(*[col(c) for c in source_columns]),
            options={"ignoreNullFields": "false"}
        ),
        256
    )
)

# --------------------------------------------------
# 10. order_items: Compare Source DataFrame against Existing Bronze Delta Table and Write to Bronze
# --------------------------------------------------
# Get the Bronze destination for order_items
order_items_path = bronze_paths["order_items"]

# Get the names of the original source columns
source_columns = source_dataframes["order_items"].columns

# Check whether the Bronze Delta table already exists
if not DeltaTable.isDeltaTable(spark, order_items_path):

    # Add initial deletion marker, ingestion and update timestamps
    initial_df = (
        order_items_df
        .withColumn("is_deleted", lit(False))
        .withColumn("bronze_ingested_at", current_timestamp())
        .withColumn("bronze_updated_at", current_timestamp())
    )

    # Write the initial source records as a new Delta table
    initial_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(order_items_path)

else:

    # Load the existing Bronze Delta table
    bronze_table = DeltaTable.forPath(spark, order_items_path)
    
    # Prepare the source records for comparison
    source_df = order_items_df.alias("source")

    # Define the columns to update when a source record changes
    update_values = {
        column: f"source.`{column}`"
        for column in source_columns
    }

    update_values["row_hash"] = "source.row_hash"
    update_values["bronze_updated_at"] = "current_timestamp()"
    update_values["is_deleted"] = "false"

    # Define the columns to populate when inserting a new record
    insert_values = {
        column: f"source.`{column}`"
        for column in source_columns
    }

    insert_values["row_hash"] = "source.row_hash"
    insert_values["bronze_ingested_at"] = "current_timestamp()"
    insert_values["bronze_updated_at"] = "current_timestamp()"
    insert_values["is_deleted"] = "false"

    # Match records using the composite key and compare their hashes
    bronze_table.alias("target").merge(
        source_df,
        """
        target.ORDER_ID <=> source.ORDER_ID
        AND target.LINEITEM_ID <=> source.LINEITEM_ID
        """
    ) \
    .whenMatchedUpdate(
        condition="""
            target.is_deleted = true
            OR NOT (target.row_hash <=> source.row_hash)
        """,
        set=update_values
    ) \
    .whenNotMatchedInsert(
        values=insert_values
    ) \
    .whenNotMatchedBySourceUpdate(
        condition="target.is_deleted = false",
        set={
            "is_deleted": "true",
            "bronze_updated_at": "current_timestamp()"
        }
    ) \
    .execute()

# Verify is_deleted column exists
bronze_df = spark.read.format("delta").load(order_items_path)

if "is_deleted" not in bronze_df.columns:
    raise ValueError("is_deleted column was not added to Bronze")

print("is_deleted column successfully added to Bronze")

# --------------------------------------------------
# 11. Mark the Glue job as successfully completed
# --------------------------------------------------

job.commit()