import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from datetime import date, timedelta
from pyspark.sql.functions import (
    col,
    date_format,
    dayofweek,
    weekofyear,
    month,
    year
)
import calendar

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
# 3. Read Bronze date_dim
# --------------------------------------------------

bronze_date_dim_path = f"s3://{bucket_name}/bronze/date_dim/"

bronze_df = spark.read.format("delta").load(bronze_date_dim_path)

print("Bronze date_dim count:", bronze_df.count())

# --------------------------------------------------
# 4. Generate complete calendar
# --------------------------------------------------

start_date = date(2020, 1, 1)
end_date = date(2024, 12, 31)

date_list = []

current_date = start_date

while current_date <= end_date:
    date_list.append((current_date,))
    current_date += timedelta(days=1)

calendar_df = spark.createDataFrame(
    date_list,
    ["full_date"]
)

calendar_df = calendar_df.withColumn(
    "full_date",
    col("full_date").cast("date")
)

print("Generated calendar count:", calendar_df.count())

# --------------------------------------------------
# 5. Derive calendar attributes
# --------------------------------------------------

calendar_df = (
    calendar_df
    .withColumn(
        "date_key",
        date_format(col("full_date"), "yyyyMMdd").cast("integer")
    )
    .withColumn(
        "day_of_week",
        date_format(col("full_date"), "EEEE")
    )
    .withColumn(
        "week",
        weekofyear(col("full_date"))
    )
    .withColumn(
        "month",
        month(col("full_date"))
    )
    .withColumn(
        "month_name",
        date_format(col("full_date"), "MMMM")
    )
    .withColumn(
        "year",
        year(col("full_date"))
    )
    .withColumn(
        "is_weekend",
        dayofweek(col("full_date")).isin(1, 7)
    )
)

# --------------------------------------------------
# 6. Generate U.S. federal holidays
# --------------------------------------------------

def observed_date(holiday_date):
    if holiday_date.weekday() == 5:  # Saturday
        return holiday_date - timedelta(days=1)
    elif holiday_date.weekday() == 6:  # Sunday
        return holiday_date + timedelta(days=1)
    return holiday_date


def nth_weekday(year, month, weekday, occurrence):
    month_calendar = calendar.monthcalendar(year, month)

    weekdays = [
        week[weekday]
        for week in month_calendar
        if week[weekday] != 0
    ]

    return date(year, month, weekdays[occurrence - 1])


def last_weekday(year, month, weekday):
    month_calendar = calendar.monthcalendar(year, month)

    weekdays = [
        week[weekday]
        for week in month_calendar
        if week[weekday] != 0
    ]

    return date(year, month, weekdays[-1])


holiday_records = []

for holiday_year in range(2020, 2025):

    holidays = [
        (date(holiday_year, 1, 1), "New Year's Day"),
        (nth_weekday(holiday_year, 1, 0, 3), "Martin Luther King Jr. Day"),
        (nth_weekday(holiday_year, 2, 0, 3), "Washington's Birthday"),
        (last_weekday(holiday_year, 5, 0), "Memorial Day"),
        (date(holiday_year, 7, 4), "Independence Day"),
        (nth_weekday(holiday_year, 9, 0, 1), "Labor Day"),
        (nth_weekday(holiday_year, 10, 0, 2), "Columbus Day"),
        (date(holiday_year, 11, 11), "Veterans Day"),
        (nth_weekday(holiday_year, 11, 3, 4), "Thanksgiving Day"),
        (date(holiday_year, 12, 25), "Christmas Day")
    ]

    # Juneteenth became a federal holiday in 2021.
    if holiday_year >= 2021:
        holidays.append(
            (date(holiday_year, 6, 19), "Juneteenth")
        )

    for holiday_date, holiday_name in holidays:

        holiday_records.append((holiday_date, holiday_name))

        observed = observed_date(holiday_date)

        if observed != holiday_date:
            holiday_records.append(
                (observed, holiday_name + " (Observed)")
            )

holiday_df = spark.createDataFrame(
    holiday_records,
    ["full_date", "holiday_name"]
)

holiday_df = holiday_df.withColumn(
    "full_date",
    col("full_date").cast("date")
)

print("Generated holiday records:", holiday_df.count())

# --------------------------------------------------
# 7. Add holidays to calendar
# --------------------------------------------------

calendar_df = (
    calendar_df
    .join(holiday_df, on="full_date", how="left")
    .withColumn(
        "is_holiday",
        col("holiday_name").isNotNull()
    )
)

print("Total calendar records:", calendar_df.count())

# --------------------------------------------------
# 8. Validate calendar
# --------------------------------------------------

# Check total record count
record_count = calendar_df.count()

if record_count != 1827:
    raise ValueError(f"Expected 1827 records, found {record_count}")

# Check date range
date_range = calendar_df.agg(
    {"full_date": "min"}
).collect()[0][0]

max_date = calendar_df.agg(
    {"full_date": "max"}
).collect()[0][0]

if str(date_range) != "2020-01-01" or str(max_date) != "2024-12-31":
    raise ValueError("Calendar date range is incorrect")

# Check duplicate dates
duplicate_dates = (
    calendar_df
    .groupBy("full_date")
    .count()
    .filter(col("count") > 1)
    .count()
)

if duplicate_dates > 0:
    raise ValueError("Duplicate full_date values found")

# Check duplicate date keys
duplicate_keys = (
    calendar_df
    .groupBy("date_key")
    .count()
    .filter(col("count") > 1)
    .count()
)

if duplicate_keys > 0:
    raise ValueError("Duplicate date_key values found")

# Check weekend classification
incorrect_weekends = calendar_df.filter(
    col("is_weekend") != dayofweek(col("full_date")).isin(1, 7)
).count()

if incorrect_weekends > 0:
    raise ValueError("Incorrect weekend classifications found")

# Check required fields
required_columns = [
    "date_key",
    "full_date",
    "day_of_week",
    "week",
    "month",
    "month_name",
    "year",
    "is_weekend",
    "is_holiday"
]

for column in required_columns:
    if calendar_df.filter(col(column).isNull()).count() > 0:
        raise ValueError(f"Missing values found in {column}")

# Check date_key matches full_date
incorrect_keys = calendar_df.filter(
    col("date_key") != date_format(col("full_date"), "yyyyMMdd").cast("integer")
).count()

if incorrect_keys > 0:
    raise ValueError("date_key does not match full_date")

print("Calendar validation passed.")
print("Total records:", record_count)

# --------------------------------------------------
# 9. Finalize Silver schema
# --------------------------------------------------

silver_df = calendar_df.select(
    "date_key",
    "full_date",
    "day_of_week",
    "week",
    "month",
    "month_name",
    "year",
    "is_weekend",
    "is_holiday",
    "holiday_name"
)

# --------------------------------------------------
# 10. Write and verify Silver date_dim
# --------------------------------------------------

silver_date_dim_path = f"s3://{bucket_name}/silver/date_dim/"

# Write complete calendar to Silver
silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(silver_date_dim_path)

print("Silver date_dim written successfully.")

# Read the saved Silver table
verified_df = spark.read \
    .format("delta") \
    .load(silver_date_dim_path)

# Verify record count
silver_count = verified_df.count()

if silver_count != 1827:
    raise ValueError(
        f"Silver record count incorrect: {silver_count}"
    )

print("Silver record count:", silver_count)
print("Silver verification passed.")

# --------------------------------------------------
# 11. Mark the Glue job as successfully completed
# --------------------------------------------------

job.commit()

print("Silver date_dim job completed successfully.")