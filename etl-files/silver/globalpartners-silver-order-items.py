import sys
from awsglue.transforms import *
from awsglue import DynamicFrame
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Read Bronze data from S3
AmazonS3_node1796846279088 = glueContext.create_dynamic_frame.from_options(
    format_options={},
    connection_type="s3",
    format="parquet",
    connection_options={
        "paths": ["s3://globalpartners-project-sampollack/bronze/order_items/"],
        "recurse": True
    },
    transformation_ctx="AmazonS3_node1796846279088"
)

# Check Bronze record count
bronze_count = AmazonS3_node1796846279088.count()

print("========== BRONZE SOURCE CHECK ==========")
print(f"Bronze records: {bronze_count}")

# Inspect Bronze schema
AmazonS3_node1796846279088.printSchema()

# Inspect first 5 records
AmazonS3_node1796846279088.toDF().show(5, truncate=False)

if bronze_count == 0:
    raise Exception("Bronze source contains zero records!")

# Apply schema mapping
ChangeSchema_node1796846731386 = ApplyMapping.apply(
    frame=AmazonS3_node1796846279088,
    mappings=[
        ("restaurant_id", "string", "restaurant_id", "string"),
        ("creation_time_utc", "string", "creation_time_utc", "timestamp"),
        ("order_id", "string", "order_id", "string"),
        ("user_id", "string", "user_id", "string"),
        ("is_loyalty", "boolean", "is_loyalty", "boolean"),
        ("lineitem_id", "string", "lineitem_id", "string"),
        ("item_category", "string", "item_category", "string"),
        ("item_price", "double", "item_price", "double"),
        ("item_quantity", "int", "item_quantity", "int")
    ],
    transformation_ctx="ChangeSchema_node1796846731386"
)

# Check mapped record count
mapped_count = ChangeSchema_node1796846731386.count()

print("========== SCHEMA MAPPING CHECK ==========")
print(f"Records after mapping: {mapped_count}")

ChangeSchema_node1796846731386.printSchema()

ChangeSchema_node1796846731386.toDF().show(5, truncate=False)

# Validate record counts after schema mapping
print("========== DATA VALIDATION ==========")

bronze_count = AmazonS3_node1796846279088.count()
mapped_count = ChangeSchema_node1796846731386.count()

print(f"Bronze records: {bronze_count}")
print(f"Records after schema mapping: {mapped_count}")

if mapped_count == 0:
    raise Exception("ERROR: No records found after schema mapping!")
    
# Convert DynamicFrame to Spark DataFrame
order_items_df = ChangeSchema_node1796846731386.toDF()

# Remove records where ITEM_CATEGORY is null
null_category_count = order_items_df.filter(
    F.col("item_category").isNull()
).count()

print(f"Records removed due to null ITEM_CATEGORY: {null_category_count}")

order_items_df = order_items_df.filter(
    F.col("item_category").isNotNull()
)

# Preserve the original category for auditing
order_items_df = order_items_df.withColumn(
    "item_category_raw",
    F.col("item_category")
)

# Standardize whitespace
order_items_df = order_items_df.withColumn(
    "item_category_clean",
    F.trim(F.regexp_replace(F.col("item_category"), r"\s+", " "))
)

# Dictionary of category corrections
category_mapping = {
    "Kid's": "Kids",
    "Sqalads": "Salads",
    "Bowls0": "Bowls",
    "Sandwiches`1": "Sandwiches",
    "BBQ Plateshttps://order.pxsweb.com/admin/restaurants/622289bc6863d23d066d56ff/menuitems#": "BBQ Plates",
    "Drip Chttps://www.opendining.net/admin/restaurants/62f2ce9824813746ce6f5140/menuitems#offee": "Drip Coffee",
    "Kid'shttps://www.opendining.net/admin/restaurants/6054db3295b70198148b456d/menuitems#": "Kids"
}

# Convert dictionary into a Spark map expression
mapping_expr = F.create_map(
    *[
    F.lit(x)
    for pair in category_mapping.items()
    for x in pair
    ]
)

# Apply category corrections
order_items_df = order_items_df.withColumn(
    "item_category",
    F.coalesce(
    F.element_at(mapping_expr, F.col("item_category_clean")),
    F.col("item_category_clean")
    )
)

# Remove temporary cleanup column
order_items_df = order_items_df.drop("item_category_clean")

# Validate records after category cleanup
cleaned_count = order_items_df.count()

print(f"Records after category cleanup: {cleaned_count}")

if cleaned_count == 0:
    raise Exception("ERROR: No records found after category cleanup!")

expected_count = mapped_count - null_category_count

if cleaned_count != expected_count:
    raise Exception(
        f"ERROR: Unexpected record count after cleanup! "
        f"Expected: {expected_count}, Actual: {cleaned_count}"
    )

print("========== VALIDATION PASSED ==========")

# Convert back to DynamicFrame
SQLQuery_node1796848225383 = DynamicFrame.fromDF(
    order_items_df,
    glueContext,
    "SQLQuery_node1796848225383"
)

# Display cleaned category counts
category_summary = (
    order_items_df
    .groupBy("item_category")
    .count()
    .orderBy(F.desc("count"))
)

category_summary.show(100, truncate=False)

# Identify categories containing URLs or unusual characters
order_items_df.filter(
    F.col("item_category").contains("http")
).select(
    "item_category_raw",
    "item_category"
).show(truncate=False)

# Data quality evaluation
EvaluateDataQuality().process_rows(
    frame=SQLQuery_node1796848225383,
    ruleset=DEFAULT_DATA_QUALITY_RULESET,
    publishing_options={
        "dataQualityEvaluationContext": "EvaluateDataQuality_node1796846246961",
        "enableDataQualityResultsPublishing": True
    },
    additional_options={
        "dataQualityResultsPublishing.strategy": "BEST_EFFORT",
        "observations.scope": "ALL"
    }
)

# Write cleaned data to Silver S3 bucket (overwrite existing files)
order_items_df.write \
    .mode("overwrite") \
    .format("parquet") \
    .option("compression", "snappy") \
    .save("s3://globalpartners-project-sampollack/silver/order-items/")

job.commit()