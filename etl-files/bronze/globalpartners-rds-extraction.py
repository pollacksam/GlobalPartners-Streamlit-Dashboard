import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# --------------------------------------------------
# 1. Initialize Glue job
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# --------------------------------------------------
# 2. Configuration
# --------------------------------------------------

S3_BUCKET = "globalpartners-project-sampollack"
S3_PREFIX = "bronze"

CONNECTION_NAME = "Sqlserver connection"

TABLES = [
    "dbo.date_dim",
    "dbo.order_items",
    "dbo.order_item_options"
]

# --------------------------------------------------
# 3. Extract and write each SQL Server table
# --------------------------------------------------

for table_name in TABLES:

    # Create a folder name from the SQL Server table
    folder_name = table_name.split(".")[-1]

    print(f"Starting extraction: {table_name}")

    # Read from SQL Server
    source = glueContext.create_dynamic_frame.from_options(
        connection_type="sqlserver",
        connection_options={
            "useConnectionProperties": "true",
            "dbtable": table_name,
            "connectionName": CONNECTION_NAME
        },
        transformation_ctx=f"source_{folder_name}"
    )

    # Convert DynamicFrame to Spark DataFrame
    df = source.toDF()

    # Record row count
    row_count = df.count()

    print(f"Extracted {row_count} rows from {table_name}")

    # Define S3 destination
    s3_path = (
        f"s3://{S3_BUCKET}/{S3_PREFIX}/{folder_name}/"
    )

    # Write Parquet files, replacing previous contents
    df.write \
        .mode("overwrite") \
        .format("parquet") \
        .option("compression", "snappy") \
        .save(s3_path)

    print(f"Successfully wrote {table_name} to {s3_path}")

# --------------------------------------------------
# 4. Commit Glue job
# --------------------------------------------------

job.commit()

print("All three SQL Server tables extracted successfully.")