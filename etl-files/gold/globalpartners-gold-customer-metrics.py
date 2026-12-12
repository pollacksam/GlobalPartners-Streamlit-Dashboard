import sys
from awsglue.transforms import *
from pyspark.sql import functions as F
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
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

# Script generated for node Order Item Options
OrderItemOptions_node1796916213153 = glueContext.create_dynamic_frame.from_options(format_options={}, connection_type="s3", format="parquet", connection_options={"paths": ["s3://globalpartners-project-sampollack/silver/order-item-options/"], "recurse": True}, transformation_ctx="OrderItemOptions_node1796916213153")

# Script generated for node Order Items
OrderItems_node1796916151175 = glueContext.create_dynamic_frame.from_options(format_options={}, connection_type="s3", format="parquet", connection_options={"paths": ["s3://globalpartners-project-sampollack/silver/order-items/"], "recurse": True}, transformation_ctx="OrderItems_node1796916151175")

# Script generated for node Renamed keys for Join
RenamedkeysforJoin_node1796916538889 = ApplyMapping.apply(frame=OrderItems_node1796916151175, mappings=[("restaurant_id", "string", "r_restaurant_id", "string"), ("creation_time_utc", "timestamp", "r_creation_time_utc", "timestamp"), ("order_id", "string", "r_order_id", "string"), ("user_id", "string", "r_user_id", "string"), ("is_loyalty", "boolean", "r_is_loyalty", "boolean"), ("lineitem_id", "string", "r_lineitem_id", "string"), ("item_category", "string", "r_item_category", "string"), ("item_price", "double", "r_item_price", "double"), ("item_quantity", "int", "r_item_quantity", "int"), ("item_category_raw", "string", "r_item_category_raw", "string")], transformation_ctx="RenamedkeysforJoin_node1796916538889")


# Aggregate option prices by order and line item
OrderItemOptions_node1796916213153DF = (
    OrderItemOptions_node1796916213153
    .toDF()
)

options_agg_df = (
    OrderItemOptions_node1796916213153DF
    .groupBy("order_id", "lineitem_id")
    .agg(
        F.sum(
            F.coalesce(
                F.col("option_price").cast("double"),
                F.lit(0.0)
            )
        ).alias("option_price")
    )
)

RenamedkeysforJoin_node1796916538889DF = (
    RenamedkeysforJoin_node1796916538889.toDF()
)

# Join aggregated options to order items
Join_node1796916238800 = DynamicFrame.fromDF(
    RenamedkeysforJoin_node1796916538889DF.join(
        options_agg_df,
        (
            RenamedkeysforJoin_node1796916538889DF["r_order_id"]
            == options_agg_df["order_id"]
        ) &
        (
            RenamedkeysforJoin_node1796916538889DF["r_lineitem_id"]
            == options_agg_df["lineitem_id"]
        ),
        "left"
    ),
    glueContext,
    "Join_node1796916238800"
)

# Script generated for node Change Schema
SqlQuery2590 = '''
with xfm as(
    select
        r_restaurant_id as restaurant_id,
        r_creation_time_utc as creation_time_utc,
        r_order_id as order_id,
        r_user_id as user_id,
        r_is_loyalty as is_loyalty,
        r_lineitem_id as lineitem_id,
        r_item_category as item_category,
        r_item_price as item_price,
        r_item_quantity as item_quantity,

        case
            when option_price is null
            then 0
            else option_price
        end as option_price,

        (
            (r_item_price * r_item_quantity)
            + coalesce(option_price, 0)
        ) as revenue

    from myDataSource
)

select * from xfm

'''
ChangeSchema_node1796916790741 = sparkSqlQuery(glueContext, query = SqlQuery2590, mapping = {"myDataSource":Join_node1796916238800}, transformation_ctx = "ChangeSchema_node1796916790741")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=ChangeSchema_node1796916790741, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1796915535443", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})

# Convert final Gold DynamicFrame to Spark DataFrame
gold_df = ChangeSchema_node1796916790741.toDF()

gold_count = gold_df.count()
print(f"Gold records written: {gold_count}")

if gold_count == 0:
    raise Exception("ERROR: Gold dataset contains zero records!")

# Write Gold data to S3 (overwrite existing files)
gold_df.write \
    .mode("overwrite") \
    .format("parquet") \
    .option("compression", "snappy") \
    .save("s3://globalpartners-project-sampollack/gold/customer-metrics/")

job.commit()