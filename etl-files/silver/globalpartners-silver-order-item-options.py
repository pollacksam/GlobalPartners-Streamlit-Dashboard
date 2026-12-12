import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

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

# Script generated for node Amazon S3
AmazonS3_node1796847742969 = glueContext.create_dynamic_frame.from_options(format_options={}, connection_type="s3", format="parquet", connection_options={"paths": ["s3://globalpartners-project-sampollack/bronze/order_item_options/"], "recurse": True}, transformation_ctx="AmazonS3_node1796847742969")

# Script generated for node Change Schema
ChangeSchema_node1796847881323 = ApplyMapping.apply(frame=AmazonS3_node1796847742969, mappings=[("order_id", "string", "order_id", "string"), ("lineitem_id", "string", "lineitem_id", "string"), ("option_price", "double", "option_price", "double")], transformation_ctx="ChangeSchema_node1796847881323")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=ChangeSchema_node1796847881323, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1796847486907", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1796847945830 = glueContext.write_dynamic_frame.from_options(frame=ChangeSchema_node1796847881323, connection_type="s3", format="glueparquet", connection_options={"path": "s3://globalpartners-project-sampollack/silver/order-item-options/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1796847945830")

job.commit()