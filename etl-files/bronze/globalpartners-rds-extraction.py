import sys
import json
import uuid
import hashlib
import boto3
import re
from botocore.exceptions import ClientError
from datetime import datetime, timezone
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# --------------------------------------------------
# 1. Initialize Glue job
# --------------------------------------------------

optional_names = ["WORKFLOW_NAME", "WORKFLOW_RUN_ID", "LOGICAL_WORKFLOW_ID"]
optional_names += ['RECOVERY_MODE', 'ORIGINAL_WORKFLOW_NAME', 'ORIGINAL_WORKFLOW_RUN_ID', 'RECOVERY_ATTEMPT', 'RECOVERY_REQUEST_ID', 'RECOVERY_AUTHORIZATION_PATH']
args = getResolvedOptions(sys.argv, ["JOB_NAME"] + [
    name for name in optional_names
    if any(a == f"--{name}" or a.startswith(f"--{name}=") for a in sys.argv)
])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# --------------------------------------------------
# 2. Configuration
# --------------------------------------------------

S3_BUCKET = "globalpartners-project-sampollack"
job_run_id = args["JOB_RUN_ID"]
# Unique execution ID prevents a retry from modifying an earlier release.
execution_id = f"{job_run_id}-{uuid.uuid4().hex}"
staging_root = f"staging/bronze/{job_run_id}/{execution_id}/"
version_root = f"bronze-versions/{execution_id}/"
s3 = boto3.client("s3")
staged = {}

def uri(key):
    return f"s3://{S3_BUCKET}/{key}"

def objects(prefix):
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=S3_BUCKET, Prefix=prefix
    ):
        yield from page.get("Contents", [])

def put_json(key, value):
    s3.put_object(
        Bucket=S3_BUCKET, Key=key,
        Body=json.dumps(value, indent=2).encode("utf-8"),
        ContentType="application/json"
    )

def now():
    return datetime.now(timezone.utc).isoformat()

ARCHIVED_SOURCE = {'manifest_path': 's3://globalpartners-project-sampollack/bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/release.json', 'manifest_version_id': '7tUK7O4fTmIHAf3yONlPTkBVcglF42Us', 'manifest_sha256': '45693500158a48faf7242b602b2798ba644e846803d21dc4520646e4bf4d9e29', 'lineage': {'job_name': 'globalpartners-rds-extraction', 'job_run_id': 'jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596', 'execution_id': 'jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74', 'release_manifest_path': 's3://globalpartners-project-sampollack/bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/release.json'}, 'datasets': {'date_dim': {'record_count': 365, 'dataset_path': 's3://globalpartners-project-sampollack/bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/', 'files': [{'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00000-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': '3KgaRrLiNbxmdhfkUrNzxGyupqw.yCGj', 'sha256': '66956cc6a669d248b521f79ed7a94d7307cec2cb1e24c897758443e817711958', 'record_count': 18, 'size_bytes': 2598}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00001-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'XtaDoF6yCNpuoJujVbUeIeSnWg3DdBIc', 'sha256': '96069364742ac634340542df54dc2d474bc7ad56de6e915ab71a091453057ad2', 'record_count': 18, 'size_bytes': 2608}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00002-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'jMyBYFKOX1RBRzukAFZq7AiPJWz3oo81', 'sha256': '3de40f4952f24ce633c917722d3c8aee4b4eb82f2ca5d6cf6cfa17c0669b3581', 'record_count': 18, 'size_bytes': 2424}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00003-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': '5giKA1Iqd_0E6UWV_TEEPdeRXbdkq1kN', 'sha256': '34e40b5ac1eb4736ed340598da2291da940c369df8730e6720153bcec71ced01', 'record_count': 18, 'size_bytes': 2470}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00004-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'zmO7rXYT8v3l08At.T4fZsMXHyNuCQGd', 'sha256': 'b32a0d29980872fe37cf221f7e01c945660ceb59dc36b51a2914c48f153db5e7', 'record_count': 18, 'size_bytes': 2511}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00005-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'snry4asd6MVRGdgan1RVPQtRcN5Y.apV', 'sha256': '91d9cb11b1be19a8c55020f0ed2224f9c44b128efe290cdb09290110fdc07cff', 'record_count': 18, 'size_bytes': 2437}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00006-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'WDOPjyNh4zdd9I.4lhxEv6dzz6BxIMTF', 'sha256': '444c7bf04caa2f4864fda5489dddd2d731923b7367a872e204e59ef9267b8197', 'record_count': 18, 'size_bytes': 2438}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00007-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'i2kSTxQFT7090gzv4gzeXEhiFEEdqTWe', 'sha256': '01d703bac40d9c5c3a2c3b51df4bd5ac54e1ec817704a38431270edf4d4f209f', 'record_count': 18, 'size_bytes': 2544}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00008-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'HUR2dg0wdN1uvzrwVbwfT6bjJSO5h_H1', 'sha256': '902abd1d11dab4dd1ca04071e5fb567f66eae4808c84b0569cd34441e38c9e5b', 'record_count': 18, 'size_bytes': 2543}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00009-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'MYFZOJ9IOJiFAVHFtVtWySsBZbTMsSFz', 'sha256': '50ae8a63a57fcebd4edb17dfbfdd7a5fc966f3cffc71642777063ed8651af9be', 'record_count': 19, 'size_bytes': 2539}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00010-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'K9jOVdX0bhnNSwGItUcpnRStoIpsvKEY', 'sha256': 'c194b66742e265e251b695ce9004c9475ed962c53c9fd600f4aed037b154d307', 'record_count': 19, 'size_bytes': 2620}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00011-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'RSz5OMbKEp4s6Edl00NpEfhfaisRzv8D', 'sha256': 'c64cda4ee49c3422a957d6cb2e8c5e9342f9544797c9daf94c7b5811a6569485', 'record_count': 19, 'size_bytes': 2554}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00012-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'RlJ5.AfhIAke7z3L_kd7fCct5Rv0bS5L', 'sha256': '2fac555f4a7c435886944e610d3df6e3c95e7447042f6d97168b13890afa7391', 'record_count': 19, 'size_bytes': 2448}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00013-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'rBrE0MAmDk0N4frc5YWfRcDTMojfVWsH', 'sha256': '6a3bb3cd01b78285b0a9bd92b61b65f13b0807d579e049c162a18246dd0ee47c', 'record_count': 19, 'size_bytes': 2570}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00014-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'kblUydZ48IaIzoepBZiEvTKqB_Tt_wOz', 'sha256': 'de0b8fca2d5b44aa0be9a379b5e9b58e992d88431243b649cd13ba066a431782', 'record_count': 18, 'size_bytes': 2428}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00015-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'UoCrEemBejz_wLqoJ11aYjNlb8Oyd06.', 'sha256': 'bda88b914850241d4ecb604450333dd2c877d5677a2c1af9b62b87c475822f34', 'record_count': 18, 'size_bytes': 2519}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00016-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'FnhnbqftxphEBgQP44e8u8Ohfir1yBC3', 'sha256': '9cbef134a9f8327a76a0677d832a2a9df3d684c74005b1a82c5939bb1e55cc8e', 'record_count': 18, 'size_bytes': 2437}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00017-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'CTn6jXRETUTzdRJ2u0PKCu__aZO81tle', 'sha256': '928ae6f97dc279cc47ec52e484089942f4693e3669e4c3ec3dc8c126068f931d', 'record_count': 18, 'size_bytes': 2444}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00018-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'jAANQ4k8GJQQO7L4d0pNaOHTiv8UEIeN', 'sha256': '2a5fbbc0ccd5261d9643f2b26ff380c447cac8c481cb5457f3dc028e32a3111a', 'record_count': 18, 'size_bytes': 2440}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/date_dim/part-00019-d4e20457-762e-4b0a-bca0-aaa448c8d2f2-c000.snappy.parquet', 'version_id': 'LnJy359BhA46RER0ax1.JYDcrovjG9LV', 'sha256': '63d24d2dd2d9c0715c19f4a1430a3ddc8fc7c0148853a55f05e4042eb1fd7671', 'record_count': 18, 'size_bytes': 2456}]}, 'order_items': {'record_count': 203519, 'dataset_path': 's3://globalpartners-project-sampollack/bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/', 'files': [{'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00000-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'ou2QeWHJ7nqqqVkwSH7UFxGRuaL.3WDM', 'sha256': '567a348676b95aa4d2354588aad84f81280820c7a5738cb2d9ff308684343778', 'record_count': 10176, 'size_bytes': 795953}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00001-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'wI778biiu5AHNna4oJjaJuJhUEM3drnJ', 'sha256': 'd3cfed6d97c90cc4f39779bd50175a03febf9a0185d16ae3737401e3cf8167f7', 'record_count': 10176, 'size_bytes': 796926}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00002-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'yTAi3kmrRqHvVO60goNjYyAzo7rLa667', 'sha256': '3d4632840fd72e3f7a71ed41182c47a4e32eda684223027062e904b44ce527ea', 'record_count': 10176, 'size_bytes': 794614}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00003-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'afCtiAFVpeHW1t.uLVGOnQEBPLU3jk4J', 'sha256': '786e799d51bc546eb2122d9a4ec727456577039ba2a621956292cb82036270cf', 'record_count': 10176, 'size_bytes': 798420}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00004-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'uAzLRNjy9yKVztGE0FP6.MsnXMPhbazt', 'sha256': '4e92d545b14bb4c6e671cd7348dfa8eda8331a8fbfabf6c9815a0324c6c3ca9e', 'record_count': 10176, 'size_bytes': 797742}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00005-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': '.jh2QuQVtQSfbgSLyzsacmpVq0WEKmBS', 'sha256': 'a3169383765c3ad918e4b9f1b90a198f16cc58442d13f4913176d111d44766dd', 'record_count': 10176, 'size_bytes': 796616}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00006-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'r_RZ6izyO0Xbf7wlKUEFLf9IwbiIBQuX', 'sha256': 'edd3e93b53d34c25520a67a17f19c2781197e36d2f3e60b2622878b8bcc98299', 'record_count': 10176, 'size_bytes': 794321}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00007-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'YgblOT9.1WmGrkGbcWp0hsLbUv11mJfA', 'sha256': 'c0cedda251b0fe95edf48da73be079855f0189182b58bcdfea4da1b3a0a8b07a', 'record_count': 10176, 'size_bytes': 797031}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00008-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'PCSM.ptHmRvFEaC0c47J4F4Ktu3Jn.ZP', 'sha256': '2999967579bd879b8c615b58532dd983705261768fd2f2eaa5c7a8e5cdc5badf', 'record_count': 10175, 'size_bytes': 793356}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00009-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'AoLD9ybr4aT8NmNvo_B1X.UQhiRixfbF', 'sha256': 'af12ef99b324b5859f955b27da0645bb9d126172311a218c09da5abff20728b9', 'record_count': 10176, 'size_bytes': 797529}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00010-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'OfpHs0DWkBe__83Z2dgh4P.rbdVL5MPz', 'sha256': 'eff3d1930991a2c47897d8a5d1b29f5cc3815f7eec03519c9986f1e4a3d929a5', 'record_count': 10176, 'size_bytes': 795282}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00011-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': '2BfbWkwu7pmFuNNJxDSX0u5V6rulxg5m', 'sha256': '773343e309c76e5e0089d1cbbc4e82701e3344264b7847ef93d254ffc1ff7f36', 'record_count': 10176, 'size_bytes': 796367}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00012-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'fsd34BxVt69cRSSNc2ngEYjjRImmeWMB', 'sha256': 'ea25aa2b99fc90600e7608351c86ad8c04114ef23d7f578c025f3473f80dab48', 'record_count': 10176, 'size_bytes': 795362}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00013-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'Gk9d2shp36dhVnTeKfFjS8VeG3.oDjAH', 'sha256': '023d867a8030a3d786598031da294bb72e3bfc65944d5e7680ec44a7834b95f6', 'record_count': 10176, 'size_bytes': 796722}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00014-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'nlK7ZlaB9.qmThwkbgEinLfZdv48lLtE', 'sha256': 'c9a1f78d3148ae7dde276949ef5cfd5e8d8e2a381c058b6c26d0c20d21522328', 'record_count': 10176, 'size_bytes': 794810}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00015-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'gX4SWBxZG9v2REk3lswSRJedgK3UjnR.', 'sha256': '977f0afc6eb71ed9ba04d6676f0a208755ae62b416e2d0efa1de2641d65ac523', 'record_count': 10176, 'size_bytes': 798043}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00016-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'FoIMzBumFeEAMf_u6SAdzq77T3ImmhFs', 'sha256': '8c9a0752e087516a42a9d587db8043df399e7e086fe0381cdff219755f12d0c3', 'record_count': 10176, 'size_bytes': 793610}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00017-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'Ug2.Rzt4KeM.CR6qTL_vMWzap5HJLLvi', 'sha256': '1fa192ef1e45df0b0fecb9ac4bd64b9fb0d4d7ac9e006f88b3bd8abddc71cbb0', 'record_count': 10176, 'size_bytes': 795237}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00018-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'x6JfGjMeiwJvN1xFh_XyVnvkg3cdVkzt', 'sha256': 'd617324c67459811a1ca5c2b1e5dde7b298ee1e35306e38e04fdfbb707a4e395', 'record_count': 10176, 'size_bytes': 796340}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_items/part-00019-d8f3c8c2-bbf5-4313-9465-6e215c5c7b02-c000.snappy.parquet', 'version_id': 'gh7DauEpgQaG.HFZgGB0L.TofmFx3sSK', 'sha256': 'fb2e212deebc16fecfe19055b870f1504570acc61ec22edcdc40940353a3e071', 'record_count': 10176, 'size_bytes': 797701}]}, 'order_item_options': {'record_count': 193017, 'dataset_path': 's3://globalpartners-project-sampollack/bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/', 'files': [{'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00000-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'tBp4C9mjO0RpRqnatsXBp3WymFZdzILT', 'sha256': 'd4180d2c053e85cb80ab5e954890a77526138b10e2f801d545d036d2b365ea6c', 'record_count': 9651, 'size_bytes': 472498}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00001-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'k63iXVKNDe4LgpaGRT7hkj3wdws5vac9', 'sha256': 'cc64e077df3dfed3d27970d3158999e6cbd859f3f54e5cc27ccc7b25958b0035', 'record_count': 9651, 'size_bytes': 471607}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00002-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 't2eglCHWJ0op7XQWy0BAtcRkwKrQ3BCB', 'sha256': 'e56cefcaac88cb968195ae42e2bf8448d59287a610b5650d58f782a91675e248', 'record_count': 9651, 'size_bytes': 472115}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00003-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'z00n0tLtu4wwCZL1YISA6vwY.f82yPIs', 'sha256': '50c537be5618463389c4de487d6dd38b271c72caf73e84d0d260d2471ed8bc2a', 'record_count': 9651, 'size_bytes': 471881}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00004-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'Wu1KWU1rKKKNyZd64bXTtLgKCh2ByUhq', 'sha256': '6cca980dfb7bc54f614398de0e09f642c803f432f8e8a1fe0c1583ee239a50df', 'record_count': 9651, 'size_bytes': 470672}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00005-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': '0w233lxodlmO_TXmXEHpLHW51FtMr_hx', 'sha256': '7033edcd958d87ef578e08192a548561491e2e6772579f760ab84b584498649a', 'record_count': 9651, 'size_bytes': 472311}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00006-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'c44JgP03lPtAraR0uMLz0Bj5V1KhRWA.', 'sha256': '614b303ef30218cc12b970a1708574e79c168ad02ae5c9fefa416b334c469630', 'record_count': 9650, 'size_bytes': 472619}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00007-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'XzD4fSVB_DI6U4YeQbd5k3vaafYp3Dj3', 'sha256': '22dafa77488854e1d7816998c508137c738885e0616a474193dd7d8a8c8ac335', 'record_count': 9650, 'size_bytes': 471970}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00008-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': '3me7fVkmaaOwmwQoxgk.fouOsGk8Q30b', 'sha256': '04d687d0c1522a97d9a482d05e3ae651131b14994a76dd5f343b138346d96061', 'record_count': 9650, 'size_bytes': 472494}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00009-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'oKTkV_XnCb5XzJ4KWs5C8oNfm7I57jfO', 'sha256': '2c18bbd1dc3c218ec72be2472f489e14319c813146338ab3d4f6a1e814fef997', 'record_count': 9651, 'size_bytes': 472200}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00010-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'NTdEtfEsRtJveQ0BN7XI3p.WN1x.oZNH', 'sha256': '75b988e60e97feabcd53f8e228571f8f5b33b0f1f973a01cdba8e4d7e0501272', 'record_count': 9651, 'size_bytes': 471118}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00011-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': '8nUSx6u84eNX9.grL7vi69xqfQNB04Ay', 'sha256': '09923917599f26cc6765c4ed0d67f6776f269aa2cf81c00b1c16f1f0f994c71b', 'record_count': 9651, 'size_bytes': 472100}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00012-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'ulaEURI_NlL3oLY_IUJlss8X8SProq4O', 'sha256': 'de9694be4dd45be89024c599d537128faff32cf756314653fbce7f047f0ae399', 'record_count': 9651, 'size_bytes': 471024}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00013-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'NigB387lr0FA544zt5qO.vtpSmuN0R6L', 'sha256': '553266ecccb0d85518497bd6c91a473cc0fa8985f66ac3ba59eda16fd8f00708', 'record_count': 9651, 'size_bytes': 471166}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00014-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'VUKIgWcUo8wA32c.PTe2ndlfx3Bkmg.T', 'sha256': 'd6f61ce6f7cc25aaa62162018735d8269ddba5239d82af7b1a2aa68d86a12354', 'record_count': 9651, 'size_bytes': 471390}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00015-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'sUY5awbSHUURsfwDfSFwkoHlHl_YOQjA', 'sha256': '1a6386ba414123a0c59d076cb4ced27e73ce347a21d5fe12828e67dfe42edaca', 'record_count': 9651, 'size_bytes': 472952}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00016-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': '7NP5tjJcVyN5COaVIoUxudoVEFZeVGfr', 'sha256': '266766cc9d9049bdaf770ac89eac04368cbf3165e51294b38ff98d44fdf08144', 'record_count': 9651, 'size_bytes': 471771}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00017-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': '8aMu6itm.blv98XElvnFBkoX5g_Ow4e1', 'sha256': '15eb6be29c139f52061dd02961391db81c6a55cf4522bf225f201a88a3f17aca', 'record_count': 9651, 'size_bytes': 472505}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00018-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': 'bKkvGWfBb6w12TKBuIAjsyKFgNh4.RVU', 'sha256': '75c15cbadf8f40f08481f06e89c61c585c06c7b432ba1f90a6d37c9dafc485e6', 'record_count': 9651, 'size_bytes': 471727}, {'key': 'bronze-versions/jr_3ffd6263bd98eb3ba7517a170349318166e7fc378624eda4f9a7599957f5c596-c9a965f8138347c4a4d7ddc788aa7d74/order_item_options/part-00019-3d5f2b8f-ce6f-400b-96ad-b18e45dda7d9-c000.snappy.parquet', 'version_id': '.DqBAyPrG8A0JXi3hUrB4VNrkbGz562g', 'sha256': '926e2c93a346ae0bf53bcbb33d288de232b2b865fdd9ae73e65dce9a029fb43b', 'record_count': 9651, 'size_bytes': 470082}]}}}

TABLES = [
    "dbo.date_dim",
    "dbo.order_items",
    "dbo.order_item_options"
]

def read_json(key, missing_ok=False):
    try:
        return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
    except ClientError as exc:
        if missing_ok and exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise

# Resolve identity without calling the Glue control-plane API.
# Native resume is not supported until the recovery controller can safely
# propagate the original identity before any resumed job starts.
def resolve_identity(args, job_run_id):
    workflow_name = args.get("WORKFLOW_NAME")
    workflow_run_id = args.get("WORKFLOW_RUN_ID")
    explicit_id = args.get("LOGICAL_WORKFLOW_ID")
    if bool(workflow_name) != bool(workflow_run_id):
        raise ValueError("Incomplete Glue workflow identity")
    if workflow_name and workflow_name != "globalpartners-daily-etl-workflow":
        raise ValueError("Unexpected workflow name")
    for value in (workflow_run_id, explicit_id):
        if value is not None and not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", value):
            raise ValueError("Invalid workflow ID")
    if workflow_run_id and explicit_id and explicit_id != workflow_run_id:
        raise ValueError("Native workflow recovery mapping is not yet supported")
    logical_id = explicit_id or workflow_run_id or f"standalone-{job_run_id}"
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", logical_id):
        raise ValueError("Invalid logical workflow ID")
    requires_assignment = bool(explicit_id and explicit_id != workflow_run_id)
    return workflow_name, workflow_run_id, logical_id, requires_assignment


# BEGIN SHARED RECOVERY AUTHORIZATION
_recovery_namespace = {
    "__name__": "recovery_authorization"
}
exec(
    compile('\nimport hashlib\nimport json\nimport re\nimport time\n\nfrom datetime import datetime, timezone\nfrom botocore.exceptions import ClientError\n\n\n# ============================================================\n# RECOVERY CONFIGURATION\n# ============================================================\n\nBUCKET = "globalpartners-project-sampollack"\nWORKFLOW_NAME = "globalpartners-daily-etl-workflow"\n\nMAX_RECOVERY_ATTEMPTS = 1\nAUTHORIZATION_VALIDITY_SECONDS = 1800\nBINDING_WAIT_SECONDS = 300\nBINDING_POLL_SECONDS = 10\n\nRECOVERY_ARGUMENTS = [\n    "RECOVERY_MODE",\n    "ORIGINAL_WORKFLOW_NAME",\n    "ORIGINAL_WORKFLOW_RUN_ID",\n    "RECOVERY_ATTEMPT",\n    "RECOVERY_REQUEST_ID",\n    "RECOVERY_AUTHORIZATION_PATH",\n]\n\nJOB_ALIASES = {\n    "globalpartners-rds-extraction": "bronze",\n    "globalpartners-silver-order-items": "silver-order-items",\n    "globalpartners-silver-order-item-options": "silver-order-item-options",\n    "globalpartners-gold-customer-metrics": "gold",\n}\n\n\n# ============================================================\n# METADATA UTILITIES\n# ============================================================\n\ndef utc_now():\n    return datetime.now(timezone.utc)\n\n\ndef parse_timestamp(value):\n    result = datetime.fromisoformat(value.replace("Z", "+00:00"))\n\n    if result.tzinfo is None:\n        raise ValueError("Recovery timestamp must include timezone")\n\n    return result.astimezone(timezone.utc)\n\n\ndef validate_identifier(value, field):\n    if not isinstance(value, str) or not re.fullmatch(\n        r"[A-Za-z0-9_-]{1,256}", value\n    ):\n        raise ValueError(f"Invalid recovery identifier: {field}")\n\n    return value\n\n\ndef read_object(s3, key, missing_ok=False):\n    try:\n        response = s3.get_object(\n            Bucket=BUCKET,\n            Key=key,\n        )\n        return response["Body"].read()\n\n    except ClientError as exc:\n        if missing_ok and exc.response["Error"]["Code"] in (\n            "NoSuchKey",\n            "404",\n        ):\n            return None\n\n        raise\n\n\ndef read_json(s3, key, missing_ok=False):\n    raw = read_object(s3, key, missing_ok)\n\n    if raw is None:\n        return None\n\n    result = json.loads(raw)\n\n    if not isinstance(result, dict):\n        raise ValueError(f"Invalid JSON metadata: {key}")\n\n    return result\n\n\ndef sha256_digest(raw):\n    return hashlib.sha256(raw).hexdigest()\n\n\ndef recovery_root(logical_id, attempt):\n    validate_identifier(logical_id, "logical_workflow_id")\n\n    if type(attempt) is not int or attempt != MAX_RECOVERY_ATTEMPTS:\n        raise ValueError("Unsupported recovery attempt")\n\n    return (\n        f"recovery/run-metadata/workflows/{logical_id}/"\n        f"recovery-attempts/attempt-{attempt}/"\n    )\n\n\n# ============================================================\n# PINNED INPUT VALIDATION\n# ============================================================\n\ndef validate_pinned_inputs(s3, authorization, logical_id):\n    pinned_inputs = authorization.get("pinned_inputs")\n\n    if not isinstance(pinned_inputs, list) or not pinned_inputs:\n        raise ValueError("Recovery authorization has no pinned inputs")\n\n    assignment_root = (\n        f"recovery/run-metadata/workflows/{logical_id}/"\n    )\n\n    allowed_assignments = {\n        assignment_root + "bronze-release.json",\n        assignment_root + "silver-order-items-release.json",\n        assignment_root + "silver-order-item-options-release.json",\n        assignment_root + "gold-release.json",\n        assignment_root + "gold-inputs.json",\n    }\n\n    allowed_release_roots = (\n        "bronze-versions/",\n        "silver-versions/order-items/",\n        "silver-versions/order-item-options/",\n        "gold-versions/",\n    )\n\n    validated = set()\n\n    for entry in pinned_inputs:\n        if not isinstance(entry, dict):\n            raise ValueError("Invalid pinned input entry")\n\n        key = entry.get("key")\n        expected_hash = entry.get("sha256")\n\n        if not isinstance(key, str):\n            raise ValueError("Invalid pinned input key")\n\n        if (\n            key not in allowed_assignments\n            and not (\n                key.startswith(allowed_release_roots)\n                and key.endswith("/release.json")\n                and ".." not in key\n            )\n        ):\n            raise ValueError(f"Unauthorized pinned input path: {key}")\n\n        if not isinstance(expected_hash, str) or not re.fullmatch(\n            r"[0-9a-f]{64}", expected_hash\n        ):\n            raise ValueError(f"Invalid SHA-256 digest: {key}")\n\n        if key in validated:\n            raise ValueError(f"Duplicate pinned input: {key}")\n\n        raw = read_object(s3, key)\n\n        if sha256_digest(raw) != expected_hash:\n            raise ValueError(f"Pinned input integrity failure: {key}")\n\n        validated.add(key)\n\n    print(f"Validated {len(validated)} pinned recovery inputs.")\n\n    return validated\n\n\n# ============================================================\n# RECOVERY AUTHORIZATION\n# ============================================================\n\ndef authorize_recovery(s3, args, job_run_id):\n    job_name = args["JOB_NAME"]\n\n    if job_name not in JOB_ALIASES:\n        raise ValueError("Unknown recovery job")\n\n    if args.get("RECOVERY_MODE") != "true":\n        raise ValueError("Recovery mode is not enabled")\n\n    if args.get("WORKFLOW_NAME") or args.get("WORKFLOW_RUN_ID"):\n        raise ValueError(\n            "Controller recovery must be launched independently"\n        )\n\n    logical_id = validate_identifier(\n        args.get("LOGICAL_WORKFLOW_ID"),\n        "LOGICAL_WORKFLOW_ID",\n    )\n\n    original_run_id = validate_identifier(\n        args.get("ORIGINAL_WORKFLOW_RUN_ID"),\n        "ORIGINAL_WORKFLOW_RUN_ID",\n    )\n\n    request_id = validate_identifier(\n        args.get("RECOVERY_REQUEST_ID"),\n        "RECOVERY_REQUEST_ID",\n    )\n\n    validate_identifier(job_run_id, "JOB_RUN_ID")\n\n    if args.get("JOB_RUN_ID") != job_run_id:\n        raise ValueError("Recovery job run identity mismatch")\n\n    if args.get("JOB_NAME") != job_name:\n        raise ValueError("Recovery job name mismatch")\n\n    if args.get("ORIGINAL_WORKFLOW_NAME") != WORKFLOW_NAME:\n        raise ValueError("Unexpected original workflow name")\n\n    if logical_id != original_run_id:\n        raise ValueError("Original and logical workflow IDs disagree")\n\n    if args.get("RECOVERY_ATTEMPT") != "1":\n        raise ValueError("Recovery attempt limit exceeded")\n\n    attempt = 1\n    alias = JOB_ALIASES[job_name]\n    root = recovery_root(logical_id, attempt)\n\n    authorization_key = root + f"{alias}-authorization.json"\n    binding_key = root + f"{alias}-binding.json"\n\n    expected_path = f"s3://{BUCKET}/{authorization_key}"\n\n    if args.get("RECOVERY_AUTHORIZATION_PATH") != expected_path:\n        raise ValueError("Unexpected recovery authorization path")\n\n    authorization_raw = read_object(s3, authorization_key)\n    authorization = json.loads(authorization_raw)\n\n    expected_identity = {\n        "metadata_schema_version": 1,\n        "logical_workflow_id": logical_id,\n        "original_workflow_name": WORKFLOW_NAME,\n        "original_workflow_run_id": original_run_id,\n        "recovery_attempt": attempt,\n        "recovery_request_id": request_id,\n        "job_name": job_name,\n    }\n\n    for field, expected in expected_identity.items():\n        if authorization.get(field) != expected:\n            raise ValueError(\n                f"Recovery authorization mismatch: {field}"\n            )\n\n    issued_at = parse_timestamp(authorization["issued_at_utc"])\n    expires_at = parse_timestamp(authorization["expires_at_utc"])\n\n    validity = (expires_at - issued_at).total_seconds()\n\n    if not 0 < validity <= AUTHORIZATION_VALIDITY_SECONDS:\n        raise ValueError("Invalid authorization validity period")\n\n    if not issued_at <= utc_now() < expires_at:\n        raise ValueError("Recovery authorization expired or not yet valid")\n\n    authorization_hash = sha256_digest(authorization_raw)\n\n    # Wait for the controller to bind this authorization to\n    # the actual Glue JobRunId returned by StartJobRun.\n\n    deadline = time.monotonic() + BINDING_WAIT_SECONDS\n\n    while True:\n        if utc_now() >= expires_at:\n            raise ValueError("Authorization expired while awaiting binding")\n\n        binding = read_json(s3, binding_key, missing_ok=True)\n\n        if binding is not None:\n            break\n\n        remaining = deadline - time.monotonic()\n\n        if remaining <= 0:\n            raise TimeoutError("Recovery job-run binding was not received")\n\n        time.sleep(min(BINDING_POLL_SECONDS, remaining))\n\n    expected_binding = {\n        **expected_identity,\n        "job_run_id": job_run_id,\n        "authorization_sha256": authorization_hash,\n    }\n\n    for field, expected in expected_binding.items():\n        if binding.get(field) != expected:\n            raise ValueError(f"Recovery binding mismatch: {field}")\n\n    pinned_keys = validate_pinned_inputs(\n        s3,\n        authorization,\n        logical_id,\n    )\n\n    metadata_root = (\n        f"recovery/run-metadata/workflows/{logical_id}/"\n    )\n\n    required_keys = {\n        metadata_root + "bronze-release.json",\n    }\n\n    if alias == "gold":\n        required_keys.update({\n            metadata_root + "silver-order-items-release.json",\n            metadata_root + "silver-order-item-options-release.json",\n        })\n\n    if not required_keys.issubset(pinned_keys):\n        raise ValueError("Required upstream assignments were not pinned")\n\n    if utc_now() >= expires_at:\n        raise ValueError("Recovery authorization expired during validation")\n\n    print("========== RECOVERY AUTHORIZATION PASSED ==========")\n    print(f"Logical workflow ID: {logical_id}")\n    print(f"Recovery attempt: {attempt}")\n    print(f"Recovery request ID: {request_id}")\n    print(f"Authorized job: {job_name}")\n    print(f"Bound job run ID: {job_run_id}")\n\n    return WORKFLOW_NAME, original_run_id, logical_id, True\n\n\n# ============================================================\n# SHARED WORKFLOW IDENTITY RESOLUTION\n# ============================================================\n\ndef resolve_recovery_identity(\n    s3,\n    args,\n    job_run_id,\n    original_resolver,\n):\n    recovery_mode = args.get("RECOVERY_MODE")\n\n    if recovery_mode == "true":\n        return authorize_recovery(s3, args, job_run_id)\n\n    if recovery_mode not in (None, "false"):\n        raise ValueError("Invalid RECOVERY_MODE")\n\n    if any(\n        name in args\n        for name in RECOVERY_ARGUMENTS\n        if name != "RECOVERY_MODE"\n    ):\n        raise ValueError("Recovery arguments supplied outside recovery mode")\n\n    explicit_id = args.get("LOGICAL_WORKFLOW_ID")\n    native_id = args.get("WORKFLOW_RUN_ID")\n\n    if explicit_id and explicit_id != native_id:\n        raise ValueError(\n            "Explicit workflow identity requires controller authorization"\n        )\n\n    return original_resolver(args, job_run_id)',
            "recovery_authorization.py", "exec"),
    _recovery_namespace,
)

workflow_name, workflow_run_id, logical_id, requires_assignment = (
    _recovery_namespace["resolve_recovery_identity"](
        s3,
        args,
        job_run_id,
        resolve_identity,
    )
)
# END SHARED RECOVERY AUTHORIZATION

assignment_key = f"recovery/run-metadata/workflows/{logical_id}/bronze-release.json"
print(f"Bronze execution ID: {execution_id}")
print(f"Logical workflow ID: {logical_id}")
print(f"Bronze assignment: {uri(assignment_key)}")

def validate_assignment(a):
    if (a.get("metadata_schema_version") != 1 or
        a.get("logical_workflow_id") != logical_id or
        a.get("job_name") != args["JOB_NAME"] or
        a.get("workflow_name") != workflow_name):
        raise ValueError("Invalid Bronze assignment identity")
    eid, rid = a["execution_id"], a["job_run_id"]
    if not re.fullmatch(re.escape(rid) + r"-[0-9a-f]{32}", eid) or "/" in rid:
        raise ValueError("Invalid assigned execution ID")
    root = f"bronze-versions/{eid}/"
    if a["release_manifest_path"] != uri(root + "release.json"):
        raise ValueError("Invalid assigned manifest path")
    r = read_json(root + "release.json")
    if (r["execution_id"] != eid or r["job_run_id"] != rid or
        r["job_name"] != args["JOB_NAME"] or
        set(r["datasets"]) != {t.split(".")[-1] for t in TABLES}):
        raise ValueError("Invalid assigned release")
    for name, d in r["datasets"].items():
        path = uri(root + name + "/")
        if (d["dataset_path"] != path or d["execution_id"] != eid or
            d["job_run_id"] != rid or d["job_name"] != args["JOB_NAME"] or
            d["dataset"] != f"bronze-{name}" or
            type(d["record_count"]) is not int or d["record_count"] <= 0 or
            d["rejected_record_count"] != 0):
            raise ValueError(f"Invalid assigned dataset: {name}")
        files = [uri(o["Key"]) for o in objects(root + name + "/")
                 if o["Key"].endswith(".parquet")]
        if not files or spark.read.parquet(*files).count() != d["record_count"]:
            raise ValueError(f"Assigned dataset count mismatch: {name}")
    return r

# Compare-and-swap prevents a replay from replacing a newer release.
def publish_current(r):
    key = "bronze/current.json"
    for _ in range(5):
        try:
            obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
            current = json.loads(obj["Body"].read())
            if current["execution_id"] == r["execution_id"]:
                return
            if datetime.fromisoformat(current["published_at_utc"]) >= datetime.fromisoformat(r["published_at_utc"]):
                print("Newer Bronze current release retained.")
                return
            condition = {"IfMatch": obj["ETag"]}
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                raise
            condition = {"IfNoneMatch": "*"}
        try:
            s3.put_object(Bucket=S3_BUCKET, Key=key,
                          Body=json.dumps(r, indent=2).encode("utf-8"),
                          ContentType="application/json", **condition)
            return
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("PreconditionFailed", "412", "ConditionalRequestConflict", "409"):
                raise
    raise RuntimeError("Bronze current pointer update conflict")

# Fail before extraction if the runtime SDK cannot perform conditional writes.
if not {"IfMatch", "IfNoneMatch"}.issubset(s3.meta.service_model.operation_model("PutObject").input_shape.members):
    raise RuntimeError("Installed boto3/botocore lacks conditional PutObject support")
assignment = read_json(assignment_key, missing_ok=True)
if assignment is not None:
    release = validate_assignment(assignment)
    print(f"Reusing assigned Bronze release: {release['execution_id']}")
else:
    if requires_assignment:
        raise ValueError("Missing Bronze assignment for requested logical workflow")

    # --------------------------------------------------
    # 3. Replay the validated, version-pinned archive
    # --------------------------------------------------

    def read_verified_object(key, version_id, expected_hash):
        response = s3.get_object(
            Bucket=S3_BUCKET,
            Key=key,
            VersionId=version_id
        )

        with response["Body"] as body:
            raw = body.read()

        if response.get("VersionId") != version_id:
            raise ValueError(f"Version mismatch: {key}")

        if hashlib.sha256(raw).hexdigest() != expected_hash:
            raise ValueError(f"Archive integrity failure: {key}")

        return raw

    archive = ARCHIVED_SOURCE

    manifest_key = archive["manifest_path"].split("/", 3)[3]

    manifest_raw = read_verified_object(
        manifest_key,
        archive["manifest_version_id"],
        archive["manifest_sha256"]
    )

    archived_manifest = json.loads(manifest_raw)

    for field in ("job_name", "job_run_id", "execution_id"):
        if archived_manifest[field] != archive["lineage"][field]:
            raise ValueError(f"Archive lineage mismatch: {field}")

    if set(archived_manifest["datasets"]) != set(archive["datasets"]):
        raise ValueError("Archive dataset inventory mismatch")

    archived_files = {}

    for folder_name, metadata in archive["datasets"].items():

        original_dataset = archived_manifest["datasets"][folder_name]

        if (
            original_dataset["record_count"] != metadata["record_count"]
            or original_dataset["dataset_path"] != metadata["dataset_path"]
        ):
            raise ValueError(f"Archive metadata mismatch: {folder_name}")

        print(f"Replaying archived dataset: {folder_name}")

        target = staging_root + folder_name + "/"
        archived_files[folder_name] = {}

        for entry in metadata["files"]:

            raw = read_verified_object(
                entry["key"],
                entry["version_id"],
                entry["sha256"]
            )

            if len(raw) != entry["size_bytes"]:
                raise ValueError("Archived file size mismatch")

            filename = entry["key"].rsplit("/", 1)[-1]

            s3.put_object(
                Bucket=S3_BUCKET,
                Key=target + filename,
                Body=raw,
                IfNoneMatch="*"
            )

            archived_files[folder_name][filename] = entry["sha256"]

        actual = spark.read.parquet(uri(target)).count()

        if actual != metadata["record_count"]:
            raise ValueError(f"Replay count mismatch: {folder_name}")

        staged[folder_name] = actual

        print(f"Replay staging validated: {folder_name}: {actual} records")

    # --------------------------------------------------
    # 4. Publish all three validated tables
    # --------------------------------------------------
    if set(staged) != {table.split(".")[-1] for table in TABLES}:
        raise ValueError("Incomplete Bronze extraction")

    published = {}
    for folder_name, count in staged.items():
        source_prefix = staging_root + folder_name + "/"
        target_prefix = version_root + folder_name + "/"
        files = [obj for obj in objects(source_prefix)
                 if obj["Key"].endswith(".parquet")]
        if not files:
            raise ValueError(f"No staged Parquet files for {folder_name}")

        staged_names = {
            obj["Key"][len(source_prefix):] for obj in files
        }

        if staged_names != set(archived_files[folder_name]):
            raise ValueError("Staged archive inventory mismatch")

        for obj in files:
            key = obj["Key"]
            destination = target_prefix + key[len(source_prefix):]
            s3.copy({"Bucket": S3_BUCKET, "Key": key}, S3_BUCKET, destination)
            if s3.head_object(Bucket=S3_BUCKET, Key=destination)["ContentLength"] != obj["Size"]:
                raise ValueError(f"Copy size mismatch: {destination}")

            response = s3.get_object(
                Bucket=S3_BUCKET,
                Key=destination
            )

            with response["Body"] as body:
                published_bytes = body.read()

            expected_hash = archived_files[folder_name][
                key[len(source_prefix):]
            ]

            if hashlib.sha256(published_bytes).hexdigest() != expected_hash:
                raise ValueError(f"Published file integrity failure: {destination}")

        actual = spark.read.parquet(uri(target_prefix)).count()
        if actual != count:
            raise ValueError(f"Published count mismatch for {folder_name}: {count} != {actual}")

        published[folder_name] = {
            "dataset": f"bronze-{folder_name}",
            "job_name": args["JOB_NAME"],
            "job_run_id": job_run_id,
            "execution_id": execution_id,
            "dataset_path": uri(target_prefix),
            "record_count": count,
            "rejected_record_count": 0,
            "published_at_utc": now()
        }
        print(f"Published {folder_name}: {len(files)} Parquet files, {actual} records")

    release = {
        "job_name": args["JOB_NAME"],
        "job_run_id": job_run_id,
        "execution_id": execution_id,
        "published_at_utc": now(),
        "datasets": published,
        "source_mode": "S3_ARCHIVED_REPLAY",
        "archived_source": {
            "lineage": ARCHIVED_SOURCE["lineage"],
            "manifest_path": ARCHIVED_SOURCE["manifest_path"],
            "manifest_version_id": ARCHIVED_SOURCE["manifest_version_id"],
            "manifest_sha256": ARCHIVED_SOURCE["manifest_sha256"]
        }
    }

    # Store release metadata before switching the shared pointer.
    put_json(version_root + "release.json", release)
    assignment = {
        "metadata_schema_version": 1,
        "logical_workflow_id": logical_id,
        "workflow_name": workflow_name,
        "workflow_run_id": workflow_run_id,
        "job_name": args["JOB_NAME"],
        "job_run_id": job_run_id,
        "execution_id": execution_id,
        "release_manifest_path": uri(version_root + "release.json"),
        "registered_at_utc": now()
    }
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=assignment_key,
                      Body=json.dumps(assignment, indent=2).encode("utf-8"),
                      ContentType="application/json", IfNoneMatch="*")
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in ("PreconditionFailed", "412"):
            raise
        assignment = read_json(assignment_key)
        release = validate_assignment(assignment)
        print("Concurrent assignment already exists; using registered release.")

print(f"Pinned Bronze release: {assignment['execution_id']}")
print(f"Bronze assignment registered: {uri(assignment_key)}")
job.commit()
publish_current(release)
print("Bronze publication pointer reconciled.")

# --------------------------------------------------
# 5. Best-effort cleanup after successful publication
# --------------------------------------------------
try:
    keys = [{"Key": obj["Key"]} for obj in objects(staging_root)]
    for start in range(0, len(keys), 1000):
        result = s3.delete_objects(
            Bucket=S3_BUCKET, Delete={"Objects": keys[start:start + 1000]}
        )
        if result.get("Errors"):
            print(f"WARNING: staging cleanup errors: {result['Errors']}")
    print("Bronze staging cleanup attempted.")
except Exception as exc:
    print(f"WARNING: staging cleanup failed: {exc}")

print("Bronze release ready for downstream processing.")