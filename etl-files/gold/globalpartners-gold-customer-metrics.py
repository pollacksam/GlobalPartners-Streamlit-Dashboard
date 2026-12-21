import sys
import json
import re
from uuid import uuid4
import boto3
from botocore.exceptions import ClientError
from datetime import datetime, timezone
import pandas as pd
import numpy as np
from awsglue.transforms import *
from pyspark.sql import functions as F
from pyspark.sql.window import Window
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
optional_names = ["WORKFLOW_NAME", "WORKFLOW_RUN_ID", "LOGICAL_WORKFLOW_ID"]
optional_names += ['RECOVERY_MODE', 'ORIGINAL_WORKFLOW_NAME', 'ORIGINAL_WORKFLOW_RUN_ID', 'RECOVERY_ATTEMPT', 'RECOVERY_REQUEST_ID', 'RECOVERY_AUTHORIZATION_PATH']
args = getResolvedOptions(sys.argv, ["JOB_NAME"] + [
    name for name in optional_names
    if any(a == f"--{name}" or a.startswith(f"--{name}=") for a in sys.argv)
])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# ============================================================
# RUN-SPECIFIC STAGING AND VERSIONED PUBLICATION
# ============================================================
BUCKET = "globalpartners-project-sampollack"
job_run_id = args["JOB_RUN_ID"]
execution_id = f"{job_run_id}-{uuid4().hex}"
print(f"Gold execution ID: {execution_id}")
s3 = boto3.client("s3")
staging_root = f"staging/gold/customer-metrics/{job_run_id}/{execution_id}/"
version_root = f"gold-versions/{execution_id}/"
expected_datasets = {
    "customer-metrics", "clv", "rfm", "churn", "loyalty",
    "sales-trends", "restaurant-performance", "restaurant-anomaly-summary"
}
staged = {}
silver_inputs = {}


def uri(key):
    return f"s3://{BUCKET}/{key}"


def now():
    return datetime.now(timezone.utc).isoformat()


def read_json(key, missing_ok=False):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except ClientError as exc:
        if missing_ok and exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise


def conditional_register(key, value):
    for _ in range(5):
        try:
            s3.put_object(Bucket=BUCKET, Key=key,
                          Body=json.dumps(value, indent=2).encode("utf-8"),
                          ContentType="application/json", IfNoneMatch="*")
            return value
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in (
                "PreconditionFailed", "412", "ConditionalRequestConflict", "409"
            ):
                raise
            existing = read_json(key, missing_ok=True)
            if existing is not None:
                return existing
    raise RuntimeError(f"Assignment registration conflict: {key}")


def validate_execution(eid, rid):
    if not isinstance(rid, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", rid):
        raise ValueError("Invalid job run ID")
    if not isinstance(eid, str) or not re.fullmatch(re.escape(rid) + r"-[0-9a-f]{32}", eid):
        raise ValueError("Invalid execution ID")


required = {"IfMatch", "IfNoneMatch"}
if not required.issubset(s3.meta.service_model.operation_model("PutObject").input_shape.members):
    raise RuntimeError("Installed boto3/botocore lacks conditional PutObject support")
print(f"Boto3 version: {boto3.__version__}")
print("Conditional S3 write support validated.")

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
    requires_assignment = bool(workflow_name or explicit_id)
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

metadata_root = f"recovery/run-metadata/workflows/{logical_id}/"
bronze_key = metadata_root + "bronze-release.json"
gold_key = metadata_root + "gold-release.json"
inputs_key = metadata_root + "gold-inputs.json"
print(f"Logical workflow ID: {logical_id}")
print(f"Bronze assignment: {uri(bronze_key)}")
print(f"Gold assignment: {uri(gold_key)}")


def validate_assignment(a, job_name, root):
    if (a.get("metadata_schema_version") != 1 or
        a.get("logical_workflow_id") != logical_id or
        a.get("job_name") != job_name or
        a.get("workflow_name") != workflow_name):
        raise ValueError("Invalid assignment identity")
    eid, rid = a["execution_id"], a["job_run_id"]
    validate_execution(eid, rid)
    key = f"{root}{eid}/release.json"
    if a["release_manifest_path"] != uri(key):
        raise ValueError("Invalid assignment manifest path")
    r = read_json(key)
    if any(r[k] != a[k] for k in ("execution_id", "job_run_id", "job_name")):
        raise ValueError("Assignment and release disagree")
    return r


def make_assignment(r, root):
    return {"metadata_schema_version": 1, "logical_workflow_id": logical_id,
            "workflow_name": workflow_name, "workflow_run_id": workflow_run_id,
            "job_name": r["job_name"], "job_run_id": r["job_run_id"],
            "execution_id": r["execution_id"],
            "release_manifest_path": uri(root + r["execution_id"] + "/release.json"),
            "registered_at_utc": now()}




def read_silver_manifest(dataset, manifest):
    key = f"silver/{dataset}"
    run_id = manifest.get("job_run_id")
    source_execution_id = manifest.get("execution_id")
    if (not isinstance(run_id, str) or not re.fullmatch(r"jr_[0-9a-f]+", run_id)
            or not isinstance(source_execution_id, str)
            or not re.fullmatch(re.escape(run_id) + r"-[0-9a-f]{32}", source_execution_id)):
        raise ValueError(f"Invalid Silver execution identifier: {key}")
    expected_path = uri(f"silver-versions/{dataset}/{source_execution_id}/")
    if (manifest.get("dataset") != f"silver-{dataset}"
            or manifest.get("job_name") != f"globalpartners-silver-{dataset}"
            or manifest.get("dataset_path") != expected_path):
        raise ValueError(f"Invalid Silver manifest: {key}")
    print(f"Silver execution ID {dataset}: {source_execution_id}")
    if int(manifest["record_count"]) <= 0:
        raise ValueError(f"Empty Silver input: {dataset}")
    silver_inputs[dataset] = manifest
    print(f"Silver input {dataset}: {expected_path}")
    return expected_path


def validate_bronze_lineage():
    """Validate both Silver manifests before reading any Parquet data."""
    sources = {}
    for dataset, table in {
        "order-items": "order_items",
        "order-item-options": "order_item_options",
    }.items():
        manifest = silver_inputs[dataset]
        bronze = manifest.get("bronze_input")
        if not isinstance(bronze, dict):
            raise ValueError(f"Missing Bronze lineage for {dataset}")
        run_id = bronze.get("job_run_id")
        execution_id = bronze.get("execution_id")
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError(f"Invalid Bronze job run ID for {dataset}")
        if not isinstance(execution_id, str) or not execution_id.startswith(run_id + "-") or "/" in execution_id:
            raise ValueError(f"Invalid Bronze execution ID for {dataset}")
        expected_path = uri(f"bronze-versions/{execution_id}/{table}/")
        if (bronze.get("dataset") != f"bronze-{table}"
                or bronze.get("job_name") != "globalpartners-rds-extraction"
                or bronze.get("dataset_path") != expected_path):
            raise ValueError(f"Invalid Bronze source identity for {dataset}")
        counts = [bronze.get("record_count"), manifest.get("record_count"),
                  manifest.get("rejected_record_count")]
        if any(type(value) is not int or value < 0 for value in counts):
            raise ValueError(f"Invalid lineage record counts for {dataset}")
        bronze_count, silver_count, rejected_count = counts
        if bronze_count != silver_count + rejected_count:
            raise ValueError(f"Bronze/Silver record reconciliation failed for {dataset}")
        sources[dataset] = bronze
        print(f"Lineage reconciled {dataset}: {bronze_count} = {silver_count} + {rejected_count}")

    items = sources["order-items"]
    options = sources["order-item-options"]
    for field in ("job_run_id", "execution_id"):
        if items[field] != options[field]:
            raise ValueError(f"Bronze lineage mismatch: {field} differs between Silver inputs")
    print(f"Shared Bronze execution ID: {items['execution_id']}")
    print("BRONZE LINEAGE VALIDATION PASSED")
    return {
        "job_name": items["job_name"],
        "job_run_id": items["job_run_id"],
        "execution_id": items["execution_id"],
        "release_manifest_path": uri(f"bronze-versions/{items['execution_id']}/release.json"),
    }


def validate_silver(frame, dataset):
    actual = frame.toDF().count()
    expected = int(silver_inputs[dataset]["record_count"])
    if actual != expected:
        raise ValueError(f"Silver {dataset}: expected {expected}, found {actual}")
    print(f"Silver {dataset} validated: {actual} records")


def stage_path(dataset):
    return uri(staging_root + dataset + "/")


def stage_dataset(df, dataset, expected_count=None):
    if dataset not in expected_datasets or dataset in staged:
        raise ValueError(f"Unexpected or duplicate Gold dataset: {dataset}")
    count = df.count() if expected_count is None else expected_count
    # A run with no anomalous restaurants is valid.
    if count == 0 and dataset != "restaurant-anomaly-summary":
        raise ValueError(f"Empty Gold dataset: {dataset}")
    path = stage_path(dataset)
    df.write.mode("overwrite").format("parquet").option("compression", "snappy").save(path)
    actual = spark.read.parquet(path).count()
    if actual != count:
        raise ValueError(f"Staging count mismatch for {dataset}: {count} != {actual}")
    staged[dataset] = count
    print(f"Staged and validated {dataset}: {actual} records")


def objects(prefix):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        yield from page.get("Contents", [])


def publish_gold_release():
    if set(staged) != expected_datasets:
        raise ValueError(f"Missing Gold datasets: {expected_datasets - set(staged)}")
    published = {}
    for dataset, count in staged.items():
        source = staging_root + dataset + "/"
        target = version_root + dataset + "/"
        files = [obj for obj in objects(source) if obj["Key"].endswith(".parquet")]
        if not files:
            raise ValueError(f"No staged Parquet files for {dataset}")
        for obj in files:
            key = obj["Key"]
            destination = target + key[len(source):]
            s3.copy({"Bucket": BUCKET, "Key": key}, BUCKET, destination)
            if s3.head_object(Bucket=BUCKET, Key=destination)["ContentLength"] != obj["Size"]:
                raise ValueError(f"Copy size mismatch: {destination}")
        actual = spark.read.parquet(uri(target)).count()
        if actual != count:
            raise ValueError(f"Published count mismatch for {dataset}: {count} != {actual}")
        published[dataset] = {
            "dataset": f"gold-{dataset}", "job_name": args["JOB_NAME"],
            "job_run_id": job_run_id, "execution_id": execution_id,
            "dataset_path": uri(target),
            "record_count": count, "rejected_record_count": 0,
            "published_at_utc": datetime.now(timezone.utc).isoformat()
        }
        print(f"Published {dataset}: {len(files)} Parquet files, {actual} records")
    release = {
        "job_name": args["JOB_NAME"], "job_run_id": job_run_id,
        "execution_id": execution_id,
        "published_at_utc": datetime.now(timezone.utc).isoformat(),
        "bronze_lineage": bronze_lineage,
        "silver_inputs": silver_inputs, "datasets": published
    }
    s3.put_object(Bucket=BUCKET, Key=version_root + "release.json",
                  Body=json.dumps(release, indent=2).encode("utf-8"),
                  ContentType="application/json", IfNoneMatch="*")
    assignment = conditional_register(gold_key, make_assignment(release, "gold-versions/"))
    return validate_gold(assignment)


def cleanup_staging():
    # Cleanup is best effort after publication; never invalidate a good release.
    try:
        keys = [{"Key": obj["Key"]} for obj in objects(staging_root)]
        for start in range(0, len(keys), 1000):
            result = s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys[start:start+1000]})
            if result.get("Errors"):
                print(f"WARNING: staging cleanup errors: {result['Errors']}")
        print("Gold staging cleanup attempted.")
    except Exception as exc:
        print(f"WARNING: staging cleanup failed: {exc}")


# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

def silver_parquet_paths(dataset_path):
    """List only Parquet objects in the validated Silver release."""
    bucket_uri = f"s3://{BUCKET}/"
    if not dataset_path.startswith(bucket_uri):
        raise ValueError(f"Unexpected Silver bucket: {dataset_path}")
    prefix = dataset_path[len(bucket_uri):]
    paths = sorted(
        uri(obj["Key"]) for obj in objects(prefix)
        if obj["Key"].endswith(".parquet")
    )
    if not paths:
        raise ValueError(f"No Silver Parquet files: {dataset_path}")
    print(f"Silver Parquet files selected: {len(paths)} from {dataset_path}")
    return paths


# Resolve immutable upstream assignments before any metric computation.
def resolve_inputs():
    bronze = validate_assignment(read_json(bronze_key),
                                 "globalpartners-rds-extraction", "bronze-versions/")
    selected = {}
    for dataset, table in (("order-items", "order_items"),
                           ("order-item-options", "order_item_options")):
        assignment = read_json(metadata_root + f"silver-{dataset}-release.json")
        release = validate_assignment(assignment, f"globalpartners-silver-{dataset}",
                                      f"silver-versions/{dataset}/")
        if release["bronze_input"] != bronze["datasets"][table]:
            raise ValueError(f"Silver input differs from assigned Bronze: {dataset}")
        read_silver_manifest(dataset, release)
        selected[dataset] = assignment
    lineage = validate_bronze_lineage()
    candidate = {"metadata_schema_version": 1, "logical_workflow_id": logical_id,
                 "workflow_name": workflow_name, "bronze_lineage": lineage,
                 "silver_assignments": selected, "silver_inputs": silver_inputs,
                 "registered_at_utc": now()}
    pinned = conditional_register(inputs_key, candidate)
    for field in candidate:
        if field != "registered_at_utc" and pinned.get(field) != candidate[field]:
            raise ValueError(f"Gold input assignment mismatch: {field}")
    print(f"Pinned Gold inputs: {uri(inputs_key)}")
    return lineage


def validate_gold(assignment):
    release = validate_assignment(assignment, args["JOB_NAME"], "gold-versions/")
    if (release["silver_inputs"] != silver_inputs or
        release["bronze_lineage"] != bronze_lineage or
        set(release["datasets"]) != expected_datasets):
        raise ValueError("Assigned Gold release has invalid inputs or datasets")
    for dataset, manifest in release["datasets"].items():
        path = uri(f"gold-versions/{release['execution_id']}/{dataset}/")
        count = manifest["record_count"]
        if (manifest["dataset"] != f"gold-{dataset}" or manifest["dataset_path"] != path or
            any(manifest[k] != release[k] for k in ("job_name", "job_run_id", "execution_id")) or
            type(count) is not int or count < 0 or
            (count == 0 and dataset != "restaurant-anomaly-summary") or
            manifest["rejected_record_count"] != 0):
            raise ValueError(f"Invalid Gold dataset manifest: {dataset}")
        if spark.read.parquet(*silver_parquet_paths(path)).count() != count:
            raise ValueError(f"Assigned Gold count mismatch: {dataset}")
    return release


def release_rank(r):
    inputs = r["silver_inputs"]
    return (datetime.fromisoformat(inputs["order-items"]["bronze_input"]["published_at_utc"]),
            min(datetime.fromisoformat(m["published_at_utc"]) for m in inputs.values()),
            max(datetime.fromisoformat(m["published_at_utc"]) for m in inputs.values()),
            datetime.fromisoformat(r["published_at_utc"]))


def publish_current(release):
    for _ in range(5):
        try:
            obj = s3.get_object(Bucket=BUCKET, Key="gold/current.json")
            current = json.loads(obj["Body"].read())
            if current == release:
                break
            if release_rank(current) >= release_rank(release):
                print("Newer Gold current release retained.")
                return
            condition = {"IfMatch": obj["ETag"]}
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                raise
            condition = {"IfNoneMatch": "*"}
        try:
            s3.put_object(Bucket=BUCKET, Key="gold/current.json",
                          Body=json.dumps(release, indent=2).encode("utf-8"),
                          ContentType="application/json", **condition)
            break
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("PreconditionFailed", "412", "ConditionalRequestConflict", "409"):
                raise
    else:
        raise RuntimeError("Gold current pointer update conflict")
    # Informational pointers are not an atomic snapshot. Only advance them
    # while this release is authoritative, with per-object CAS protection.
    for dataset, manifest in release["datasets"].items():
        legacy = "restaurant-performance/anomaly-summary" if dataset == "restaurant-anomaly-summary" else dataset
        key = f"gold/{legacy}/current.json"
        for _ in range(5):
            try:
                obj = s3.get_object(Bucket=BUCKET, Key=key)
                old = json.loads(obj["Body"].read())
                if old == manifest:
                    break
                condition = {"IfMatch": obj["ETag"]}
            except ClientError as exc:
                if exc.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                    raise
                condition = {"IfNoneMatch": "*"}
            if read_json("gold/current.json") != release:
                return
            try:
                s3.put_object(Bucket=BUCKET, Key=key,
                              Body=json.dumps(manifest, indent=2).encode("utf-8"),
                              ContentType="application/json", **condition)
                break
            except ClientError as exc:
                if exc.response["Error"]["Code"] not in ("PreconditionFailed", "412", "ConditionalRequestConflict", "409"):
                    raise
        else:
            raise RuntimeError(f"Informational pointer update conflict: {key}")
    print("Gold publication pointer reconciled.")


def finish(release):
    print(f"Pinned Gold release: {release['execution_id']}")
    job.commit()
    publish_current(release)
    cleanup_staging()
    print("Gold release ready for downstream processing.")


if not requires_assignment:
    raise ValueError("Standalone Gold requires --LOGICAL_WORKFLOW_ID with completed Silver assignments")
bronze_lineage = resolve_inputs()
existing = read_json(gold_key, missing_ok=True)
if existing is not None:
    release = validate_gold(existing)
    print(f"Reusing assigned Gold release: {release['execution_id']}")
    finish(release)
else:
    order_items_path = silver_inputs["order-items"]["dataset_path"]
    order_item_options_path = silver_inputs["order-item-options"]["dataset_path"]

    # Script generated for node Order Item Options
    OrderItemOptions_node1796916213153 = glueContext.create_dynamic_frame.from_options(format_options={}, connection_type="s3", format="parquet", connection_options={"paths": silver_parquet_paths(order_item_options_path), "recurse": False}, transformation_ctx="OrderItemOptions_node1796916213153")

    # Script generated for node Order Items
    OrderItems_node1796916151175 = glueContext.create_dynamic_frame.from_options(format_options={}, connection_type="s3", format="parquet", connection_options={"paths": silver_parquet_paths(order_items_path), "recurse": False}, transformation_ctx="OrderItems_node1796916151175")

    validate_silver(OrderItems_node1796916151175, "order-items")
    validate_silver(OrderItemOptions_node1796916213153, "order-item-options")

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
    print(f"Gold records prepared: {gold_count}")

    if gold_count != int(silver_inputs["order-items"]["record_count"]):
        raise ValueError("Gold line-item count does not match Silver order-items")

    if gold_count == 0:
        raise Exception("ERROR: Gold dataset contains zero records!")

    # Write existing line-item Gold data to S3 (overwrite existing files)
    stage_dataset(gold_df, "customer-metrics", gold_count)

    print("Existing line-item Gold dataset successfully staged.")


    # ============================================================
    # CUSTOMER LIFETIME VALUE (CLV)
    # ============================================================

    def calculate_clv(source_df, anomaly_filter):

        # Exclude anomalous line items when requested
        if anomaly_filter == "Anomalies Excluded":
            source_df = source_df.filter(
                (F.col("item_price") <= 500) &
                (F.col("item_quantity") <= 100)
            )

        # Retain valid customer IDs and revenue values
        clv_source = source_df.filter(
            F.col("user_id").isNotNull() &
            F.col("revenue").isNotNull()
        )

        # Aggregate revenue and distinct orders by customer
        customer_clv = (
            clv_source
            .groupBy("user_id")
            .agg(
                F.sum("revenue").alias("customer_clv"),
                F.countDistinct("order_id").alias("order_count")
            )
        )

        # Calculate average customer rank, matching pandas
        # rank(method="average", pct=True)
        rank_window = Window.orderBy("customer_clv")

        tie_window = Window.partitionBy("customer_clv")

        total_window = Window.partitionBy()

        customer_clv = (
            customer_clv
            .withColumn(
                "_rank_min",
                F.rank().over(rank_window)
            )
            .withColumn(
                "_tie_count",
                F.count("*").over(tie_window)
            )
            .withColumn(
                "_total_customers",
                F.count("*").over(total_window)
            )
        )

        customer_clv = customer_clv.withColumn(
            "clv_percentile",
            (
                F.col("_rank_min")
                + (F.col("_tie_count") - 1) / 2.0
            ) / F.col("_total_customers")
        )

        # Assign CLV segments using the existing dashboard thresholds
        customer_clv = customer_clv.withColumn(
            "clv_segment",
            F.when(
                F.col("clv_percentile") <= 0.20,
                "Low CLV"
            )
            .when(
                F.col("clv_percentile") <= 0.80,
                "Medium CLV"
            )
            .otherwise("High CLV")
        )

        # Identify which CLV version was calculated
        customer_clv = customer_clv.withColumn(
            "anomaly_filter",
            F.lit(anomaly_filter)
        )

        # Return the customer-level CLV dataset
        return customer_clv.select(
            "user_id",
            "customer_clv",
            "order_count",
            "clv_percentile",
            "clv_segment",
            "anomaly_filter"
        )


    # Calculate CLV with all records
    clv_all_records = calculate_clv(
        gold_df,
        "All Records"
    )

    # Calculate CLV with anomalous records excluded
    clv_no_anomalies = calculate_clv(
        gold_df,
        "Anomalies Excluded"
    )

    # Combine both CLV datasets
    clv_df = clv_all_records.unionByName(
        clv_no_anomalies
    )

    # Validate CLV output
    clv_count = clv_df.count()

    print(f"Total CLV records prepared: {clv_count}")

    if clv_count == 0:
        raise Exception("ERROR: CLV dataset contains zero records!")

    # Display customer counts for each version
    clv_df.groupBy("anomaly_filter").agg(
        F.count("*").alias("customer_count")
    ).show()

    # Write CLV dataset to S3
    stage_dataset(clv_df, "clv", clv_count)

    print("CLV Gold dataset successfully staged.")


    # # ============================================================
    # # CLV VALIDATION (Uncomment to perform if job fails)
    # # ============================================================

    # clv_validation = spark.read.parquet(
    #     stage_path("clv")
    # )

    # # Compare total customer revenue by anomaly filter
    # clv_validation.groupBy("anomaly_filter").agg(
    #     F.count("*").alias("customer_count"),
    #     F.sum("customer_clv").alias("total_customer_revenue"),
    #     F.avg("customer_clv").alias("average_clv")
    # ).show(truncate=False)

    # # Compare the two CLV records for each customer
    # clv_comparison = (
    #     clv_validation
    #     .groupBy("user_id")
    #     .agg(
    #         F.max(
    #             F.when(
    #                 F.col("anomaly_filter") == "All Records",
    #                 F.col("customer_clv")
    #             )
    #         ).alias("clv_all_records"),
    #         F.max(
    #             F.when(
    #                 F.col("anomaly_filter") == "Anomalies Excluded",
    #                 F.col("customer_clv")
    #             )
    #         ).alias("clv_no_anomalies"),
    #         F.max(
    #             F.when(
    #                 F.col("anomaly_filter") == "All Records",
    #                 F.col("clv_segment")
    #             )
    #         ).alias("segment_all_records"),
    #         F.max(
    #             F.when(
    #                 F.col("anomaly_filter") == "Anomalies Excluded",
    #                 F.col("clv_segment")
    #             )
    #         ).alias("segment_no_anomalies")
    #     )
    # )

    # # Count customers whose CLV changed
    # clv_comparison.select(
    #     F.sum(
    #         F.when(
    #             F.abs(
    #                 F.col("clv_all_records") -
    #                 F.col("clv_no_anomalies")
    #             ) > 0.01, 1
    #         ).otherwise(0)
    #     ).alias("customers_with_clv_changes"),

    #     F.sum(
    #         F.when(
    #             F.col("segment_all_records") !=
    #             F.col("segment_no_anomalies"), 1
    #         ).otherwise(0)
    #     ).alias("customers_with_segment_changes")
    # ).show()


    # ============================================================
    # CUSTOMER SEGMENTATION (RFM)
    # ============================================================

    # Ensure timestamps are interpreted consistently as UTC
    spark.conf.set("spark.sql.session.timeZone", "UTC")


    def add_average_percentile_score(
        source_df,
        value_column,
        score_column,
        reverse=False
    ):
        """
    Reproduce Pandas rank(method='average', pct=True)
    using Spark window functions.
    """

        rank_window = Window.orderBy(F.col(value_column))
        tie_window = Window.partitionBy(value_column)
        total_window = Window.partitionBy()

        scored_df = (
            source_df
            .withColumn(
                "_rank_min",
                F.rank().over(rank_window)
            )
            .withColumn(
                "_tie_count",
                F.count("*").over(tie_window)
            )
            .withColumn(
                "_total_customers",
                F.count("*").over(total_window)
            )
        )

        # Average rank divided by total customer count
        scored_df = scored_df.withColumn(
            "_percentile",
            (
                F.col("_rank_min")
                + (F.col("_tie_count") - 1) / 2.0
            ) / F.col("_total_customers")
        )

        # Convert percentile into a score from 1 to 5
        score_expression = F.ceil(
            F.col("_percentile") * 5
        )

        # Recency scoring is reversed:
        # fewer days since last purchase = higher score
        if reverse:
            score_expression = 6 - score_expression

        scored_df = scored_df.withColumn(
            score_column,
            F.greatest(
                F.lit(1),
                F.least(F.lit(5), score_expression)
            ).cast("int")
        )

        return scored_df.drop(
            "_rank_min",
            "_tie_count",
            "_total_customers",
            "_percentile"
        )


    def calculate_rfm(source_df, lookback_months):

        # Aggregate line-item revenue into individual customer orders
        rfm_orders = (
            source_df
            .groupBy("user_id", "order_id")
            .agg(
                F.sum("revenue").alias("order_revenue"),
                F.min("creation_time_utc").alias("order_date")
            )
        )

        # Establish the reference date using the latest transaction
        reference_date = (
            source_df
            .agg(
                F.max(F.to_date("creation_time_utc"))
                .alias("reference_date")
            )
            .first()["reference_date"]
        )

        if reference_date is None:
            raise Exception(
                "ERROR: Unable to establish RFM reference date!"
            )

        # Calculate each customer's most recent purchase date
        customer_recency = (
            rfm_orders
            .groupBy("user_id")
            .agg(
                F.max("order_date").alias("last_purchase")
            )
            .withColumn(
                "recency_days",
                F.datediff(
                    F.lit(reference_date),
                    F.to_date("last_purchase")
                )
            )
        )

        # Establish the selected lookback window
        # Spark add_months handles month-end dates consistently
        window_start = F.add_months(
            F.lit(reference_date),
            -lookback_months
        )

        reference_timestamp = F.to_timestamp(
            F.lit(str(reference_date))
        )

        window_start_timestamp = F.to_timestamp(
            window_start
        )

        # Restrict purchases to the selected lookback period
        recent_orders = rfm_orders.filter(
            (F.col("order_date") >= window_start_timestamp)
            & (F.col("order_date") <= reference_timestamp)
        )

        # Calculate frequency and monetary value
        customer_frequency_monetary = (
            recent_orders
            .groupBy("user_id")
            .agg(
                F.countDistinct("order_id").alias("frequency"),
                F.sum("order_revenue").alias("monetary")
            )
        )

        # Retain customers without purchases in the lookback period
        customer_rfm = (
            customer_recency
            .join(
                customer_frequency_monetary,
                on="user_id",
                how="left"
            )
            .fillna(
                {
                    "frequency": 0,
                    "monetary": 0
                }
            )
        )

        # Calculate RFM scores using average-rank percentiles
        customer_rfm = add_average_percentile_score(
            customer_rfm,
            "recency_days",
            "R_score",
            reverse=True
        )

        customer_rfm = add_average_percentile_score(
            customer_rfm,
            "frequency",
            "F_score"
        )

        customer_rfm = add_average_percentile_score(
            customer_rfm,
            "monetary",
            "M_score"
        )

        # Ensure customers with no purchases receive the lowest
        # Frequency and Monetary scores
        customer_rfm = (
            customer_rfm
            .withColumn(
                "F_score",
                F.when(
                    F.col("frequency") == 0,
                    1
                ).otherwise(F.col("F_score"))
            )
            .withColumn(
                "M_score",
                F.when(
                    F.col("monetary") == 0,
                    1
                ).otherwise(F.col("M_score"))
            )
        )

        # Assign customer segments using existing dashboard rules
        customer_rfm = customer_rfm.withColumn(
            "customer_segment",
            F.when(
                (F.col("R_score") >= 4)
                & (F.col("F_score") >= 4)
                & (F.col("M_score") >= 4),
                "VIP"
            )
            .when(
                (F.col("R_score") >= 4)
                & (F.col("F_score") <= 2),
                "New Customer"
            )
            .when(
                (F.col("R_score") <= 2)
                & (F.col("F_score") <= 2),
                "Churn Risk"
            )
            .otherwise("Other")
        )

        # Add the lookback period for dashboard filtering
        customer_rfm = customer_rfm.withColumn(
            "lookback_months",
            F.lit(lookback_months)
        )

        customer_rfm = customer_rfm.withColumn(
            "reference_date",
            F.lit(reference_date)
        )

        return customer_rfm.select(
            "user_id",
            "reference_date",
            "lookback_months",
            "recency_days",
            "frequency",
            "monetary",
            "R_score",
            "F_score",
            "M_score",
            "customer_segment"
        )


    # Prepare RFM source data
    rfm_source = (
        gold_df
        .select(
            "user_id",
            "order_id",
            "creation_time_utc",
            "revenue"
        )
        .filter(
            F.col("user_id").isNotNull()
            & F.col("order_id").isNotNull()
            & F.col("creation_time_utc").isNotNull()
            & F.col("revenue").isNotNull()
        )
    )

    # Generate all three RFM lookback periods
    rfm_3_months = calculate_rfm(rfm_source, 3)
    rfm_6_months = calculate_rfm(rfm_source, 6)
    rfm_12_months = calculate_rfm(rfm_source, 12)

    # Combine all RFM customer datasets
    rfm_df = (
        rfm_3_months
        .unionByName(rfm_6_months)
        .unionByName(rfm_12_months)
    )

    # Validate RFM output
    rfm_count = rfm_df.count()

    print(f"Total RFM records prepared: {rfm_count}")

    if rfm_count == 0:
        raise Exception("ERROR: RFM dataset contains zero records!")

    # Validate customer counts by lookback period
    rfm_df.groupBy("lookback_months").agg(
        F.countDistinct("user_id").alias("customer_count"),
        F.count("*").alias("rfm_records")
    ).orderBy("lookback_months").show()

    # Validate customer distribution by segment
    rfm_df.groupBy(
        "lookback_months",
        "customer_segment"
    ).agg(
        F.count("*").alias("customer_count")
    ).orderBy(
        "lookback_months",
        "customer_segment"
    ).show()

    # Write RFM Gold dataset to S3
    stage_dataset(rfm_df, "rfm", rfm_count)

    print("RFM Gold dataset successfully staged.")


    # # ============================================================
    # # RFM VALIDATION: Compare 6-Month Gold Output Against Pandas (Uncomment to perform if job fails)
    # # ============================================================

    # print("\n========== RFM VALIDATION STARTED ==========")

    # # ------------------------------------------------------------
    # # 1. Recreate the existing Streamlit Pandas RFM calculations
    # # ------------------------------------------------------------

    # rfm_validation_pd = (
    #     gold_df
    #     .select(
    #         "user_id",
    #         "order_id",
    #         "creation_time_utc",
    #         "revenue"
    #     )
    #     .toPandas()
    # )

    # # Match Streamlit data type conversions
    # rfm_validation_pd["revenue"] = pd.to_numeric(
    #     rfm_validation_pd["revenue"],
    #     errors="coerce"
    # )

    # rfm_validation_pd["creation_time_utc"] = pd.to_datetime(
    #     rfm_validation_pd["creation_time_utc"],
    #     errors="coerce",
    #     utc=True
    # )

    # # Match Streamlit missing-value exclusions
    # rfm_validation_pd = rfm_validation_pd.dropna(
    #     subset=[
    #         "user_id",
    #         "order_id",
    #         "creation_time_utc",
    #         "revenue"
    #     ]
    # )

    # # Match Streamlit reference date:
    # # Maximum transaction timestamp, normalized to midnight UTC
    # reference_date_pd = (
    #     rfm_validation_pd["creation_time_utc"]
    #     .max()
    #     .normalize()
    # )

    # # Match the dashboard's 6-month lookback window
    # window_start_pd = (
    #     reference_date_pd - pd.DateOffset(months=6)
    # )

    # print(f"Validation reference date: {reference_date_pd}")
    # print(f"Validation window start: {window_start_pd}")

    # # ------------------------------------------------------------
    # # 2. Aggregate line-item revenue to customer/order level
    # # ------------------------------------------------------------

    # customer_orders_pd = (
    #     rfm_validation_pd
    #     .groupby(
    #         ["user_id", "order_id"],
    #         as_index=False
    #     )
    #     .agg(
    #         order_revenue=("revenue", "sum"),
    #         order_date=("creation_time_utc", "min")
    #     )
    # )

    # # ------------------------------------------------------------
    # # 3. Calculate customer recency using all available history
    # # ------------------------------------------------------------

    # customer_recency_pd = (
    #     customer_orders_pd
    #     .groupby("user_id", as_index=False)
    #     .agg(
    #         last_purchase=("order_date", "max")
    #     )
    # )

    # customer_recency_pd["recency_days"] = (
    #     reference_date_pd
    #     - customer_recency_pd["last_purchase"].dt.normalize()
    # ).dt.days

    # customer_recency_pd = customer_recency_pd[
    #     ["user_id", "recency_days"]
    # ]

    # # ------------------------------------------------------------
    # # 4. Calculate frequency and monetary value in 6-month window
    # # ------------------------------------------------------------

    # recent_orders_pd = customer_orders_pd[
    #     (
    #         customer_orders_pd["order_date"]
    #         >= window_start_pd
    #     )
    #     &
    #     (
    #         customer_orders_pd["order_date"]
    #         <= reference_date_pd
    #     )
    # ].copy()

    # recent_customer_metrics_pd = (
    #     recent_orders_pd
    #     .groupby("user_id", as_index=False)
    #     .agg(
    #         frequency=("order_id", "nunique"),
    #         monetary=("order_revenue", "sum")
    #     )
    # )

    # # Retain customers with no purchases in the lookback window
    # rfm_expected_pd = (
    #     customer_recency_pd
    #     .merge(
    #         recent_customer_metrics_pd,
    #         on="user_id",
    #         how="left"
    #     )
    # )

    # rfm_expected_pd[["frequency", "monetary"]] = (
    #     rfm_expected_pd[["frequency", "monetary"]]
    #     .fillna(0)
    # )

    # # ------------------------------------------------------------
    # # 5. Reproduce the exact Streamlit average-rank scoring
    # # ------------------------------------------------------------

    # # Recency: lower number of days = better score
    # rfm_expected_pd["R_score"] = (
    #     6 - np.ceil(
    #         rfm_expected_pd["recency_days"]
    #         .rank(method="average", pct=True) * 5
    #     )
    # ).clip(1, 5).astype(int)

    # # Frequency: higher number of orders = better score
    # rfm_expected_pd["F_score"] = (
    #     np.ceil(
    #         rfm_expected_pd["frequency"]
    #         .rank(method="average", pct=True) * 5
    #     )
    # ).clip(1, 5).astype(int)

    # # Monetary: higher spending = better score
    # rfm_expected_pd["M_score"] = (
    #     np.ceil(
    #         rfm_expected_pd["monetary"]
    #         .rank(method="average", pct=True) * 5
    #     )
    # ).clip(1, 5).astype(int)

    # # Match Streamlit's zero-frequency/monetary overrides
    # rfm_expected_pd.loc[
    #     rfm_expected_pd["frequency"] == 0,
    #     "F_score"
    # ] = 1

    # rfm_expected_pd.loc[
    #     rfm_expected_pd["monetary"] == 0,
    #     "M_score"
    # ] = 1

    # # ------------------------------------------------------------
    # # 6. Reproduce the existing customer segment definitions
    # # ------------------------------------------------------------

    # rfm_expected_pd["customer_segment"] = np.select(
    #     [
    #         (
    #             (rfm_expected_pd["R_score"] >= 4)
    #             &
    #             (rfm_expected_pd["F_score"] >= 4)
    #             &
    #             (rfm_expected_pd["M_score"] >= 4)
    #         ),
    #         (
    #             (rfm_expected_pd["R_score"] >= 4)
    #             &
    #             (rfm_expected_pd["F_score"] <= 2)
    #         ),
    #         (
    #             (rfm_expected_pd["R_score"] <= 2)
    #             &
    #             (rfm_expected_pd["F_score"] <= 2)
    #         )
    #     ],
    #     [
    #         "VIP",
    #         "New Customer",
    #         "Churn Risk"
    #     ],
    #     default="Other"
    # )

    # # ------------------------------------------------------------
    # # 7. Convert the 6-month Spark Gold output to Pandas
    # # ------------------------------------------------------------

    # rfm_actual_pd = (
    #     rfm_6_months
    #     .select(
    #         "user_id",
    #         "recency_days",
    #         "frequency",
    #         "monetary",
    #         "R_score",
    #         "F_score",
    #         "M_score",
    #         "customer_segment"
    #     )
    #     .toPandas()
    # )

    # # ------------------------------------------------------------
    # # 8. Compare total customer counts
    # # ------------------------------------------------------------

    # expected_customer_count = len(rfm_expected_pd)
    # actual_customer_count = len(rfm_actual_pd)

    # print("\n--- CUSTOMER COUNT VALIDATION ---")
    # print(f"Expected customers: {expected_customer_count}")
    # print(f"Actual Gold customers: {actual_customer_count}")

    # if expected_customer_count != actual_customer_count:
    #     raise Exception(
    #         "RFM VALIDATION FAILED: Customer counts do not match!"
    #     )

    # print("PASS: Total customer counts match.")

    # # ------------------------------------------------------------
    # # 9. Compare customer counts and averages by segment
    # # ------------------------------------------------------------

    # expected_summary_pd = (
    #     rfm_expected_pd
    #     .groupby("customer_segment")
    #     .agg(
    #         customer_count=("user_id", "count"),
    #         avg_recency=("recency_days", "mean"),
    #         avg_frequency=("frequency", "mean"),
    #         avg_monetary=("monetary", "mean")
    #     )
    #     .reset_index()
    # )

    # actual_summary_pd = (
    #     rfm_actual_pd
    #     .groupby("customer_segment")
    #     .agg(
    #         customer_count=("user_id", "count"),
    #         avg_recency=("recency_days", "mean"),
    #         avg_frequency=("frequency", "mean"),
    #         avg_monetary=("monetary", "mean")
    #     )
    #     .reset_index()
    # )

    # summary_comparison_pd = expected_summary_pd.merge(
    #     actual_summary_pd,
    #     on="customer_segment",
    #     how="outer",
    #     suffixes=("_expected", "_actual"),
    #     indicator=True
    # )

    # summary_numeric_columns = [
    #     "avg_recency",
    #     "avg_frequency",
    #     "avg_monetary"
    # ]

    # summary_pass = (
    #     (summary_comparison_pd["_merge"] == "both").all()
    #     and
    #     (
    #         summary_comparison_pd["customer_count_expected"]
    #         ==
    #         summary_comparison_pd["customer_count_actual"]
    #     ).all()
    # )

    # for column in summary_numeric_columns:
    #     summary_pass = summary_pass and np.isclose(
    #         summary_comparison_pd[f"{column}_expected"],
    #         summary_comparison_pd[f"{column}_actual"],
    #         rtol=1e-9,
    #         atol=1e-6,
    #         equal_nan=True
    #     ).all()

    # print("\n--- SEGMENT SUMMARY VALIDATION ---")
    # print("\nExpected Pandas summary:")
    # print(expected_summary_pd.to_string(index=False))

    # print("\nActual Gold summary:")
    # print(actual_summary_pd.to_string(index=False))

    # if not summary_pass:
    #     raise Exception(
    #         "RFM VALIDATION FAILED: Segment summaries do not match!"
    #     )

    # print("\nPASS: Segment counts and averages match.")

    # # ------------------------------------------------------------
    # # 10. Compare every customer's RFM values and scores
    # # ------------------------------------------------------------

    # customer_comparison_pd = rfm_expected_pd.merge(
    #     rfm_actual_pd,
    #     on="user_id",
    #     how="outer",
    #     suffixes=("_expected", "_actual"),
    #     indicator=True,
    #     validate="one_to_one"
    # )

    # if not (customer_comparison_pd["_merge"] == "both").all():
    #     raise Exception(
    #         "RFM VALIDATION FAILED: Customer IDs do not match!"
    #     )

    # exact_columns = [
    #     "recency_days",
    #     "frequency",
    #     "R_score",
    #     "F_score",
    #     "M_score",
    #     "customer_segment"
    # ]

    # for column in exact_columns:
    #     matches = (
    #         customer_comparison_pd[f"{column}_expected"]
    #         ==
    #         customer_comparison_pd[f"{column}_actual"]
    #     )

    #     if not matches.all():
    #         raise Exception(
    #             f"RFM VALIDATION FAILED: Mismatch in {column}!"
    #         )

    # # Monetary values can have tiny floating-point differences
    # monetary_matches = np.isclose(
    #     customer_comparison_pd["monetary_expected"],
    #     customer_comparison_pd["monetary_actual"],
    #     rtol=1e-9,
    #     atol=1e-6,
    #     equal_nan=True
    # )

    # if not monetary_matches.all():
    #     raise Exception(
    #         "RFM VALIDATION FAILED: Customer monetary values do not match!"
    #     )

    # print("PASS: All customer-level RFM metrics and scores match.")

    # # ------------------------------------------------------------
    # # 11. Display a sample of individual customer comparisons
    # # ------------------------------------------------------------

    # sample_customers_pd = (
    #     customer_comparison_pd
    #     .sort_values("user_id")
    #     .head(10)
    # )

    # print("\n--- SAMPLE CUSTOMER VALIDATION ---")

    # print(
    #     sample_customers_pd[
    #         [
    #             "user_id",
    #             "recency_days_expected",
    #             "frequency_expected",
    #             "monetary_expected",
    #             "R_score_expected",
    #             "F_score_expected",
    #             "M_score_expected",
    #             "customer_segment_expected"
    #         ]
    #     ].to_string(index=False)
    # )

    # # ------------------------------------------------------------
    # # 12. Final validation result
    # # ------------------------------------------------------------

    # print("\n========== RFM VALIDATION PASSED ==========")
    # print("All 6-month RFM calculations match the Pandas reference.")
    # print("Customer counts, segment summaries, and individual")
    # print("customer metrics and scores have been validated.")


    # ============================================================
    # CHURN GOLD DATASET
    # ============================================================

    print("\n========== CHURN GOLD STARTED ==========")

    # Use UTC to match the existing Streamlit calculations.
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # Prepare source data.
    # Keep customers with valid user/order/date fields.
    # Revenue nulls are treated as zero when aggregating order spend.
    churn_source = (
        gold_df
        .select(
            "user_id",
            "order_id",
            "creation_time_utc",
            "revenue"
        )
        .filter(
            F.col("user_id").isNotNull() &
            F.col("order_id").isNotNull() &
            F.col("creation_time_utc").isNotNull()
        )
    )

    # Aggregate line items to one row per customer/order.
    churn_orders = (
        churn_source
        .groupBy("user_id", "order_id")
        .agg(
            F.min("creation_time_utc").alias("order_date"),
            F.sum(
                F.coalesce(F.col("revenue"), F.lit(0.0))
            ).alias("order_revenue")
        )
    )

    # Use the latest transaction date as the reference date.
    reference_date = (
        churn_source
        .agg(F.max(F.to_date("creation_time_utc")).alias("reference_date"))
        .first()["reference_date"]
    )

    if reference_date is None:
        raise ValueError("Unable to calculate Churn Gold: no valid transaction dates.")

    print(f"Churn reference date: {reference_date}")

    # Calculate historical customer metrics.
    # Average order gap is based on consecutive distinct order dates.
    order_window = Window.partitionBy("user_id").orderBy("order_date")

    churn_order_gaps = (
        churn_orders
        .withColumn(
            "previous_order_date",
            F.lag("order_date").over(order_window)
        )
        .withColumn(
            "order_gap_days",
            (
                F.col("order_date").cast("double") -
                F.col("previous_order_date").cast("double")
            ) / 86400.0
        )
    )

    customer_history = (
        churn_order_gaps
        .groupBy("user_id")
        .agg(
            F.max("order_date").alias("last_order_date"),
            F.countDistinct("order_id").alias("total_orders"),
            F.avg("order_gap_days").alias("average_order_gap")
        )
        .withColumn(
            "days_since_last_order",
            F.datediff(
                F.lit(reference_date),
                F.to_date("last_order_date")
            )
        )
        .drop("last_order_date")
    )

    # Calculate churn metrics for each selectable spend period.
    def calculate_churn(source_orders, history_df, months, reference_date):

        recent_period_start = F.add_months(
            F.lit(reference_date), -months
        )

        previous_period_start = F.add_months(
            F.lit(reference_date), -(months * 2)
        )

        recent_period_end = F.date_add(
            F.lit(reference_date), 1
        )

        # Recent and previous spend windows.
        spend_metrics = (
            source_orders
            .groupBy("user_id")
            .agg(
                F.sum(
                    F.when(
                        (F.col("order_date") >= recent_period_start) &
                        (F.col("order_date") < recent_period_end),
                        F.col("order_revenue")
                    ).otherwise(F.lit(0.0))
                ).alias("recent_spend"),

                F.sum(
                    F.when(
                        (F.col("order_date") >= previous_period_start) &
                        (F.col("order_date") < recent_period_start),
                        F.col("order_revenue")
                    ).otherwise(F.lit(0.0))
                ).alias("previous_spend")
            )
        )

        # Retain every customer in the historical customer population.
        churn_df = (
            history_df
            .join(spend_metrics, on="user_id", how="left")
            .fillna({
                "recent_spend": 0.0,
                "previous_spend": 0.0
            })
        )

        # Calculate percentage change while preserving the
        # existing dashboard's zero-previous-spend behavior.
        churn_df = (
            churn_df
            .withColumn(
                "spend_change_pct",
                F.when(
                    F.col("previous_spend") > 0,
                    (
                        (F.col("recent_spend") - F.col("previous_spend")) /
                        F.col("previous_spend")
                    ) * 100
                )
                .when(
                    (F.col("previous_spend") == 0) &
                    (F.col("recent_spend") == 0),
                    F.lit(0.0)
                )
                .otherwise(F.lit(None).cast("double"))
            )
            .withColumn(
                "spend_change_status",
                F.when(
                    (F.col("previous_spend") == 0) &
                    (F.col("recent_spend") > 0),
                    F.lit("No previous-period spending")
                ).otherwise(F.lit("Calculated"))
            )
        )

        # Apply the existing descriptive churn thresholds.
        churn_df = (
            churn_df
            .withColumn(
                "churn_status",
                F.when(
                    F.col("days_since_last_order") > 45,
                    F.lit("At Risk")
                )
                .when(
                    F.col("days_since_last_order") > 30,
                    F.lit("Monitor")
                )
                .otherwise(F.lit("Active"))
            )
            .withColumn("reference_date", F.lit(reference_date))
            .withColumn("lookback_months", F.lit(months))
        )

        return churn_df.select(
            "user_id",
            "reference_date",
            "lookback_months",
            "days_since_last_order",
            "average_order_gap",
            "total_orders",
            "recent_spend",
            "previous_spend",
            "spend_change_pct",
            "spend_change_status",
            "churn_status"
        )


    # Generate all three selectable lookback periods.
    churn_3_months = calculate_churn(
        churn_orders, customer_history, 3, reference_date
    )

    churn_6_months = calculate_churn(
        churn_orders, customer_history, 6, reference_date
    )

    churn_12_months = calculate_churn(
        churn_orders, customer_history, 12, reference_date
    )

    churn_gold_df = (
        churn_3_months
        .unionByName(churn_6_months)
        .unionByName(churn_12_months)
    )

    # Write Churn Gold output using overwrite semantics.
    churn_output_path = stage_path("churn")

    stage_dataset(churn_gold_df, "churn", None)

    # Validation summaries.
    print(f"Total Churn Gold records prepared: {churn_gold_df.count()}")

    print("\nCustomer counts by lookback period:")
    (
        churn_gold_df
        .groupBy("lookback_months")
        .agg(
            F.countDistinct("user_id").alias("customer_count"),
            F.count("*").alias("churn_records")
        )
        .orderBy("lookback_months")
        .show()
    )

    print("\nChurn status distribution:")
    (
        churn_gold_df
        .groupBy("lookback_months", "churn_status")
        .agg(
            F.countDistinct("user_id").alias("customer_count")
        )
        .orderBy("lookback_months", "churn_status")
        .show()
    )

    print("\nSpend change status distribution:")
    (
        churn_gold_df
        .groupBy("lookback_months", "spend_change_status")
        .agg(
            F.countDistinct("user_id").alias("customer_count")
        )
        .orderBy("lookback_months", "spend_change_status")
        .show()
    )

    print("Churn Gold dataset successfully staged.")
    print("========== CHURN GOLD COMPLETED ==========\n")


    # # ============================================================
    # # CHURN GOLD VALIDATION: SPARK VS. PANDAS (Uncomment to perform if job fails)
    # # ============================================================

    # print("\n========== CHURN VALIDATION STARTED ==========")

    # # ------------------------------------------------------------
    # # 1. Recreate the original Streamlit Pandas source dataset
    # # ------------------------------------------------------------

    # churn_validation_source = (
    #     gold_df
    #     .select(
    #         "user_id",
    #         "order_id",
    #         "creation_time_utc",
    #         "revenue"
    #     )
    #     .toPandas()
    # )

    # churn_validation_source["revenue"] = pd.to_numeric(
    #     churn_validation_source["revenue"],
    #     errors="coerce"
    # )

    # churn_validation_source["creation_time_utc"] = pd.to_datetime(
    #     churn_validation_source["creation_time_utc"],
    #     errors="coerce",
    #     utc=True
    # )

    # churn_validation_source = churn_validation_source.dropna(
    #     subset=[
    #         "user_id",
    #         "order_id",
    #         "creation_time_utc"
    #     ]
    # )

    # # Match the Streamlit reference date calculation.
    # validation_reference_date = (
    #     churn_validation_source["creation_time_utc"].max().normalize()
    # )

    # print(f"Validation reference date: {validation_reference_date}")

    # # ------------------------------------------------------------
    # # 2. Recreate customer/order aggregation from Streamlit
    # # ------------------------------------------------------------

    # churn_validation_orders = (
    #     churn_validation_source
    #     .groupby(["user_id", "order_id"], as_index=False)
    #     .agg(
    #         order_revenue=("revenue", "sum"),
    #         order_date=("creation_time_utc", "min")
    #     )
    # )

    # churn_validation_orders = churn_validation_orders.sort_values(
    #     ["user_id", "order_date"]
    # )

    # # Calculate fractional-day gaps exactly as Streamlit does.
    # churn_validation_orders["order_gap_days"] = (
    #     churn_validation_orders
    #     .groupby("user_id")["order_date"]
    #     .diff()
    #     .dt.total_seconds() / 86400
    # )

    # # ------------------------------------------------------------
    # # 3. Recreate historical customer activity metrics
    # # ------------------------------------------------------------

    # churn_expected_history = (
    #     churn_validation_orders
    #     .groupby("user_id", as_index=False)
    #     .agg(
    #         last_order_date=("order_date", "max"),
    #         average_order_gap=("order_gap_days", "mean"),
    #         total_orders=("order_id", "nunique")
    #     )
    # )

    # churn_expected_history["days_since_last_order"] = (
    #     validation_reference_date
    #     - churn_expected_history["last_order_date"].dt.normalize()
    # ).dt.days

    # churn_expected_history = churn_expected_history.drop(
    #     columns=["last_order_date"]
    # )

    # # ------------------------------------------------------------
    # # 4. Convert actual Spark Gold results to Pandas
    # # ------------------------------------------------------------

    # churn_actual_pd = churn_gold_df.toPandas()

    # # Normalize the lookback period data type.
    # churn_actual_pd["lookback_months"] = (
    #     churn_actual_pd["lookback_months"].astype(int)
    # )

    # # ------------------------------------------------------------
    # # 5. Define comparison tolerances
    # # ------------------------------------------------------------

    # numeric_tolerances = {
    #     "average_order_gap": {
    #         "rtol": 1e-9,
    #         "atol": 1e-6
    #     },
    #     "recent_spend": {
    #         "rtol": 1e-9,
    #         "atol": 1e-6
    #     },
    #     "previous_spend": {
    #         "rtol": 1e-9,
    #         "atol": 1e-6
    #     },
    #     "spend_change_pct": {
    #         "rtol": 1e-9,
    #         "atol": 1e-6
    #     }
    # }

    # exact_columns = [
    #     "days_since_last_order",
    #     "total_orders",
    #     "spend_change_status",
    #     "churn_status"
    # ]

    # validation_failures = []

    # # ------------------------------------------------------------
    # # 6. Validate each lookback period independently
    # # ------------------------------------------------------------

    # for months in [3, 6, 12]:

    #     print(f"\n========== {months}-MONTH VALIDATION ==========")

    #     recent_period_start = (
    #         validation_reference_date
    #         - pd.DateOffset(months=months)
    #     )

    #     previous_period_start = (
    #         validation_reference_date
    #         - pd.DateOffset(months=months * 2)
    #     )

    #     period_end_exclusive = (
    #         validation_reference_date + pd.Timedelta(days=1)
    #     )

    #     print(f"Recent period start: {recent_period_start}")
    #     print(f"Previous period start: {previous_period_start}")

    #     # Calculate recent-period spend.
    #     recent_period_spend = (
    #         churn_validation_orders[
    #             (churn_validation_orders["order_date"] >= recent_period_start)
    #             & (churn_validation_orders["order_date"] < period_end_exclusive)
    #         ]
    #         .groupby("user_id", as_index=False)
    #         .agg(
    #             recent_spend=("order_revenue", "sum")
    #         )
    #     )

    #     # Calculate previous-period spend.
    #     previous_period_spend = (
    #         churn_validation_orders[
    #             (churn_validation_orders["order_date"] >= previous_period_start)
    #             & (churn_validation_orders["order_date"] < recent_period_start)
    #         ]
    #         .groupby("user_id", as_index=False)
    #         .agg(
    #             previous_spend=("order_revenue", "sum")
    #         )
    #     )

    #     # Combine expected metrics.
    #     expected = churn_expected_history.merge(
    #         recent_period_spend,
    #         on="user_id",
    #         how="left"
    #     )

    #     expected = expected.merge(
    #         previous_period_spend,
    #         on="user_id",
    #         how="left"
    #     )

    #     expected[
    #         ["recent_spend", "previous_spend"]
    #     ] = expected[
    #         ["recent_spend", "previous_spend"]
    #     ].fillna(0)

    #     # Recreate percentage change calculation.
    #     expected["spend_change_pct"] = np.where(
    #         expected["previous_spend"] > 0,
    #         (
    #             (
    #                 expected["recent_spend"]
    #                 - expected["previous_spend"]
    #             )
    #             / expected["previous_spend"]
    #         ) * 100,
    #         np.where(
    #             expected["recent_spend"] == 0,
    #             0,
    #             np.nan
    #         )
    #     )

    #     # Recreate spend comparison status.
    #     expected["spend_change_status"] = np.where(
    #         (expected["previous_spend"] == 0)
    #         & (expected["recent_spend"] > 0),
    #         "No previous-period spending",
    #         "Calculated"
    #     )

    #     # Recreate churn status.
    #     expected["churn_status"] = np.select(
    #         [
    #             expected["days_since_last_order"] > 45,
    #             expected["days_since_last_order"] > 30
    #         ],
    #         [
    #             "At Risk",
    #             "Monitor"
    #         ],
    #         default="Active"
    #     )

    #     # Select actual Gold records for this period.
    #     actual = churn_actual_pd[
    #         churn_actual_pd["lookback_months"] == months
    #     ].copy()

    #     # --------------------------------------------------------
    #     # Customer count validation
    #     # --------------------------------------------------------

    #     expected_count = expected["user_id"].nunique()
    #     actual_count = actual["user_id"].nunique()

    #     print("\n--- CUSTOMER COUNT VALIDATION ---")
    #     print(f"Expected customers: {expected_count}")
    #     print(f"Actual Gold customers: {actual_count}")

    #     if expected_count != actual_count:
    #         validation_failures.append(
    #             f"{months}-month customer count mismatch"
    #         )
    #         print("FAIL: Customer counts do not match.")
    #     else:
    #         print("PASS: Customer counts match.")

    #     # --------------------------------------------------------
    #     # Customer-level comparison
    #     # --------------------------------------------------------

    #     comparison = expected.merge(
    #         actual,
    #         on="user_id",
    #         how="outer",
    #         suffixes=("_expected", "_actual"),
    #         indicator=True,
    #         validate="one_to_one"
    #     )

    #     missing_customers = (
    #         comparison["_merge"] != "both"
    #     ).sum()

    #     print("\n--- CUSTOMER-LEVEL VALIDATION ---")
    #     print(f"Missing or unmatched customers: {missing_customers}")

    #     if missing_customers > 0:
    #         validation_failures.append(
    #             f"{months}-month unmatched customers"
    #         )

    #     matched = comparison[
    #         comparison["_merge"] == "both"
    #     ].copy()

    #     # Compare exact integer and categorical fields.
    #     for column in exact_columns:

    #         expected_values = matched[f"{column}_expected"]
    #         actual_values = matched[f"{column}_actual"]

    #         matches = (
    #             expected_values.fillna("<NULL>").astype(str)
    #             == actual_values.fillna("<NULL>").astype(str)
    #         )

    #         mismatch_count = int((~matches).sum())

    #         print(f"{column}: {mismatch_count} mismatches")

    #         if mismatch_count > 0:
    #             validation_failures.append(
    #                 f"{months}-month {column} mismatch"
    #             )

    #     # Compare floating-point fields with tolerances.
    #     for column, tolerance in numeric_tolerances.items():

    #         expected_values = pd.to_numeric(
    #             matched[f"{column}_expected"],
    #             errors="coerce"
    #         ).to_numpy(dtype=float)

    #         actual_values = pd.to_numeric(
    #             matched[f"{column}_actual"],
    #             errors="coerce"
    #         ).to_numpy(dtype=float)

    #         matches = np.isclose(
    #             expected_values,
    #             actual_values,
    #             rtol=tolerance["rtol"],
    #             atol=tolerance["atol"],
    #             equal_nan=True
    #         )

    #         mismatch_count = int((~matches).sum())

    #         print(f"{column}: {mismatch_count} mismatches")

    #         if mismatch_count > 0:
    #             validation_failures.append(
    #                 f"{months}-month {column} mismatch"
    #             )

    #     # --------------------------------------------------------
    #     # Summary distribution comparison
    #     # --------------------------------------------------------

    #     print("\n--- CHURN STATUS SUMMARY ---")

    #     expected_status = (
    #         expected
    #         .groupby("churn_status")
    #         .size()
    #         .sort_index()
    #     )

    #     actual_status = (
    #         actual
    #         .groupby("churn_status")
    #         .size()
    #         .sort_index()
    #     )

    #     status_summary = pd.concat(
    #         [
    #             expected_status.rename("expected"),
    #             actual_status.rename("actual")
    #         ],
    #         axis=1
    #     ).fillna(0)

    #     print(status_summary.to_string())

    #     if not status_summary["expected"].equals(
    #         status_summary["actual"]
    #     ):
    #         validation_failures.append(
    #             f"{months}-month churn status summary mismatch"
    #         )
    #         print("FAIL: Churn status distributions differ.")
    #     else:
    #         print("PASS: Churn status distributions match.")

    #     # --------------------------------------------------------
    #     # Spend comparison status summary
    #     # --------------------------------------------------------

    #     print("\n--- SPEND COMPARISON STATUS SUMMARY ---")

    #     expected_spend_status = (
    #         expected
    #         .groupby("spend_change_status")
    #         .size()
    #         .sort_index()
    #     )

    #     actual_spend_status = (
    #         actual
    #         .groupby("spend_change_status")
    #         .size()
    #         .sort_index()
    #     )

    #     spend_status_summary = pd.concat(
    #         [
    #             expected_spend_status.rename("expected"),
    #             actual_spend_status.rename("actual")
    #         ],
    #         axis=1
    #     ).fillna(0)

    #     print(spend_status_summary.to_string())

    #     if not spend_status_summary["expected"].equals(
    #         spend_status_summary["actual"]
    #     ):
    #         validation_failures.append(
    #             f"{months}-month spend status summary mismatch"
    #         )
    #         print("FAIL: Spend comparison status distributions differ.")
    #     else:
    #         print("PASS: Spend comparison status distributions match.")

    #     # --------------------------------------------------------
    #     # Sample customer results
    #     # --------------------------------------------------------

    #     print("\n--- SAMPLE CUSTOMER VALIDATION ---")

    #     sample_columns = [
    #         "user_id",
    #         "days_since_last_order",
    #         "average_order_gap",
    #         "total_orders",
    #         "recent_spend",
    #         "previous_spend",
    #         "spend_change_pct",
    #         "churn_status"
    #     ]

    #     print(
    #         expected[sample_columns]
    #         .sort_values("user_id")
    #         .head(10)
    #         .to_string(index=False)
    #     )

    # # ------------------------------------------------------------
    # # 7. Final validation result
    # # ------------------------------------------------------------

    # print("\n========== CHURN VALIDATION SUMMARY ==========")

    # if validation_failures:

    #     print("FAIL: Churn validation found mismatches.")

    #     for failure in validation_failures:
    #         print(f"- {failure}")

    #     raise ValueError(
    #         "Churn Gold validation failed. Review the mismatches above."
    #     )

    # else:

    #     print("PASS: All three Churn Gold lookback periods match.")
    #     print("All 60,522 customer-period records were validated.")
    #     print("Customer metrics, spend comparisons, and churn statuses match.")
    
    # print("\n========== CHURN VALIDATION COMPLETED ==========\n")


    # ============================================================
    # LOYALTY GOLD
    # ============================================================

    print("Starting Loyalty Gold transformation...")

    # Select the source columns used by the existing Streamlit logic
    loyalty_source = (
        gold_df
        .select(
            "user_id",
            "order_id",
            "revenue",
            "is_loyalty",
            "creation_time_utc"
        )
        .withColumn(
            "revenue",
            F.col("revenue").cast("double")
        )
    )

    # Match the existing Streamlit exclusions
    loyalty_source = loyalty_source.filter(
        F.col("user_id").isNotNull()
        & F.col("is_loyalty").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("revenue").isNotNull()
    )

    # ------------------------------------------------------------
    # Determine each customer's most recent loyalty status
    # ------------------------------------------------------------

    loyalty_window = (
        Window
        .partitionBy("user_id")
        .orderBy(
            F.col("creation_time_utc").desc_nulls_first()
        )
    )

    customer_loyalty_status = (
        loyalty_source
        .withColumn(
            "status_row",
            F.row_number().over(loyalty_window)
        )
        .filter(F.col("status_row") == 1)
        .select(
            "user_id",
            F.col("is_loyalty").alias("is_loyalty")
        )
    )

    # ------------------------------------------------------------
    # Aggregate customer-level lifetime metrics
    # ------------------------------------------------------------

    customer_loyalty_metrics = (
        loyalty_source
        .groupBy("user_id")
        .agg(
            F.sum("revenue").alias("lifetime_spend"),
            F.countDistinct("order_id").alias("total_orders")
        )
        .join(
            customer_loyalty_status,
            on="user_id",
            how="inner"
        )
    )

    # Assign readable loyalty group labels
    customer_loyalty_metrics = (
        customer_loyalty_metrics
        .withColumn(
            "loyalty_group",
            F.when(
                F.col("is_loyalty") == True,
                "Loyalty Members"
            ).otherwise("Non-Members")
        )
        .withColumn(
            "is_repeat_customer",
            F.col("total_orders") > 1
        )
    )

    # ------------------------------------------------------------
    # Write Loyalty Gold output
    # ------------------------------------------------------------

    loyalty_gold_path = stage_path("loyalty")

    loyalty_customer_count = customer_loyalty_metrics.count()

    stage_dataset(customer_loyalty_metrics, "loyalty", loyalty_customer_count)

    print(
        f"Loyalty Gold customer records prepared: "
        f"{loyalty_customer_count}"
    )

    print(
        "Loyalty Gold output successfully staged."
    )

    # ------------------------------------------------------------
    # Group-level validation summary
    # ------------------------------------------------------------

    loyalty_summary = (
        customer_loyalty_metrics
        .groupBy("loyalty_group")
        .agg(
            F.countDistinct("user_id").alias("total_customers"),
            F.avg("lifetime_spend").alias("avg_lifetime_spend"),
            F.avg("total_orders").alias("avg_orders_per_customer"),
            F.sum(
                F.col("is_repeat_customer").cast("int")
            ).alias("repeat_customers"),
            (
                F.avg(
                    F.col("is_repeat_customer").cast("double")
                ) * 100
            ).alias("repeat_customer_rate")
        )
        .orderBy("loyalty_group")
    )

    print("Loyalty Gold summary:")
    loyalty_summary.show(truncate=False)

    print("Loyalty Gold transformation completed.")


    # # ============================================================
    # # LOYALTY GOLD: PANDAS VS. SPARK VALIDATION (Uncomment to perform if job fails)
    # # ============================================================

    # print("Starting Loyalty Gold validation...")

    # # Recreate the original Streamlit source in Pandas
    # loyalty_validation_source = (
    #     gold_df
    #     .select(
    #         "user_id",
    #         "order_id",
    #         "revenue",
    #         "is_loyalty",
    #         "creation_time_utc"
    #     )
    #     .toPandas()
    # )

    # loyalty_validation_source["revenue"] = pd.to_numeric(
    #     loyalty_validation_source["revenue"],
    #     errors="coerce"
    # )

    # loyalty_validation_source["creation_time_utc"] = pd.to_datetime(
    #     loyalty_validation_source["creation_time_utc"],
    #     errors="coerce",
    #     utc=True
    # )

    # loyalty_validation_source = loyalty_validation_source.dropna(
    #     subset=["user_id", "is_loyalty", "order_id", "revenue"]
    # )

    # # Reproduce original chronological loyalty-status assignment
    # expected_loyalty_status = (
    #     loyalty_validation_source
    #     .sort_values("creation_time_utc")
    #     .groupby("user_id")["is_loyalty"]
    #     .last()
    #     .rename("is_loyalty")
    # )

    # # Reproduce original customer-level aggregation
    # expected_loyalty = (
    #     loyalty_validation_source
    #     .groupby("user_id")
    #     .agg(
    #         lifetime_spend=("revenue", "sum"),
    #         total_orders=("order_id", "nunique")
    #     )
    #     .join(expected_loyalty_status)
    #     .reset_index()
    # )

    # expected_loyalty["loyalty_group"] = (
    #     expected_loyalty["is_loyalty"]
    #     .map({
    #         True: "Loyalty Members",
    #         False: "Non-Members"
    #     })
    # )

    # expected_loyalty["is_repeat_customer"] = (
    #     expected_loyalty["total_orders"] > 1
    # )

    # # Read the actual Loyalty Gold output
    # actual_loyalty = (
    #     spark.read
    #     .parquet(loyalty_gold_path)
    #     .toPandas()
    # )

    # # Compare customer counts
    # print(
    #     f"Expected customer records: {len(expected_loyalty):,}"
    # )

    # print(
    #     f"Actual customer records: {len(actual_loyalty):,}"
    # )

    # assert len(expected_loyalty) == len(actual_loyalty), (
    #     "FAIL: Customer record counts do not match."
    # )

    # # Match customers one-to-one
    # comparison = expected_loyalty.merge(
    #     actual_loyalty,
    #     on="user_id",
    #     how="outer",
    #     suffixes=("_expected", "_actual"),
    #     indicator=True,
    #     validate="one_to_one"
    # )

    # assert (comparison["_merge"] == "both").all(), (
    #     "FAIL: Customer IDs do not match."
    # )

    # # Compare exact fields
    # exact_columns = [
    #     "total_orders",
    #     "is_loyalty",
    #     "loyalty_group",
    #     "is_repeat_customer"
    # ]

    # for column in exact_columns:

    #     expected = comparison[f"{column}_expected"]
    #     actual = comparison[f"{column}_actual"]

    #     mismatch_count = int(
    #         (expected != actual).sum()
    #     )

    #     print(
    #         f"{column} mismatches: {mismatch_count:,}"
    #     )

    #     assert mismatch_count == 0, (
    #         f"FAIL: {column} does not match."
    #     )

    # # Compare lifetime spend with floating-point tolerance
    # spend_matches = np.isclose(
    #     comparison["lifetime_spend_expected"],
    #     comparison["lifetime_spend_actual"],
    #     rtol=1e-9,
    #     atol=1e-6
    # )

    # spend_mismatches = int((~spend_matches).sum())

    # print(
    #     f"Lifetime spend mismatches: {spend_mismatches:,}"
    # )

    # assert spend_mismatches == 0, (
    #     "FAIL: Lifetime spend does not match."
    # )

    # # Compare group-level summaries
    # expected_summary = (
    #     expected_loyalty
    #     .groupby("loyalty_group")
    #     .agg(
    #         total_customers=("user_id", "nunique"),
    #         avg_lifetime_spend=("lifetime_spend", "mean"),
    #         avg_orders_per_customer=("total_orders", "mean"),
    #         repeat_customers=("is_repeat_customer", "sum"),
    #         repeat_customer_rate=("is_repeat_customer", "mean")
    #     )
    #     .reset_index()
    # )

    # expected_summary["repeat_customer_rate"] *= 100

    # actual_summary = (
    #     actual_loyalty
    #     .groupby("loyalty_group")
    #     .agg(
    #         total_customers=("user_id", "nunique"),
    #         avg_lifetime_spend=("lifetime_spend", "mean"),
    #         avg_orders_per_customer=("total_orders", "mean"),
    #         repeat_customers=("is_repeat_customer", "sum"),
    #         repeat_customer_rate=("is_repeat_customer", "mean")
    #     )
    #     .reset_index()
    # )

    # actual_summary["repeat_customer_rate"] *= 100

    # summary_comparison = expected_summary.merge(
    #     actual_summary,
    #     on="loyalty_group",
    #     suffixes=("_expected", "_actual"),
    #     validate="one_to_one"
    # )

    # summary_columns = [
    #     "total_customers",
    #     "avg_lifetime_spend",
    #     "avg_orders_per_customer",
    #     "repeat_customers",
    #     "repeat_customer_rate"
    # ]

    # for column in summary_columns:

    #     matches = np.isclose(
    #         summary_comparison[f"{column}_expected"],
    #         summary_comparison[f"{column}_actual"],
    #         rtol=1e-9,
    #         atol=1e-6
    #     )

    #     assert matches.all(), (
    #         f"FAIL: Group summary metric {column} does not match."
    #     )

    # print("Expected Loyalty Summary:")
    # print(expected_summary.to_string(index=False))

    # print("Actual Loyalty Summary:")
    # print(actual_summary.to_string(index=False))

    # print(
    #     "PASS: All Loyalty Gold customer-level metrics "
    #     "and group summaries match."
    # )


    # ============================================================
    # SALES TRENDS GOLD
    # ============================================================

    print("Starting Sales Trends Gold transformation...")

    # Ensure timestamps and calendar dates are interpreted in UTC
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # ------------------------------------------------------------
    # Prepare source data
    # ------------------------------------------------------------

    sales_source = (
        gold_df
        .select(
            "order_id",
            "restaurant_id",
            "item_category",
            "creation_time_utc",
            "revenue",
            "item_price",
            "item_quantity",
            "is_loyalty"
        )
        .withColumn(
            "revenue",
            F.col("revenue").cast("double")
        )
        .withColumn(
            "item_price",
            F.col("item_price").cast("double")
        )
        .withColumn(
            "item_quantity",
            F.col("item_quantity").cast("double")
        )
    )

    # Match the existing Streamlit exclusions
    sales_source = sales_source.filter(
        F.col("order_id").isNotNull()
        & F.col("creation_time_utc").isNotNull()
        & F.col("revenue").isNotNull()
        & F.col("is_loyalty").isin(True, False)
    )

    # ------------------------------------------------------------
    # Standardize dimension values
    # ------------------------------------------------------------

    sales_source = (
        sales_source
        .withColumn(
            "restaurant_id",
            F.coalesce(
                F.col("restaurant_id").cast("string"),
                F.lit("Unknown")
            )
        )
        .withColumn(
            "item_category",
            F.coalesce(
                F.col("item_category").cast("string"),
                F.lit("Unknown")
            )
        )
    )

    # ------------------------------------------------------------
    # Create UTC reporting dimensions
    # ------------------------------------------------------------

    sales_source = (
        sales_source
        .withColumn(
            "sales_date",
            F.to_date("creation_time_utc")
        )
        .withColumn(
            "hour",
            F.hour("creation_time_utc")
        )
        .withColumn(
            "time_of_day",
            F.when(F.col("hour") < 6, "Overnight")
            .when(F.col("hour") < 12, "Morning")
            .when(F.col("hour") < 18, "Afternoon")
            .otherwise("Evening")
        )
        .withColumn(
            "loyalty_group",
            F.when(
                F.col("is_loyalty") == True,
                "Loyalty Members"
            ).otherwise("Non-Members")
        )
    )

    # ------------------------------------------------------------
    # Identify anomalous line items
    # ------------------------------------------------------------

    sales_source = sales_source.withColumn(
        "is_anomaly",
        F.coalesce(
            (F.col("item_price") > 500)
            | (F.col("item_quantity") > 100),
            F.lit(False)
        )
    )

    # ------------------------------------------------------------
    # Aggregate to order and reporting-dimension grain
    # ------------------------------------------------------------

    sales_trends_gold = (
        sales_source
        .groupBy(
            "order_id",
            "sales_date",
            "restaurant_id",
            "item_category",
            "time_of_day",
            "loyalty_group"
        )
        .agg(
            F.sum("revenue").alias("total_revenue"),

            F.sum(
                F.when(
                    ~F.col("is_anomaly"),
                    F.col("revenue")
                ).otherwise(F.lit(0.0))
            ).alias("non_anomalous_revenue"),

            F.count("*").alias("total_line_items"),

            F.sum(
                F.col("is_anomaly").cast("int")
            ).alias("anomalous_line_items")
        )
    )

    # ------------------------------------------------------------
    # Write Sales Trends Gold output
    # ------------------------------------------------------------

    sales_trends_gold_path = stage_path("sales-trends")

    sales_trends_record_count = sales_trends_gold.count()

    stage_dataset(sales_trends_gold, "sales-trends", sales_trends_record_count)

    print(
        f"Sales Trends Gold records prepared: "
        f"{sales_trends_record_count}"
    )

    print(
        "Sales Trends Gold output successfully staged."
    )

    # ------------------------------------------------------------
    # Validation summaries
    # ------------------------------------------------------------

    sales_trends_summary = (
        sales_trends_gold
        .agg(
            F.sum("total_revenue").alias("total_revenue"),
            F.sum("non_anomalous_revenue").alias(
                "non_anomalous_revenue"
            ),
            F.sum("total_line_items").alias("total_line_items"),
            F.sum("anomalous_line_items").alias(
                "anomalous_line_items"
            ),
            F.countDistinct("order_id").alias("distinct_orders")
        )
    )

    print("Sales Trends Gold validation summary:")
    sales_trends_summary.show(truncate=False)

    print("Sales Trends Gold transformation completed.")


    # # ============================================================
    # # SALES TRENDS GOLD: PANDAS VS. SPARK VALIDATION (Uncomment to perform if job fails)
    # # ============================================================

    # print("Starting Sales Trends Gold validation...")

    # # Recreate the original Streamlit sales source
    # sales_validation_source = (
    #     gold_df
    #     .select(
    #         "user_id",
    #         "order_id",
    #         "restaurant_id",
    #         "item_category",
    #         "creation_time_utc",
    #         "revenue",
    #         "item_price",
    #         "item_quantity",
    #         "is_loyalty"
    #     )
    #     .toPandas()
    # )

    # # Match the original Pandas conversions
    # for col in ["revenue", "item_price", "item_quantity"]:
    #     sales_validation_source[col] = pd.to_numeric(
    #         sales_validation_source[col],
    #         errors="coerce"
    #     )

    # sales_validation_source["creation_time_utc"] = pd.to_datetime(
    #     sales_validation_source["creation_time_utc"],
    #     errors="coerce",
    #     utc=True
    # )

    # # Match the original Streamlit exclusions
    # sales_validation_source = sales_validation_source.dropna(
    #     subset=["order_id", "creation_time_utc", "revenue"]
    # )

    # # Match the original loyalty filter with both groups selected
    # sales_validation_source["loyalty_group"] = (
    #     sales_validation_source["is_loyalty"]
    #     .map({
    #         True: "Loyalty Members",
    #         False: "Non-Members"
    #     })
    # )

    # sales_validation_source = sales_validation_source[
    #     sales_validation_source["loyalty_group"].isin(
    #         ["Loyalty Members", "Non-Members"]
    #     )
    # ].copy()

    # # Reproduce the anomaly definition
    # sales_validation_source["is_anomaly"] = (
    #     (sales_validation_source["item_price"] > 500)
    #     | (sales_validation_source["item_quantity"] > 100)
    # )

    # # Calculate expected source metrics
    # expected_total_revenue = (
    #     sales_validation_source["revenue"].sum()
    # )

    # expected_non_anomalous_revenue = (
    #     sales_validation_source.loc[
    #         ~sales_validation_source["is_anomaly"],
    #         "revenue"
    #     ].sum()
    # )

    # expected_line_items = len(sales_validation_source)

    # expected_anomalies = int(
    #     sales_validation_source["is_anomaly"].sum()
    # )

    # expected_distinct_orders = (
    #     sales_validation_source["order_id"].nunique()
    # )

    # # Calculate actual Gold metrics
    # actual_sales_metrics = (
    #     spark.read
    #     .parquet(sales_trends_gold_path)
    #     .agg(
    #         F.sum("total_revenue").alias("total_revenue"),
    #         F.sum("non_anomalous_revenue").alias(
    #             "non_anomalous_revenue"
    #         ),
    #         F.sum("total_line_items").alias("total_line_items"),
    #         F.sum("anomalous_line_items").alias(
    #             "anomalous_line_items"
    #         ),
    #         F.countDistinct("order_id").alias("distinct_orders")
    #     )
    #     .first()
    # )

    # actual_total_revenue = actual_sales_metrics["total_revenue"]
    # actual_non_anomalous_revenue = (
    #     actual_sales_metrics["non_anomalous_revenue"]
    # )
    # actual_line_items = actual_sales_metrics["total_line_items"]
    # actual_anomalies = actual_sales_metrics["anomalous_line_items"]
    # actual_distinct_orders = actual_sales_metrics["distinct_orders"]

    # # Display expected vs. actual
    # print("\nExpected Pandas Metrics:")
    # print(f"Total revenue: {expected_total_revenue:,.6f}")
    # print(
    #     f"Non-anomalous revenue: "
    #     f"{expected_non_anomalous_revenue:,.6f}"
    # )
    # print(f"Line items: {expected_line_items:,}")
    # print(f"Anomalies: {expected_anomalies:,}")
    # print(f"Distinct orders: {expected_distinct_orders:,}")

    # print("\nActual Spark Metrics:")
    # print(f"Total revenue: {actual_total_revenue:,.6f}")
    # print(
    #     f"Non-anomalous revenue: "
    #     f"{actual_non_anomalous_revenue:,.6f}"
    # )
    # print(f"Line items: {actual_line_items:,}")
    # print(f"Anomalies: {actual_anomalies:,}")
    # print(f"Distinct orders: {actual_distinct_orders:,}")

    # # Validate record counts and distinct orders
    # assert expected_line_items == actual_line_items, (
    #     "FAIL: Sales line-item counts do not match."
    # )

    # assert expected_anomalies == actual_anomalies, (
    #     "FAIL: Anomaly counts do not match."
    # )

    # assert expected_distinct_orders == actual_distinct_orders, (
    #     "FAIL: Distinct order counts do not match."
    # )

    # # Validate revenue calculations
    # assert np.isclose(
    #     expected_total_revenue,
    #     actual_total_revenue,
    #     rtol=1e-9,
    #     atol=1e-6
    # ), "FAIL: Total revenue does not match."

    # assert np.isclose(
    #     expected_non_anomalous_revenue,
    #     actual_non_anomalous_revenue,
    #     rtol=1e-9,
    #     atol=1e-6
    # ), "FAIL: Non-anomalous revenue does not match."

    # # ------------------------------------------------------------
    # # Investigate revenue associated with missing user IDs
    # # ------------------------------------------------------------

    # missing_user_revenue = (
    #     sales_validation_source.loc[
    #         sales_validation_source["user_id"].isna(),
    #         "revenue"
    #     ].sum()
    # )

    # identified_customer_revenue = (
    #     sales_validation_source.loc[
    #         sales_validation_source["user_id"].notna(),
    #         "revenue"
    #     ].sum()
    # )

    # print("\nRevenue by Customer Attribution:")
    # print(f"Missing user ID revenue: ${missing_user_revenue:,.2f}")
    # print(
    #     f"Identified customer revenue: "
    #     f"${identified_customer_revenue:,.2f}"
    # )
    # print(
    #     f"Combined revenue: "
    #     f"${missing_user_revenue + identified_customer_revenue:,.2f}"
    # )

    # print(
    #     "\nPASS: Sales Trends Gold matches the original "
    #     "Streamlit source calculations."
    # )


    # ============================================================
    # RESTAURANT PERFORMANCE GOLD
    # ============================================================

    print("Starting Restaurant Performance Gold transformation...")

    # Ensure consistent UTC date handling
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # ------------------------------------------------------------
    # Prepare restaurant performance source
    # ------------------------------------------------------------

    restaurant_source = (
        gold_df
        .select(
            "restaurant_id",
            "order_id",
            "creation_time_utc",
            "revenue"
        )
        .withColumn(
            "revenue",
            F.col("revenue").cast("double")
        )
        .filter(
            F.col("order_id").isNotNull()
            & F.col("creation_time_utc").isNotNull()
            & F.col("revenue").isNotNull()
        )
        .withColumn(
            "restaurant_id",
            F.coalesce(
                F.col("restaurant_id").cast("string"),
                F.lit("Unknown")
            )
        )
    )

    # ------------------------------------------------------------
    # Aggregate to restaurant/order grain
    # ------------------------------------------------------------

    restaurant_orders = (
        restaurant_source
        .groupBy(
            "restaurant_id",
            "order_id"
        )
        .agg(
            F.sum("revenue").alias("order_revenue"),
            F.min("creation_time_utc").alias("order_timestamp")
        )
        .withColumn(
            "order_date",
            F.to_date("order_timestamp")
        )
        .withColumn(
            "order_week",
            F.to_date(F.date_trunc("week", "order_timestamp"))
        )
        .withColumn(
            "order_month",
            F.to_date(F.date_trunc("month", "order_timestamp"))
        )
    )

    # ------------------------------------------------------------
    # Calculate lifetime restaurant metrics
    # ------------------------------------------------------------

    restaurant_lifetime = (
        restaurant_orders
        .groupBy("restaurant_id")
        .agg(
            F.sum("order_revenue").alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders")
        )
        .withColumn(
            "average_order_value",
            F.when(
                F.col("total_orders") > 0,
                F.col("total_revenue") / F.col("total_orders")
            ).otherwise(F.lit(0.0))
        )
    )

    # ------------------------------------------------------------
    # Calculate average orders per active day
    # ------------------------------------------------------------

    restaurant_daily_orders = (
        restaurant_orders
        .groupBy(
            "restaurant_id",
            "order_date"
        )
        .agg(
            F.countDistinct("order_id").alias("daily_orders")
        )
    )

    restaurant_daily_average = (
        restaurant_daily_orders
        .groupBy("restaurant_id")
        .agg(
            F.avg("daily_orders").alias("average_orders_per_day")
        )
    )

    # ------------------------------------------------------------
    # Calculate average orders per active week
    # ------------------------------------------------------------

    restaurant_weekly_orders = (
        restaurant_orders
        .groupBy(
            "restaurant_id",
            "order_week"
        )
        .agg(
            F.countDistinct("order_id").alias("weekly_orders")
        )
    )

    restaurant_weekly_average = (
        restaurant_weekly_orders
        .groupBy("restaurant_id")
        .agg(
            F.avg("weekly_orders").alias("average_orders_per_week")
        )
    )

    # ------------------------------------------------------------
    # Calculate average orders per active month
    # ------------------------------------------------------------

    restaurant_monthly_orders = (
        restaurant_orders
        .groupBy(
            "restaurant_id",
            "order_month"
        )
        .agg(
            F.countDistinct("order_id").alias("monthly_orders")
        )
    )

    restaurant_monthly_average = (
        restaurant_monthly_orders
        .groupBy("restaurant_id")
        .agg(
            F.avg("monthly_orders").alias("average_orders_per_month")
        )
    )

    # ------------------------------------------------------------
    # Combine restaurant performance metrics
    # ------------------------------------------------------------

    restaurant_performance_gold = (
        restaurant_lifetime
        .join(
            restaurant_daily_average,
            on="restaurant_id",
            how="left"
        )
        .join(
            restaurant_weekly_average,
            on="restaurant_id",
            how="left"
        )
        .join(
            restaurant_monthly_average,
            on="restaurant_id",
            how="left"
        )
        .select(
            "restaurant_id",
            "total_revenue",
            "total_orders",
            "average_order_value",
            "average_orders_per_day",
            "average_orders_per_week",
            "average_orders_per_month"
        )
    )

    # ------------------------------------------------------------
    # Write Restaurant Performance Gold
    # ------------------------------------------------------------

    restaurant_performance_path = stage_path("restaurant-performance")

    restaurant_count = restaurant_performance_gold.count()

    stage_dataset(restaurant_performance_gold, "restaurant-performance", restaurant_count)

    print(
        f"Restaurant Performance records prepared: "
        f"{restaurant_count}"
    )

    print("Restaurant Performance Gold summary:")

    restaurant_performance_gold.orderBy(
        F.col("total_revenue").desc()
    ).show(20, truncate=False)

    # ------------------------------------------------------------
    # Validate overall revenue and order totals
    # ------------------------------------------------------------

    restaurant_performance_validation = (
        restaurant_performance_gold
        .agg(
            F.sum("total_revenue").alias("total_revenue"),
            F.sum("total_orders").alias("total_orders"),
            F.avg("average_order_value").alias(
                "unweighted_average_restaurant_aov"
            )
        )
    )

    print("Restaurant Performance validation:")
    restaurant_performance_validation.show(truncate=False)

    print("Restaurant Performance Gold transformation completed.")


    # ============================================================
    # RESTAURANT ANOMALY SUMMARY GOLD
    # ============================================================

    print("Starting Restaurant Anomaly Summary transformation...")

    # ------------------------------------------------------------
    # Prepare original line-item source
    # ------------------------------------------------------------

    restaurant_anomaly_source = (
        gold_df
        .select(
            "restaurant_id",
            "item_price",
            "item_quantity",
            "user_id"
        )
        .withColumn(
            "item_price",
            F.col("item_price").cast("double")
        )
        .withColumn(
            "item_quantity",
            F.col("item_quantity").cast("double")
        )
        .withColumn(
            "restaurant_id",
            F.coalesce(
                F.col("restaurant_id").cast("string"),
                F.lit("Unknown")
            )
        )
    )

    # ------------------------------------------------------------
    # Identify anomaly conditions
    # ------------------------------------------------------------

    restaurant_anomaly_source = (
        restaurant_anomaly_source
        .withColumn(
            "high_price_flag",
            F.coalesce(
                F.col("item_price") > 500,
                F.lit(False)
            )
        )
        .withColumn(
            "high_quantity_flag",
            F.coalesce(
                F.col("item_quantity") > 100,
                F.lit(False)
            )
        )
        .withColumn(
            "missing_user_flag",
            F.col("user_id").isNull()
        )
        .withColumn(
            "flagged_record",
            F.col("high_price_flag")
            | F.col("high_quantity_flag")
        )
    )

    # ------------------------------------------------------------
    # Aggregate anomaly metrics by restaurant
    # ------------------------------------------------------------

    restaurant_anomaly_summary = (
        restaurant_anomaly_source
        .groupBy("restaurant_id")
        .agg(
            F.count("*").alias("total_records"),

            F.sum(
                F.col("flagged_record").cast("int")
            ).alias("flagged_records"),

            F.sum(
                F.col("high_price_flag").cast("int")
            ).alias("high_price_records"),

            F.sum(
                F.col("high_quantity_flag").cast("int")
            ).alias("high_quantity_records"),

            F.sum(
                F.col("missing_user_flag").cast("int")
            ).alias("missing_user_records")
        )
        .withColumn(
            "flagged_percentage",
            (
                F.col("flagged_records")
                / F.col("total_records")
            ) * 100
        )
        .filter(
            F.col("flagged_records") > 0
        )
        .orderBy(
            F.col("flagged_percentage").desc()
        )
    )

    # ------------------------------------------------------------
    # Write Restaurant Anomaly Summary
    # ------------------------------------------------------------

    restaurant_anomaly_path = stage_path("restaurant-anomaly-summary")

    restaurant_anomaly_count = restaurant_anomaly_summary.count()

    stage_dataset(restaurant_anomaly_summary, "restaurant-anomaly-summary", restaurant_anomaly_count)

    print(
        f"Restaurant Anomaly Summary records prepared: "
        f"{restaurant_anomaly_count}"
    )

    print("Restaurant Anomaly Summary:")
    restaurant_anomaly_summary.show(truncate=False)

    print("Restaurant Anomaly Summary transformation completed.")


    # # ============================================================
    # # RESTAURANT PERFORMANCE: PANDAS VS. SPARK VALIDATION (Uncomment to perform if job fails)
    # # ============================================================

    # print("Starting Restaurant Performance validation...")

    # # Recreate the original restaurant source in Pandas
    # restaurant_validation_source = (
    #     gold_df
    #     .select(
    #         "restaurant_id",
    #         "order_id",
    #         "creation_time_utc",
    #         "revenue"
    #     )
    #     .toPandas()
    # )

    # restaurant_validation_source["revenue"] = pd.to_numeric(
    #     restaurant_validation_source["revenue"],
    #     errors="coerce"
    # )

    # restaurant_validation_source["creation_time_utc"] = pd.to_datetime(
    #     restaurant_validation_source["creation_time_utc"],
    #     errors="coerce",
    #     utc=True
    # )

    # restaurant_validation_source = (
    #     restaurant_validation_source
    #     .dropna(
    #         subset=[
    #             "order_id",
    #             "creation_time_utc",
    #             "revenue"
    #         ]
    #     )
    # )

    # restaurant_validation_source["restaurant_id"] = (
    #     restaurant_validation_source["restaurant_id"]
    #     .fillna("Unknown")
    #     .astype(str)
    # )

    # # Aggregate to restaurant/order grain
    # expected_restaurant_orders = (
    #     restaurant_validation_source
    #     .groupby(
    #         ["restaurant_id", "order_id"],
    #         as_index=False
    #     )
    #     .agg(
    #         order_revenue=("revenue", "sum"),
    #         order_timestamp=("creation_time_utc", "min")
    #     )
    # )

    # # Create daily, weekly, and monthly periods
    # expected_restaurant_orders["order_date"] = (
    #     expected_restaurant_orders["order_timestamp"]
    #     .dt.floor("D")
    # )

    # expected_restaurant_orders["order_week"] = (
    #     expected_restaurant_orders["order_timestamp"]
    #     .dt.to_period("W-SUN")
    #     .dt.start_time
    # )

    # expected_restaurant_orders["order_month"] = (
    #     expected_restaurant_orders["order_timestamp"]
    #     .dt.to_period("M")
    #     .dt.start_time
    # )

    # # Lifetime metrics
    # expected_restaurant_lifetime = (
    #     expected_restaurant_orders
    #     .groupby("restaurant_id")
    #     .agg(
    #         total_revenue=("order_revenue", "sum"),
    #         total_orders=("order_id", "nunique")
    #     )
    # )

    # expected_restaurant_lifetime["average_order_value"] = (
    #     expected_restaurant_lifetime["total_revenue"]
    #     / expected_restaurant_lifetime["total_orders"]
    # )

    # # Average orders per active day
    # expected_daily_orders = (
    #     expected_restaurant_orders
    #     .groupby(
    #         ["restaurant_id", "order_date"]
    #     )
    #     .agg(
    #         daily_orders=("order_id", "nunique")
    #     )
    # )

    # expected_daily_average = (
    #     expected_daily_orders
    #     .groupby("restaurant_id")
    #     .agg(
    #         average_orders_per_day=("daily_orders", "mean")
    #     )
    # )

    # # Average orders per active week
    # expected_weekly_orders = (
    #     expected_restaurant_orders
    #     .groupby(
    #         ["restaurant_id", "order_week"]
    #     )
    #     .agg(
    #         weekly_orders=("order_id", "nunique")
    #     )
    # )

    # expected_weekly_average = (
    #     expected_weekly_orders
    #     .groupby("restaurant_id")
    #     .agg(
    #         average_orders_per_week=("weekly_orders", "mean")
    #     )
    # )

    # # Average orders per active month
    # expected_monthly_orders = (
    #     expected_restaurant_orders
    #     .groupby(
    #         ["restaurant_id", "order_month"]
    #     )
    #     .agg(
    #         monthly_orders=("order_id", "nunique")
    #     )
    # )

    # expected_monthly_average = (
    #     expected_monthly_orders
    #     .groupby("restaurant_id")
    #     .agg(
    #         average_orders_per_month=("monthly_orders", "mean")
    #     )
    # )

    # # Combine expected metrics
    # expected_restaurant_performance = (
    #     expected_restaurant_lifetime
    #     .join(expected_daily_average)
    #     .join(expected_weekly_average)
    #     .join(expected_monthly_average)
    #     .reset_index()
    # )

    # # Read actual Spark output
    # actual_restaurant_performance = (
    #     spark.read
    #     .parquet(restaurant_performance_path)
    #     .toPandas()
    # )

    # # Compare customer-independent restaurant populations
    # print(
    #     f"Expected restaurants: "
    #     f"{len(expected_restaurant_performance):,}"
    # )

    # print(
    #     f"Actual restaurants: "
    #     f"{len(actual_restaurant_performance):,}"
    # )

    # assert (
    #     len(expected_restaurant_performance)
    #     == len(actual_restaurant_performance)
    # ), "FAIL: Restaurant counts do not match."

    # # Match restaurants one-to-one
    # restaurant_comparison = (
    #     expected_restaurant_performance
    #     .merge(
    #         actual_restaurant_performance,
    #         on="restaurant_id",
    #         how="outer",
    #         suffixes=("_expected", "_actual"),
    #         indicator=True,
    #         validate="one_to_one"
    #     )
    # )

    # assert (
    #     restaurant_comparison["_merge"] == "both"
    # ).all(), "FAIL: Restaurant IDs do not match."

    # # Compare exact order counts
    # assert (
    #     restaurant_comparison["total_orders_expected"]
    #     == restaurant_comparison["total_orders_actual"]
    # ).all(), "FAIL: Total orders do not match."

    # print("Total order mismatches: 0")

    # # Compare numeric metrics
    # restaurant_numeric_columns = [
    #     "total_revenue",
    #     "average_order_value",
    #     "average_orders_per_day",
    #     "average_orders_per_week",
    #     "average_orders_per_month"
    # ]

    # for column in restaurant_numeric_columns:

    #     matches = np.isclose(
    #         restaurant_comparison[f"{column}_expected"],
    #         restaurant_comparison[f"{column}_actual"],
    #         rtol=1e-9,
    #         atol=1e-6
    #     )

    #     mismatch_count = int((~matches).sum())

    #     print(
    #         f"{column} mismatches: {mismatch_count:,}"
    #     )

    #     assert mismatch_count == 0, (
    #         f"FAIL: {column} does not match."
    #     )

    # print(
    #     "PASS: All Restaurant Performance metrics "
    #     "match the Pandas calculations."
    # )


    # # ============================================================
    # # RESTAURANT ANOMALY SUMMARY: PANDAS VS. SPARK VALIDATION (Uncomment to perform if job fails)
    # # ============================================================

    # print("Starting Restaurant Anomaly Summary validation...")

    # # Recreate original line-item source
    # anomaly_validation_source = (
    #     gold_df
    #     .select(
    #         "restaurant_id",
    #         "item_price",
    #         "item_quantity",
    #         "user_id"
    #     )
    #     .toPandas()
    # )

    # anomaly_validation_source["item_price"] = pd.to_numeric(
    #     anomaly_validation_source["item_price"],
    #     errors="coerce"
    # )

    # anomaly_validation_source["item_quantity"] = pd.to_numeric(
    #     anomaly_validation_source["item_quantity"],
    #     errors="coerce"
    # )

    # anomaly_validation_source["restaurant_id"] = (
    #     anomaly_validation_source["restaurant_id"]
    #     .fillna("Unknown")
    #     .astype(str)
    # )

    # # Reproduce original anomaly definitions
    # anomaly_validation_source["high_price_flag"] = (
    #     anomaly_validation_source["item_price"] > 500
    # )

    # anomaly_validation_source["high_quantity_flag"] = (
    #     anomaly_validation_source["item_quantity"] > 100
    # )

    # anomaly_validation_source["missing_user_flag"] = (
    #     anomaly_validation_source["user_id"].isna()
    # )

    # anomaly_validation_source["flagged_record"] = (
    #     anomaly_validation_source["high_price_flag"]
    #     | anomaly_validation_source["high_quantity_flag"]
    # )

    # # Aggregate expected anomaly metrics
    # expected_anomaly_summary = (
    #     anomaly_validation_source
    #     .groupby("restaurant_id")
    #     .agg(
    #         total_records=("restaurant_id", "size"),
    #         flagged_records=("flagged_record", "sum"),
    #         high_price_records=("high_price_flag", "sum"),
    #         high_quantity_records=("high_quantity_flag", "sum"),
    #         missing_user_records=("missing_user_flag", "sum")
    #     )
    #     .reset_index()
    # )

    # expected_anomaly_summary["flagged_percentage"] = (
    #     expected_anomaly_summary["flagged_records"]
    #     / expected_anomaly_summary["total_records"]
    # ) * 100

    # # Retain restaurants with flagged records only
    # expected_anomaly_summary = (
    #     expected_anomaly_summary[
    #         expected_anomaly_summary["flagged_records"] > 0
    #     ]
    #     .sort_values(
    #         "flagged_percentage",
    #         ascending=False
    #     )
    #     .reset_index(drop=True)
    # )

    # # Read actual Spark output
    # actual_anomaly_summary = (
    #     spark.read
    #     .parquet(restaurant_anomaly_path)
    #     .toPandas()
    # )

    # print(
    #     f"Expected flagged restaurants: "
    #     f"{len(expected_anomaly_summary):,}"
    # )

    # print(
    #     f"Actual flagged restaurants: "
    #     f"{len(actual_anomaly_summary):,}"
    # )

    # assert (
    #     len(expected_anomaly_summary)
    #     == len(actual_anomaly_summary)
    # ), "FAIL: Flagged restaurant counts do not match."

    # # Match restaurants one-to-one
    # anomaly_comparison = (
    #     expected_anomaly_summary
    #     .merge(
    #         actual_anomaly_summary,
    #         on="restaurant_id",
    #         how="outer",
    #         suffixes=("_expected", "_actual"),
    #         indicator=True,
    #         validate="one_to_one"
    #     )
    # )

    # assert (
    #     anomaly_comparison["_merge"] == "both"
    # ).all(), "FAIL: Anomaly restaurant IDs do not match."

    # # Compare exact counts
    # anomaly_count_columns = [
    #     "total_records",
    #     "flagged_records",
    #     "high_price_records",
    #     "high_quantity_records",
    #     "missing_user_records"
    # ]

    # for column in anomaly_count_columns:

    #     mismatches = (
    #         anomaly_comparison[f"{column}_expected"]
    #         != anomaly_comparison[f"{column}_actual"]
    #     )

    #     mismatch_count = int(mismatches.sum())

    #     print(
    #         f"{column} mismatches: {mismatch_count:,}"
    #     )

    #     assert mismatch_count == 0, (
    #         f"FAIL: {column} does not match."
    #     )

    # # Compare flagged percentages
    # percentage_matches = np.isclose(
    #     anomaly_comparison["flagged_percentage_expected"],
    #     anomaly_comparison["flagged_percentage_actual"],
    #     rtol=1e-9,
    #     atol=1e-6
    # )

    # percentage_mismatches = int(
    #     (~percentage_matches).sum()
    # )

    # print(
    #     f"Flagged percentage mismatches: "
    #     f"{percentage_mismatches:,}"
    # )

    # assert percentage_mismatches == 0, (
    #     "FAIL: Flagged percentages do not match."
    # )

    # print("Expected Anomaly Summary:")
    # print(expected_anomaly_summary.to_string(index=False))

    # print("Actual Anomaly Summary:")
    # print(actual_anomaly_summary.to_string(index=False))

    # print(
    #     "PASS: All Restaurant Anomaly Summary metrics "
    #     "match the Pandas calculations."
    # )

    # print(
    #     "PASS: Both Restaurant Performance Gold datasets "
    #     "have been validated."
    # )

    finish(publish_gold_release())