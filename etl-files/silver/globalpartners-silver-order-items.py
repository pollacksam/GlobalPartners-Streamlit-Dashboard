import sys
import json
from uuid import uuid4
from datetime import datetime, timezone
import boto3
import re
from botocore.exceptions import ClientError
from awsglue.transforms import *
from awsglue import DynamicFrame
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.sql import functions as F

optional_names = ["WORKFLOW_NAME", "WORKFLOW_RUN_ID", "LOGICAL_WORKFLOW_ID"]
optional_names += ['RECOVERY_MODE', 'ORIGINAL_WORKFLOW_NAME', 'ORIGINAL_WORKFLOW_RUN_ID', 'RECOVERY_ATTEMPT', 'RECOVERY_REQUEST_ID', 'RECOVERY_AUTHORIZATION_PATH']
args = getResolvedOptions(sys.argv, ["JOB_NAME"] + [
    name for name in optional_names
    if any(a == f"--{name}" or a.startswith(f"--{name}=") for a in sys.argv)
])
job_run_id = args['JOB_RUN_ID']
execution_id = f"{job_run_id}-{uuid4().hex}"
print(f"Silver execution ID: {execution_id}")
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# S3 locations used by this job
BUCKET = "globalpartners-project-sampollack"
BRONZE_DATASET = "order_items"
BRONZE_MANIFEST_KEY = "bronze/current.json"
STAGING_PREFIX = f"staging/silver/order-items/{job_run_id}/{execution_id}/"
REJECTED_PREFIX = (
    f"recovery/rejected-records/globalpartners-silver-order-items/{job_run_id}/{execution_id}/"
)
PUBLISHED_PREFIX = f"silver-versions/order-items/{execution_id}/"
MANIFEST_KEY = "silver/order-items/current.json"

s3 = boto3.client("s3")


def s3_uri(prefix):
    return f"s3://{BUCKET}/{prefix}"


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
silver_key = metadata_root + "silver-order-items-release.json"
print(f"Logical workflow ID: {logical_id}")
print(f"Bronze assignment: {s3_uri(bronze_key)}")
print(f"Silver assignment: {s3_uri(silver_key)}")


def validate_assignment(a, job_name, root):
    if (a.get("metadata_schema_version") != 1 or
        a.get("logical_workflow_id") != logical_id or
        a.get("job_name") != job_name or
        a.get("workflow_name") != workflow_name):
        raise ValueError("Invalid assignment identity")
    eid, rid = a["execution_id"], a["job_run_id"]
    validate_execution(eid, rid)
    key = f"{root}{eid}/release.json"
    if a["release_manifest_path"] != s3_uri(key):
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
            "release_manifest_path": s3_uri(root + r["execution_id"] + "/release.json"),
            "registered_at_utc": now()}


def read_bronze_manifest():
    a = read_json(bronze_key, missing_ok=True)
    if a is None:
        if requires_assignment:
            raise ValueError("Missing pinned Bronze assignment; refusing current fallback")
        # A fresh standalone Silver run may pin the latest validated release.
        r = read_json(BRONZE_MANIFEST_KEY)
        validate_execution(r["execution_id"], r["job_run_id"])
        if r["job_name"] != "globalpartners-rds-extraction":
            raise ValueError("Invalid Bronze current producer")
        if read_json(f"bronze-versions/{r['execution_id']}/release.json") != r:
            raise ValueError("Bronze current does not match immutable release")
        a = conditional_register(bronze_key, make_assignment(r, "bronze-versions/"))
    r = validate_assignment(a, "globalpartners-rds-extraction", "bronze-versions/")
    if set(r["datasets"]) != {"date_dim", "order_items", "order_item_options"}:
        raise ValueError("Incomplete Bronze release")
    for name, d in r["datasets"].items():
        if (d["dataset_path"] != s3_uri(f"bronze-versions/{r['execution_id']}/{name}/") or
            any(d[k] != r[k] for k in ("execution_id", "job_run_id", "job_name")) or
            d["dataset"] != f"bronze-{name}" or
            type(d["record_count"]) is not int or d["record_count"] <= 0 or
            d["rejected_record_count"] != 0):
            raise ValueError(f"Invalid Bronze dataset: {name}")
    source = r["datasets"][BRONZE_DATASET]
    print(f"Pinned Bronze release: {r['execution_id']}")
    print(f"Bronze input path: {source['dataset_path']}")
    print(f"Expected Bronze records: {source['record_count']}")
    return source


def parquet_count(path):
    prefix = path.removeprefix(f"s3://{BUCKET}/")
    files = [s3_uri(o["Key"]) for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=prefix) for o in page.get("Contents", [])
        if o["Key"].endswith(".parquet")]
    if not files:
        raise ValueError(f"No Parquet files: {path}")
    return spark.read.parquet(*files).count()


def validate_silver(a, bronze_input):
    r = validate_assignment(a, args["JOB_NAME"], "silver-versions/order-items/")
    eid, rid = r["execution_id"], r["job_run_id"]
    expected_path = s3_uri(f"silver-versions/order-items/{eid}/")
    rejected = r["rejected_record_count"]
    count = r["record_count"]
    if (r["dataset"] != "silver-order-items" or r["dataset_path"] != expected_path or
        r["bronze_input"] != bronze_input or type(count) is not int or count <= 0 or
        type(rejected) is not int or rejected < 0 or
        count + rejected != bronze_input["record_count"]):
        raise ValueError("Invalid assigned Silver release or lineage")
    expected_rejected = (s3_uri(f"recovery/rejected-records/{args['JOB_NAME']}/{rid}/{eid}/")
                         if rejected else None)
    if r["rejected_records_path"] != expected_rejected:
        raise ValueError("Invalid rejected records path")
    if parquet_count(expected_path) != count:
        raise ValueError("Assigned Silver count mismatch")
    if rejected and parquet_count(expected_rejected) != rejected:
        raise ValueError("Assigned rejected count mismatch")
    return r


def publish_current(r):
    for _ in range(5):
        try:
            obj = s3.get_object(Bucket=BUCKET, Key=MANIFEST_KEY)
            current = json.loads(obj["Body"].read())
            if current["execution_id"] == r["execution_id"]:
                return
            # Order by upstream release first, then Silver publication time.
            def rank(m):
                return (datetime.fromisoformat(m["bronze_input"]["published_at_utc"]),
                        datetime.fromisoformat(m["published_at_utc"]))
            if rank(current) >= rank(r):
                print("Newer Silver current release retained.")
                return
            condition = {"IfMatch": obj["ETag"]}
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                raise
            condition = {"IfNoneMatch": "*"}
        try:
            s3.put_object(Bucket=BUCKET, Key=MANIFEST_KEY,
                          Body=json.dumps(r, indent=2).encode("utf-8"),
                          ContentType="application/json", **condition)
            return
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in (
                "PreconditionFailed", "412", "ConditionalRequestConflict", "409"
            ):
                raise
    raise RuntimeError("Silver current pointer update conflict")


def copy_prefix(source_prefix, destination_prefix):
    """Copy staged Parquet objects into an immutable published version."""
    paginator = s3.get_paginator("list_objects_v2")
    copied_count = 0

    for page in paginator.paginate(Bucket=BUCKET, Prefix=source_prefix):
        for obj in page.get("Contents", []):
            source_key = obj["Key"]

            # Only publish actual Parquet data files, not Spark markers or temp files.
            if not source_key.endswith(".parquet"):
                continue

            relative_key = source_key[len(source_prefix):]
            destination_key = destination_prefix + relative_key

            s3.copy(
                {"Bucket": BUCKET, "Key": source_key},
                BUCKET,
                destination_key
            )
            copied_count += 1

    if copied_count == 0:
        raise Exception(
            f"No Parquet files found in staging prefix: {source_prefix}"
        )

    return copied_count


def delete_prefix(prefix):
    """Delete a completed run's temporary staging objects in batches."""
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        objects = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]

        for start in range(0, len(objects), 1000):
            s3.delete_objects(
                Bucket=BUCKET,
                Delete={"Objects": objects[start:start + 1000]}
            )

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Read and pin the published Bronze input for this execution.
bronze_input = read_bronze_manifest()

assignment = read_json(silver_key, missing_ok=True)
if assignment is not None:
    manifest = validate_silver(assignment, bronze_input)
    print(f"Reusing assigned Silver release: {manifest['execution_id']}")
else:
    # Read Bronze data from S3
    AmazonS3_node1796846279088 = glueContext.create_dynamic_frame.from_options(
        format_options={},
        connection_type="s3",
        format="parquet",
        connection_options={
            "paths": [bronze_input["dataset_path"]],
            "recurse": True
        },
        transformation_ctx="AmazonS3_node1796846279088"
    )

    # Check Bronze record count
    bronze_count = AmazonS3_node1796846279088.count()

    print("========== BRONZE SOURCE CHECK ==========")
    print(f"Bronze records: {bronze_count}")
    if bronze_count != int(bronze_input["record_count"]):
        raise ValueError(
            f"Bronze manifest count mismatch: expected "
            f"{bronze_input['record_count']}, found {bronze_count}"
        )
    print(f"Bronze manifest count validated: {bronze_count}")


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
    if mapped_count != bronze_count:
        raise ValueError(
            f"Schema mapping count mismatch: {bronze_count} != {mapped_count}"
        )

    
    # Convert DynamicFrame to Spark DataFrame
    order_items_df = ChangeSchema_node1796846731386.toDF()

    # Preserve records that fail the required ITEM_CATEGORY rule.
    # These are rejected records, not statistical anomalies.
    rejected_df = (
        order_items_df
        .filter(F.col("item_category").isNull())
        .withColumn(
            "rejection_reason",
            F.lit("ITEM_CATEGORY is null")
        )
        .withColumn("job_run_id", F.lit(job_run_id))
        .withColumn("execution_id", F.lit(execution_id))
    )

    null_category_count = rejected_df.count()

    print(f"Records rejected due to null ITEM_CATEGORY: {null_category_count}")

    if null_category_count > 0:
        rejected_df.write \
            .mode("overwrite") \
            .format("parquet") \
            .option("compression", "snappy") \
            .save(s3_uri(REJECTED_PREFIX))

    # Continue Silver processing with records that meet the required rule.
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

    # Write cleaned data to this job run's isolated staging prefix.
    # A failed run leaves its staged output available for recovery.
    staging_uri = s3_uri(STAGING_PREFIX)

    order_items_df.write \
        .mode("overwrite") \
        .format("parquet") \
        .option("compression", "snappy") \
        .save(staging_uri)

    # Validate the data after it has been written to S3.
    staged_df = spark.read.parquet(staging_uri)
    staged_count = staged_df.count()

    print("========== STAGING VALIDATION ==========")
    print(f"Expected cleaned records: {cleaned_count}")
    print(f"Records written to staging: {staged_count}")

    if staged_count == 0:
        raise Exception("ERROR: Staging output contains zero records!")

    if staged_count != cleaned_count:
        raise Exception(
            f"ERROR: Staging record count mismatch! "
            f"Expected: {cleaned_count}, Actual: {staged_count}"
        )

    # Publish to a new, immutable version directory. Do not overwrite the
    # currently published Silver dataset.
    published_uri = s3_uri(PUBLISHED_PREFIX)
    copied_files = copy_prefix(STAGING_PREFIX, PUBLISHED_PREFIX)

    published_df = spark.read.parquet(published_uri)
    published_count = published_df.count()

    print("========== PUBLISHED VERSION VALIDATION ==========")
    print(f"Parquet files copied: {copied_files}")
    print(f"Records in published version: {published_count}")

    if published_count != cleaned_count:
        raise Exception(
            f"ERROR: Published record count mismatch! "
            f"Expected: {cleaned_count}, Actual: {published_count}"
        )

    # Update the pointer only after the complete published version passes validation.
    # Downstream jobs and the Streamlit app will be updated to read this manifest.
    manifest = {
        "dataset": "silver-order-items",
        "job_name": args["JOB_NAME"],
        "job_run_id": job_run_id,
        "execution_id": execution_id,
        "rejected_records_path": s3_uri(REJECTED_PREFIX) if null_category_count else None,
        "dataset_path": published_uri,
        "bronze_input": bronze_input,
        "record_count": published_count,
        "rejected_record_count": null_category_count,
        "published_at_utc": datetime.now(timezone.utc).isoformat()
    }

    # Write immutable release metadata before registering the output.
    s3.put_object(Bucket=BUCKET, Key=PUBLISHED_PREFIX + "release.json",
                  Body=json.dumps(manifest, indent=2).encode("utf-8"),
                  ContentType="application/json", IfNoneMatch="*")
    assignment = conditional_register(silver_key, make_assignment(
        manifest, "silver-versions/order-items/"))
    manifest = validate_silver(assignment, bronze_input)

print(f"Pinned Silver release: {manifest['execution_id']}")
print(f"Silver assignment registered: {s3_uri(silver_key)}")
job.commit()
publish_current(manifest)
print("Silver publication pointer reconciled.")
print(f"Published Silver records: {manifest['record_count']}")
print(f"Rejected records: {manifest['rejected_record_count']}")
try:
    delete_prefix(STAGING_PREFIX)
except Exception as cleanup_error:
    print(f"WARNING: staging cleanup failed: {cleanup_error}")
print("Silver release ready for downstream processing.")