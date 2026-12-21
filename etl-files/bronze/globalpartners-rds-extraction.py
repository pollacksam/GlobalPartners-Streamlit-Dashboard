import sys
import json
import uuid
import boto3
import re
from botocore.exceptions import ClientError
from datetime import datetime, timezone
from pyspark import StorageLevel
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

CONNECTION_NAME = "Sqlserver connection"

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

        # Materialize the extraction once for counting and writing.
        df = source.toDF().persist(StorageLevel.MEMORY_AND_DISK)
        try:
            row_count = df.count()
            print(f"Extracted {row_count} rows from {table_name}")
            if row_count <= 0:
                raise ValueError(f"Unexpected empty source table: {table_name}")

            path = uri(staging_root + folder_name + "/")
            df.write.mode("overwrite").format("parquet").option(
                "compression", "snappy"
            ).save(path)

            actual = spark.read.parquet(path).count()
            if actual != row_count:
                raise ValueError(
                    f"Staging count mismatch for {table_name}: {row_count} != {actual}"
                )
            staged[folder_name] = row_count
            print(f"Staged and validated {folder_name}: {actual} records")
        finally:
            df.unpersist()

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

        for obj in files:
            key = obj["Key"]
            destination = target_prefix + key[len(source_prefix):]
            s3.copy({"Bucket": S3_BUCKET, "Key": key}, S3_BUCKET, destination)
            if s3.head_object(Bucket=S3_BUCKET, Key=destination)["ContentLength"] != obj["Size"]:
                raise ValueError(f"Copy size mismatch: {destination}")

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
        "datasets": published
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