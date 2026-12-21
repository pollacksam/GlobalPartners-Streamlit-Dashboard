
import hashlib
import json
import re
import time

from datetime import datetime, timezone
from botocore.exceptions import ClientError


# ============================================================
# RECOVERY CONFIGURATION
# ============================================================

BUCKET = "globalpartners-project-sampollack"
WORKFLOW_NAME = "globalpartners-daily-etl-workflow"

MAX_RECOVERY_ATTEMPTS = 1
AUTHORIZATION_VALIDITY_SECONDS = 1800
BINDING_WAIT_SECONDS = 300
BINDING_POLL_SECONDS = 10

RECOVERY_ARGUMENTS = [
    "RECOVERY_MODE",
    "ORIGINAL_WORKFLOW_NAME",
    "ORIGINAL_WORKFLOW_RUN_ID",
    "RECOVERY_ATTEMPT",
    "RECOVERY_REQUEST_ID",
    "RECOVERY_AUTHORIZATION_PATH",
]

JOB_ALIASES = {
    "globalpartners-rds-extraction": "bronze",
    "globalpartners-silver-order-items": "silver-order-items",
    "globalpartners-silver-order-item-options": "silver-order-item-options",
    "globalpartners-gold-customer-metrics": "gold",
}


# ============================================================
# METADATA UTILITIES
# ============================================================

def utc_now():
    return datetime.now(timezone.utc)


def parse_timestamp(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if result.tzinfo is None:
        raise ValueError("Recovery timestamp must include timezone")

    return result.astimezone(timezone.utc)


def validate_identifier(value, field):
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{1,256}", value
    ):
        raise ValueError(f"Invalid recovery identifier: {field}")

    return value


def read_object(s3, key, missing_ok=False):
    try:
        response = s3.get_object(
            Bucket=BUCKET,
            Key=key,
        )
        return response["Body"].read()

    except ClientError as exc:
        if missing_ok and exc.response["Error"]["Code"] in (
            "NoSuchKey",
            "404",
        ):
            return None

        raise


def read_json(s3, key, missing_ok=False):
    raw = read_object(s3, key, missing_ok)

    if raw is None:
        return None

    result = json.loads(raw)

    if not isinstance(result, dict):
        raise ValueError(f"Invalid JSON metadata: {key}")

    return result


def sha256_digest(raw):
    return hashlib.sha256(raw).hexdigest()


def recovery_root(logical_id, attempt):
    validate_identifier(logical_id, "logical_workflow_id")

    if type(attempt) is not int or attempt != MAX_RECOVERY_ATTEMPTS:
        raise ValueError("Unsupported recovery attempt")

    return (
        f"recovery/run-metadata/workflows/{logical_id}/"
        f"recovery-attempts/attempt-{attempt}/"
    )


# ============================================================
# PINNED INPUT VALIDATION
# ============================================================

def validate_pinned_inputs(s3, authorization, logical_id):
    pinned_inputs = authorization.get("pinned_inputs")

    if not isinstance(pinned_inputs, list) or not pinned_inputs:
        raise ValueError("Recovery authorization has no pinned inputs")

    assignment_root = (
        f"recovery/run-metadata/workflows/{logical_id}/"
    )

    allowed_assignments = {
        assignment_root + "bronze-release.json",
        assignment_root + "silver-order-items-release.json",
        assignment_root + "silver-order-item-options-release.json",
        assignment_root + "gold-release.json",
        assignment_root + "gold-inputs.json",
    }

    allowed_release_roots = (
        "bronze-versions/",
        "silver-versions/order-items/",
        "silver-versions/order-item-options/",
        "gold-versions/",
    )

    validated = set()

    for entry in pinned_inputs:
        if not isinstance(entry, dict):
            raise ValueError("Invalid pinned input entry")

        key = entry.get("key")
        expected_hash = entry.get("sha256")

        if not isinstance(key, str):
            raise ValueError("Invalid pinned input key")

        if (
            key not in allowed_assignments
            and not (
                key.startswith(allowed_release_roots)
                and key.endswith("/release.json")
                and ".." not in key
            )
        ):
            raise ValueError(f"Unauthorized pinned input path: {key}")

        if not isinstance(expected_hash, str) or not re.fullmatch(
            r"[0-9a-f]{64}", expected_hash
        ):
            raise ValueError(f"Invalid SHA-256 digest: {key}")

        if key in validated:
            raise ValueError(f"Duplicate pinned input: {key}")

        raw = read_object(s3, key)

        if sha256_digest(raw) != expected_hash:
            raise ValueError(f"Pinned input integrity failure: {key}")

        validated.add(key)

    print(f"Validated {len(validated)} pinned recovery inputs.")

    return validated


# ============================================================
# RECOVERY AUTHORIZATION
# ============================================================

def authorize_recovery(s3, args, job_run_id):
    job_name = args["JOB_NAME"]

    if job_name not in JOB_ALIASES:
        raise ValueError("Unknown recovery job")

    if args.get("RECOVERY_MODE") != "true":
        raise ValueError("Recovery mode is not enabled")

    if args.get("WORKFLOW_NAME") or args.get("WORKFLOW_RUN_ID"):
        raise ValueError(
            "Controller recovery must be launched independently"
        )

    logical_id = validate_identifier(
        args.get("LOGICAL_WORKFLOW_ID"),
        "LOGICAL_WORKFLOW_ID",
    )

    original_run_id = validate_identifier(
        args.get("ORIGINAL_WORKFLOW_RUN_ID"),
        "ORIGINAL_WORKFLOW_RUN_ID",
    )

    request_id = validate_identifier(
        args.get("RECOVERY_REQUEST_ID"),
        "RECOVERY_REQUEST_ID",
    )

    validate_identifier(job_run_id, "JOB_RUN_ID")

    if args.get("JOB_RUN_ID") != job_run_id:
        raise ValueError("Recovery job run identity mismatch")

    if args.get("JOB_NAME") != job_name:
        raise ValueError("Recovery job name mismatch")

    if args.get("ORIGINAL_WORKFLOW_NAME") != WORKFLOW_NAME:
        raise ValueError("Unexpected original workflow name")

    if logical_id != original_run_id:
        raise ValueError("Original and logical workflow IDs disagree")

    if args.get("RECOVERY_ATTEMPT") != "1":
        raise ValueError("Recovery attempt limit exceeded")

    attempt = 1
    alias = JOB_ALIASES[job_name]
    root = recovery_root(logical_id, attempt)

    authorization_key = root + f"{alias}-authorization.json"
    binding_key = root + f"{alias}-binding.json"

    expected_path = f"s3://{BUCKET}/{authorization_key}"

    if args.get("RECOVERY_AUTHORIZATION_PATH") != expected_path:
        raise ValueError("Unexpected recovery authorization path")

    authorization_raw = read_object(s3, authorization_key)
    authorization = json.loads(authorization_raw)

    expected_identity = {
        "metadata_schema_version": 1,
        "logical_workflow_id": logical_id,
        "original_workflow_name": WORKFLOW_NAME,
        "original_workflow_run_id": original_run_id,
        "recovery_attempt": attempt,
        "recovery_request_id": request_id,
        "job_name": job_name,
    }

    for field, expected in expected_identity.items():
        if authorization.get(field) != expected:
            raise ValueError(
                f"Recovery authorization mismatch: {field}"
            )

    issued_at = parse_timestamp(authorization["issued_at_utc"])
    expires_at = parse_timestamp(authorization["expires_at_utc"])

    validity = (expires_at - issued_at).total_seconds()

    if not 0 < validity <= AUTHORIZATION_VALIDITY_SECONDS:
        raise ValueError("Invalid authorization validity period")

    if not issued_at <= utc_now() < expires_at:
        raise ValueError("Recovery authorization expired or not yet valid")

    authorization_hash = sha256_digest(authorization_raw)

    # Wait for the controller to bind this authorization to
    # the actual Glue JobRunId returned by StartJobRun.

    deadline = time.monotonic() + BINDING_WAIT_SECONDS

    while True:
        if utc_now() >= expires_at:
            raise ValueError("Authorization expired while awaiting binding")

        binding = read_json(s3, binding_key, missing_ok=True)

        if binding is not None:
            break

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError("Recovery job-run binding was not received")

        time.sleep(min(BINDING_POLL_SECONDS, remaining))

    expected_binding = {
        **expected_identity,
        "job_run_id": job_run_id,
        "authorization_sha256": authorization_hash,
    }

    for field, expected in expected_binding.items():
        if binding.get(field) != expected:
            raise ValueError(f"Recovery binding mismatch: {field}")

    pinned_keys = validate_pinned_inputs(
        s3,
        authorization,
        logical_id,
    )

    metadata_root = (
        f"recovery/run-metadata/workflows/{logical_id}/"
    )

    required_keys = {
        metadata_root + "bronze-release.json",
    }

    if alias == "gold":
        required_keys.update({
            metadata_root + "silver-order-items-release.json",
            metadata_root + "silver-order-item-options-release.json",
        })

    if not required_keys.issubset(pinned_keys):
        raise ValueError("Required upstream assignments were not pinned")

    if utc_now() >= expires_at:
        raise ValueError("Recovery authorization expired during validation")

    print("========== RECOVERY AUTHORIZATION PASSED ==========")
    print(f"Logical workflow ID: {logical_id}")
    print(f"Recovery attempt: {attempt}")
    print(f"Recovery request ID: {request_id}")
    print(f"Authorized job: {job_name}")
    print(f"Bound job run ID: {job_run_id}")

    return WORKFLOW_NAME, original_run_id, logical_id, True


# ============================================================
# SHARED WORKFLOW IDENTITY RESOLUTION
# ============================================================

def resolve_recovery_identity(
    s3,
    args,
    job_run_id,
    original_resolver,
):
    recovery_mode = args.get("RECOVERY_MODE")

    if recovery_mode == "true":
        return authorize_recovery(s3, args, job_run_id)

    if recovery_mode not in (None, "false"):
        raise ValueError("Invalid RECOVERY_MODE")

    if any(
        name in args
        for name in RECOVERY_ARGUMENTS
        if name != "RECOVERY_MODE"
    ):
        raise ValueError("Recovery arguments supplied outside recovery mode")

    explicit_id = args.get("LOGICAL_WORKFLOW_ID")
    native_id = args.get("WORKFLOW_RUN_ID")

    if explicit_id and explicit_id != native_id:
        raise ValueError(
            "Explicit workflow identity requires controller authorization"
        )

    return original_resolver(args, job_run_id)