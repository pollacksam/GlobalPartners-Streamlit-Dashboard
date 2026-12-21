
import os
import json
import hashlib
import re
import boto3

from datetime import datetime, timezone, timedelta
from uuid import uuid4
from botocore.config import Config
from botocore.exceptions import ClientError


# ============================================================
# CONFIGURATION
# ============================================================

REGION = "us-east-1"
BUCKET = "globalpartners-project-sampollack"
TABLE_NAME = "globalpartners-recovery-state"
WORKFLOW_NAME = "globalpartners-daily-etl-workflow"

MAX_RECOVERY_ATTEMPTS = 1
AUTHORIZATION_VALIDITY_SECONDS = 1800
JOB_TIMEOUT_MINUTES = 30

BRONZE_DEADLINE_MINUTES = 80
SILVER_DEADLINE_MINUTES = 160
GOLD_DEADLINE_MINUTES = 240

JOB_NAMES = {
    "bronze": "globalpartners-rds-extraction",
    "silver-order-items": "globalpartners-silver-order-items",
    "silver-order-item-options":
        "globalpartners-silver-order-item-options",
    "gold": "globalpartners-gold-customer-metrics",
}

ASSIGNMENT_FILES = {
    "bronze": "bronze-release.json",
    "silver-order-items": "silver-order-items-release.json",
    "silver-order-item-options":
        "silver-order-item-options-release.json",
    "gold": "gold-release.json",
}

RELEASE_ROOTS = {
    "bronze": "bronze-versions/",
    "silver-order-items": "silver-versions/order-items/",
    "silver-order-item-options":
        "silver-versions/order-item-options/",
    "gold": "gold-versions/",
}

s3 = boto3.client("s3", region_name=REGION)

# StartJobRun does not provide a client idempotency token.
# Disable automatic SDK retries for launch requests.
glue = boto3.client(
    "glue",
    region_name=REGION,
    config=Config(
        retries={"total_max_attempts": 1}
    ),
)

dynamodb = boto3.resource(
    "dynamodb",
    region_name=REGION,
)

table = dynamodb.Table(TABLE_NAME)


# ============================================================
# GENERAL UTILITIES
# ============================================================

def utc_now():
    return datetime.now(timezone.utc)


def timestamp():
    return utc_now().isoformat()


def validate_identifier(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{1,256}", value
    ):
        raise ValueError("Invalid recovery identifier")

    return value


def sha256_digest(raw):
    return hashlib.sha256(raw).hexdigest()


def metadata_root(logical_id):
    validate_identifier(logical_id)

    return (
        f"recovery/run-metadata/workflows/{logical_id}/"
    )


def recovery_root(logical_id):
    return metadata_root(logical_id) + (
        "recovery-attempts/attempt-1/"
    )


def state_key(logical_id, record="STATE"):
    validate_identifier(logical_id)

    return {
        "PK": f"WORKFLOW#{logical_id}",
        "SK": record,
    }


# ============================================================
# S3 METADATA OPERATIONS
# ============================================================

def read_object(key, missing_ok=False):
    try:
        return s3.get_object(
            Bucket=BUCKET,
            Key=key,
        )["Body"].read()

    except ClientError as exc:
        if missing_ok and exc.response["Error"]["Code"] in (
            "NoSuchKey", "404"
        ):
            return None

        raise


def read_json(key, missing_ok=False):
    raw = read_object(key, missing_ok)

    if raw is None:
        return None

    result = json.loads(raw)

    if not isinstance(result, dict):
        raise ValueError(f"Invalid metadata: {key}")

    return result


def immutable_write(key, value):
    raw = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    try:
        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=raw,
            ContentType="application/json",
            IfNoneMatch="*",
        )

    except ClientError as exc:
        if exc.response["Error"]["Code"] not in (
            "PreconditionFailed", "412"
        ):
            raise

        existing = read_object(key)

        if existing != raw:
            raise RuntimeError(
                f"Immutable metadata conflict: {key}"
            )

    return sha256_digest(raw)


# ============================================================
# DYNAMODB STATE MANAGEMENT
# ============================================================

def get_state(logical_id, record="STATE"):
    response = table.get_item(
        Key=state_key(logical_id, record),
        ConsistentRead=True,
    )

    return response.get("Item")


def reserve_recovery(logical_id):
    request_id = uuid4().hex

    item = {
        **state_key(logical_id, "RECOVERY#1"),
        "logical_workflow_id": logical_id,
        "recovery_attempt": 1,
        "recovery_request_id": request_id,
        "status": "RECOVERY_RESERVED",
        "created_at_utc": timestamp(),
        "updated_at_utc": timestamp(),
    }

    table.put_item(
        Item=item,
        ConditionExpression="attribute_not_exists(PK)",
    )

    return item


def transition_state(
    logical_id,
    record,
    expected_status,
    new_status,
):
    response = table.update_item(
        Key=state_key(logical_id, record),
        UpdateExpression=(
            "SET #status = :new, "
            "updated_at_utc = :updated"
        ),
        ConditionExpression="#status = :expected",
        ExpressionAttributeNames={
            "#status": "status",
        },
        ExpressionAttributeValues={
            ":expected": expected_status,
            ":new": new_status,
            ":updated": timestamp(),
        },
        ReturnValues="ALL_NEW",
    )

    return response["Attributes"]


# ============================================================
# RELEASE ASSIGNMENT AND INPUT PINNING
# ============================================================

def pin_assignment(logical_id, alias):
    assignment_key = (
        metadata_root(logical_id)
        + ASSIGNMENT_FILES[alias]
    )

    assignment_raw = read_object(assignment_key)
    assignment = json.loads(assignment_raw)

    expected = {
        "metadata_schema_version": 1,
        "logical_workflow_id": logical_id,
        "workflow_name": WORKFLOW_NAME,
        "workflow_run_id": logical_id,
        "job_name": JOB_NAMES[alias],
    }

    for field, value in expected.items():
        if assignment.get(field) != value:
            raise ValueError(
                f"Assignment identity mismatch: {alias}/{field}"
            )

    job_run_id = validate_identifier(
        assignment["job_run_id"]
    )

    execution_id = validate_identifier(
        assignment["execution_id"]
    )

    if not re.fullmatch(
        re.escape(job_run_id) + r"-[0-9a-f]{32}",
        execution_id,
    ):
        raise ValueError("Invalid release execution ID")

    manifest_key = (
        RELEASE_ROOTS[alias]
        + execution_id
        + "/release.json"
    )

    expected_path = f"s3://{BUCKET}/{manifest_key}"

    if assignment["release_manifest_path"] != expected_path:
        raise ValueError("Invalid release manifest path")

    manifest_raw = read_object(manifest_key)
    manifest = json.loads(manifest_raw)

    for field in (
        "job_name",
        "job_run_id",
        "execution_id",
    ):
        if manifest.get(field) != assignment.get(field):
            raise ValueError(
                f"Release manifest mismatch: {field}"
            )

    return [
        {
            "key": assignment_key,
            "sha256": sha256_digest(assignment_raw),
        },
        {
            "key": manifest_key,
            "sha256": sha256_digest(manifest_raw),
        },
    ]


def collect_pinned_inputs(logical_id, alias):
    # Recovery always requires an existing Bronze release.
    # Missing Bronze data must never trigger fresh extraction.
    pinned = pin_assignment(logical_id, "bronze")

    if alias == "gold":
        pinned.extend(
            pin_assignment(
                logical_id,
                "silver-order-items",
            )
        )

        pinned.extend(
            pin_assignment(
                logical_id,
                "silver-order-item-options",
            )
        )

        inputs_key = (
            metadata_root(logical_id)
            + "gold-inputs.json"
        )

        inputs_raw = read_object(
            inputs_key,
            missing_ok=True,
        )

        if inputs_raw is not None:
            pinned.append({
                "key": inputs_key,
                "sha256": sha256_digest(inputs_raw),
            })

    # Pin the job's own existing release, if one exists.
    # This supports recovery after publication-related failures.
    if alias != "bronze":
        own_key = (
            metadata_root(logical_id)
            + ASSIGNMENT_FILES[alias]
        )

        if read_object(own_key, missing_ok=True) is not None:
            pinned.extend(
                pin_assignment(logical_id, alias)
            )

    unique = {
        entry["key"]: entry
        for entry in pinned
    }

    return list(unique.values())


# ============================================================
# RECOVERY AUTHORIZATION AND BINDING
# ============================================================

def create_authorization(
    logical_id,
    alias,
    request_id,
):
    validate_identifier(request_id)

    issued = utc_now()

    authorization = {
        "metadata_schema_version": 1,
        "logical_workflow_id": logical_id,
        "original_workflow_name": WORKFLOW_NAME,
        "original_workflow_run_id": logical_id,
        "recovery_attempt": 1,
        "recovery_request_id": request_id,
        "job_name": JOB_NAMES[alias],
        "issued_at_utc": issued.isoformat(),
        "expires_at_utc": (
            issued
            + timedelta(
                seconds=AUTHORIZATION_VALIDITY_SECONDS
            )
        ).isoformat(),
        "pinned_inputs": collect_pinned_inputs(
            logical_id,
            alias,
        ),
    }

    key = (
        recovery_root(logical_id)
        + f"{alias}-authorization.json"
    )

    digest = immutable_write(key, authorization)

    return authorization, key, digest


def bind_job_run(
    logical_id,
    alias,
    authorization,
    authorization_hash,
    job_run_id,
):
    validate_identifier(job_run_id)

    expires_at = datetime.fromisoformat(
        authorization["expires_at_utc"]
    )

    if utc_now() >= expires_at:
        raise RuntimeError(
            "Cannot bind an expired recovery authorization"
        )

    fields = (
        "metadata_schema_version",
        "logical_workflow_id",
        "original_workflow_name",
        "original_workflow_run_id",
        "recovery_attempt",
        "recovery_request_id",
        "job_name",
    )

    binding = {
        field: authorization[field]
        for field in fields
    }

    binding.update({
        "job_run_id": job_run_id,
        "authorization_sha256": authorization_hash,
    })

    key = (
        recovery_root(logical_id)
        + f"{alias}-binding.json"
    )

    immutable_write(key, binding)

    return binding


# ============================================================
# CONTROLLED GLUE JOB LAUNCH
# ============================================================

def launch_recovery_job(
    logical_id,
    alias,
    request_id,
):
    if alias not in JOB_NAMES:
        raise ValueError("Unknown Glue job alias")

    recovery = get_state(
        logical_id,
        "RECOVERY#1",
    )

    if (
        not recovery
        or recovery["recovery_request_id"] != request_id
        or recovery["status"] != "RECOVERY_RUNNING"
    ):
        raise RuntimeError("Recovery is not active")

    record = f"RECOVERY#1#JOB#{alias}"

    # Reserve before issuing StartJobRun.
    # Repeated invocations cannot launch the same job twice.
    table.put_item(
        Item={
            **state_key(logical_id, record),
            "job_name": JOB_NAMES[alias],
            "recovery_request_id": request_id,
            "status": "LAUNCH_RESERVED",
            "created_at_utc": timestamp(),
        },
        ConditionExpression="attribute_not_exists(PK)",
    )

    authorization, key, digest = create_authorization(
        logical_id,
        alias,
        request_id,
    )

    arguments = {
        "--LOGICAL_WORKFLOW_ID": logical_id,
        "--RECOVERY_MODE": "true",
        "--ORIGINAL_WORKFLOW_NAME": WORKFLOW_NAME,
        "--ORIGINAL_WORKFLOW_RUN_ID": logical_id,
        "--RECOVERY_ATTEMPT": "1",
        "--RECOVERY_REQUEST_ID": request_id,
        "--RECOVERY_AUTHORIZATION_PATH":
            f"s3://{BUCKET}/{key}",
        "--job-bookmark-option": "job-bookmark-disable",
    }

    transition_state(
        logical_id,
        record,
        "LAUNCH_RESERVED",
        "LAUNCHING",
    )

    # If this request fails ambiguously, do not launch again.
    # Reconciliation must first inspect existing Glue runs.
    response = glue.start_job_run(
        JobName=JOB_NAMES[alias],
        Arguments=arguments,
        Timeout=JOB_TIMEOUT_MINUTES,
    )

    job_run_id = response["JobRunId"]

    table.update_item(
        Key=state_key(logical_id, record),
        UpdateExpression=(
            "SET job_run_id = :run, "
            "#status = :new, "
            "updated_at_utc = :updated"
        ),
        ConditionExpression="#status = :expected",
        ExpressionAttributeNames={
            "#status": "status",
        },
        ExpressionAttributeValues={
            ":run": job_run_id,
            ":new": "BINDING_PENDING",
            ":expected": "LAUNCHING",
            ":updated": timestamp(),
        },
    )

    bind_job_run(
        logical_id,
        alias,
        authorization,
        digest,
        job_run_id,
    )

    transition_state(
        logical_id,
        record,
        "BINDING_PENDING",
        "RUNNING",
    )

    return job_run_id



# ============================================================
# WORKFLOW EVALUATION AND RECOVERY PLANNING
# ============================================================

TERMINAL_JOB_STATES = {
    "SUCCEEDED",
    "FAILED",
    "TIMEOUT",
    "STOPPED",
    "ERROR",
    "EXPIRED",
}

FAILED_JOB_STATES = TERMINAL_JOB_STATES - {"SUCCEEDED"}

DEPENDENCIES = {
    "bronze": [],
    "silver-order-items": ["bronze"],
    "silver-order-item-options": ["bronze"],
    "gold": [
        "silver-order-items",
        "silver-order-item-options",
    ],
}

STAGE_DEADLINES = {
    "bronze": BRONZE_DEADLINE_MINUTES,
    "silver-order-items": SILVER_DEADLINE_MINUTES,
    "silver-order-item-options": SILVER_DEADLINE_MINUTES,
    "gold": GOLD_DEADLINE_MINUTES,
}


def inspect_workflow(logical_id):
    response = glue.get_workflow_run(
        Name=WORKFLOW_NAME,
        RunId=logical_id,
        IncludeGraph=True,
    )

    run = response["Run"]

    results = {
        alias: "NOT_STARTED"
        for alias in JOB_NAMES
    }

    for node in run.get("Graph", {}).get("Nodes", []):
        if node.get("Type") != "JOB":
            continue

        alias = next(
            (
                alias
                for alias, name in JOB_NAMES.items()
                if name == node.get("Name")
            ),
            None,
        )

        if alias is None:
            continue

        runs = node.get(
            "JobDetails", {}
        ).get("JobRuns", [])

        if runs:
            latest = max(
                runs,
                key=lambda item: (
                    item.get("StartedOn")
                    or datetime.min.replace(
                        tzinfo=timezone.utc
                    )
                ),
            )

            results[alias] = latest["JobRunState"]

    return run, results


def build_recovery_plan(logical_id, request_id):
    run, results = inspect_workflow(logical_id)

    if run["Status"] not in (
        "COMPLETED",
        "ERROR",
        "STOPPED",
    ):
        raise RuntimeError(
            "Original workflow has not terminated"
        )

    for status in results.values():
        if (
            status != "NOT_STARTED"
            and status not in TERMINAL_JOB_STATES
        ):
            raise RuntimeError(
                "Original workflow still has active jobs"
            )

    if not any(
        status in FAILED_JOB_STATES
        for status in results.values()
    ):
        raise RuntimeError(
            "No failed original job was identified"
        )

    # Require a complete Bronze release before any recovery.
    # Never perform a fresh SQL Server extraction.
    bronze_pins = pin_assignment(
        logical_id,
        "bronze",
    )

    recover_jobs = []

    for alias in JOB_NAMES:
        if results[alias] == "SUCCEEDED":
            pin_assignment(logical_id, alias)
        else:
            recover_jobs.append(alias)

    started = run["StartedOn"].astimezone(
        timezone.utc
    )

    for alias in recover_jobs:
        deadline = started + timedelta(
            minutes=STAGE_DEADLINES[alias]
        )

        if utc_now() >= deadline:
            raise RuntimeError(
                f"Recovery deadline exceeded: {alias}"
            )

    plan = {
        "metadata_schema_version": 1,
        "logical_workflow_id": logical_id,
        "original_workflow_name": WORKFLOW_NAME,
        "original_workflow_run_id": logical_id,
        "recovery_attempt": 1,
        "recovery_request_id": request_id,
        "original_workflow_started_at_utc":
            started.isoformat(),
        "original_job_states": results,
        "recovery_jobs": recover_jobs,
        "bronze_pins": bronze_pins,
        "created_at_utc": timestamp(),
    }

    return plan


def read_plan(logical_id):
    return read_json(
        recovery_root(logical_id) + "plan.json"
    )


# ============================================================
# MANUAL RECOVERY INITIATION
# ============================================================

def initiate_recovery(logical_id):
    validate_identifier(logical_id)

    existing = get_state(
        logical_id,
        "RECOVERY#1",
    )

    if existing:
        return {
            "status": existing["status"],
            "logical_workflow_id": logical_id,
            "message": "Recovery attempt already reserved",
        }

    # Validate eligibility before consuming the attempt.
    plan = build_recovery_plan(
        logical_id,
        uuid4().hex,
    )

    request_id = plan["recovery_request_id"]

    table.put_item(
        Item={
            **state_key(logical_id, "RECOVERY#1"),
            "logical_workflow_id": logical_id,
            "recovery_attempt": 1,
            "recovery_request_id": request_id,
            "status": "RECOVERY_RESERVED",
            "created_at_utc": timestamp(),
            "updated_at_utc": timestamp(),
        },
        ConditionExpression="attribute_not_exists(PK)",
    )

    immutable_write(
        recovery_root(logical_id) + "plan.json",
        plan,
    )

    transition_state(
        logical_id,
        "RECOVERY#1",
        "RECOVERY_RESERVED",
        "RECOVERY_RUNNING",
    )

    return advance_recovery(logical_id)


# ============================================================
# LAUNCH RECONCILIATION
# ============================================================

def find_matching_job_runs(
    logical_id,
    alias,
    request_id,
):
    matches = []

    paginator = glue.get_paginator("get_job_runs")

    for page in paginator.paginate(
        JobName=JOB_NAMES[alias]
    ):
        for run in page.get("JobRuns", []):
            arguments = run.get("Arguments", {})

            if (
                arguments.get("--RECOVERY_MODE")
                == "true"
                and arguments.get("--LOGICAL_WORKFLOW_ID")
                == logical_id
                and arguments.get("--RECOVERY_REQUEST_ID")
                == request_id
                and arguments.get("--RECOVERY_ATTEMPT")
                == "1"
            ):
                matches.append(run)

    return matches


def reconcile_launch(
    logical_id,
    alias,
    request_id,
):
    record = f"RECOVERY#1#JOB#{alias}"

    state = get_state(logical_id, record)

    if state["status"] == "LAUNCHING":
        matches = find_matching_job_runs(
            logical_id,
            alias,
            request_id,
        )

        if len(matches) > 1:
            raise RuntimeError(
                f"Duplicate recovery runs detected: {alias}"
            )

        if not matches:
            return None

        job_run_id = matches[0]["Id"]

        table.update_item(
            Key=state_key(logical_id, record),
            UpdateExpression=(
                "SET job_run_id = :run, "
                "#status = :pending, "
                "updated_at_utc = :updated"
            ),
            ConditionExpression="#status = :launching",
            ExpressionAttributeNames={
                "#status": "status",
            },
            ExpressionAttributeValues={
                ":run": job_run_id,
                ":pending": "BINDING_PENDING",
                ":launching": "LAUNCHING",
                ":updated": timestamp(),
            },
        )

        state = get_state(logical_id, record)

    if state["status"] == "BINDING_PENDING":
        authorization_key = (
            recovery_root(logical_id)
            + f"{alias}-authorization.json"
        )

        raw = read_object(authorization_key)
        authorization = json.loads(raw)

        if (
            authorization["recovery_request_id"]
            != request_id
        ):
            raise RuntimeError(
                "Authorization request mismatch"
            )

        bind_job_run(
            logical_id,
            alias,
            authorization,
            sha256_digest(raw),
            state["job_run_id"],
        )

        transition_state(
            logical_id,
            record,
            "BINDING_PENDING",
            "RUNNING",
        )

    return get_state(logical_id, record)


# ============================================================
# RECOVERY JOB STATUS MONITORING
# ============================================================

def refresh_job_status(
    logical_id,
    alias,
    request_id,
):
    record = f"RECOVERY#1#JOB#{alias}"

    state = get_state(logical_id, record)

    if state is None:
        return "NOT_STARTED"

    if state["status"] in (
        "LAUNCHING",
        "BINDING_PENDING",
    ):
        state = reconcile_launch(
            logical_id,
            alias,
            request_id,
        )

        if state is None:
            return "LAUNCHING"

    if state["status"] == "LAUNCH_RESERVED":
        # Fail closed rather than risk issuing a duplicate launch.
        return "LAUNCH_RESERVED"

    if state["status"] != "RUNNING":
        return state["status"]

    response = glue.get_job_run(
        JobName=JOB_NAMES[alias],
        RunId=state["job_run_id"],
        PredecessorsIncluded=False,
    )

    job_status = response["JobRun"]["JobRunState"]

    if job_status == "SUCCEEDED":
        pin_assignment(logical_id, alias)

        transition_state(
            logical_id,
            record,
            "RUNNING",
            "SUCCEEDED",
        )

    elif job_status in FAILED_JOB_STATES:
        transition_state(
            logical_id,
            record,
            "RUNNING",
            "FAILED",
        )

        return "FAILED"

    return job_status


# ============================================================
# RECOVERY ORCHESTRATION
# ============================================================

def fail_recovery(logical_id, reason):
    transition_state(
        logical_id,
        "RECOVERY#1",
        "RECOVERY_RUNNING",
        "RECOVERY_FAILED",
    )

    print(f"Recovery failed: {reason}")

    return {
        "status": "RECOVERY_FAILED",
        "logical_workflow_id": logical_id,
        "reason": reason,
    }


def advance_recovery(logical_id):
    recovery = get_state(
        logical_id,
        "RECOVERY#1",
    )

    if not recovery:
        raise RuntimeError("Recovery has not been initiated")

    if recovery["status"] != "RECOVERY_RUNNING":
        return {
            "status": recovery["status"],
            "logical_workflow_id": logical_id,
        }

    plan = read_plan(logical_id)

    request_id = recovery["recovery_request_id"]

    if (
        plan["recovery_request_id"] != request_id
        or plan["logical_workflow_id"] != logical_id
    ):
        raise RuntimeError("Recovery plan identity mismatch")

    # Recheck the original Bronze metadata on every advance.
    if (
        pin_assignment(logical_id, "bronze")
        != plan["bronze_pins"]
    ):
        return fail_recovery(
            logical_id,
            "Original Bronze metadata changed",
        )

    started = datetime.fromisoformat(
        plan["original_workflow_started_at_utc"]
    )

    statuses = {}

    for alias in JOB_NAMES:
        if alias not in plan["recovery_jobs"]:
            statuses[alias] = "SUCCEEDED"
            continue

        status = refresh_job_status(
            logical_id,
            alias,
            request_id,
        )

        statuses[alias] = status

        if status in FAILED_JOB_STATES:
            return fail_recovery(
                logical_id,
                f"Recovery job failed: {alias}",
            )

        deadline = started + timedelta(
            minutes=STAGE_DEADLINES[alias]
        )

        if (
            status != "SUCCEEDED"
            and utc_now() >= deadline
        ):
            return fail_recovery(
                logical_id,
                f"Recovery deadline exceeded: {alias}",
            )

    if all(
        status == "SUCCEEDED"
        for status in statuses.values()
    ):
        transition_state(
            logical_id,
            "RECOVERY#1",
            "RECOVERY_RUNNING",
            "RECOVERED",
        )

        return {
            "status": "RECOVERED",
            "logical_workflow_id": logical_id,
            "jobs": statuses,
        }

    for alias in plan["recovery_jobs"]:
        if statuses[alias] != "NOT_STARTED":
            continue

        dependencies_ready = all(
            statuses[dependency] == "SUCCEEDED"
            for dependency in DEPENDENCIES[alias]
        )

        if not dependencies_ready:
            continue

        try:
            job_run_id = launch_recovery_job(
                logical_id,
                alias,
                request_id,
            )

            statuses[alias] = "RUNNING"

            print(
                f"Recovery launched: "
                f"{alias} / {job_run_id}"
            )

        except ClientError as exc:
            if exc.response["Error"]["Code"] != (
                "ConditionalCheckFailedException"
            ):
                raise

            # Another invocation reserved the job.
            statuses[alias] = "RESERVED"

    return {
        "status": "RECOVERY_RUNNING",
        "logical_workflow_id": logical_id,
        "jobs": statuses,
    }


# ============================================================
# LAMBDA ENTRY POINT
# ============================================================

def lambda_handler(event, context):
    action = event.get("action", "health")

    if action == "health":
        return {
            "status": "CONTROLLER_READY_FOR_TESTING",
            "workflow_name": WORKFLOW_NAME,
            "state_table": TABLE_NAME,
            "maximum_recovery_attempts": 1,
        }

    logical_id = validate_identifier(
        event.get("logical_workflow_id")
    )

    if action == "recover":
        return initiate_recovery(logical_id)

    if action == "advance":
        return advance_recovery(logical_id)

    if action == "status":
        state = get_state(
            logical_id,
            "RECOVERY#1",
        )

        return {
            "logical_workflow_id": logical_id,
            "recovery": state,
        }

    raise ValueError(
        f"Unsupported controller action: {action}"
    )


# ============================================================
# PHASE 1 - FINAL CONTROLLER SAFEGUARDS
# ============================================================

from contextlib import contextmanager

CONTROLLER_LOCK_SECONDS = 180
LAUNCH_RECONCILIATION_SECONDS = 300
MAX_MONITOR_WORKFLOWS = 10

ACTIVE_GLUE_STATES = {
    "STARTING",
    "RUNNING",
    "STOPPING",
    "WAITING",
}

# Preserve the existing orchestration functions.
_original_lambda_handler = lambda_handler
_original_advance_recovery = advance_recovery
_original_refresh_job_status = refresh_job_status


# ============================================================
# DYNAMODB CONCURRENCY PROTECTION
# ============================================================

class ControllerLockUnavailable(RuntimeError):
    pass


def acquire_controller_lock(logical_id):
    validate_identifier(logical_id)

    owner = uuid4().hex
    now = int(utc_now().timestamp())

    try:
        table.put_item(
            Item={
                **state_key(logical_id, "CONTROLLER_LOCK"),
                "logical_workflow_id": logical_id,
                "lock_owner": owner,
                "lock_expires_at": (
                    now + CONTROLLER_LOCK_SECONDS
                ),
                "created_at_utc": timestamp(),
            },
            ConditionExpression=(
                "attribute_not_exists(PK) "
                "OR lock_expires_at < :now"
            ),
            ExpressionAttributeValues={
                ":now": now,
            },
        )

    except ClientError as exc:
        if exc.response["Error"]["Code"] == (
            "ConditionalCheckFailedException"
        ):
            raise ControllerLockUnavailable(
                f"Controller already active: {logical_id}"
            ) from exc

        raise

    return owner


def release_controller_lock(logical_id, owner):
    try:
        table.delete_item(
            Key=state_key(
                logical_id,
                "CONTROLLER_LOCK",
            ),
            ConditionExpression="lock_owner = :owner",
            ExpressionAttributeValues={
                ":owner": owner,
            },
        )

    except ClientError as exc:
        if exc.response["Error"]["Code"] != (
            "ConditionalCheckFailedException"
        ):
            raise


@contextmanager
def controller_lock(logical_id):
    owner = acquire_controller_lock(logical_id)

    try:
        yield owner

    finally:
        release_controller_lock(
            logical_id,
            owner,
        )


# ============================================================
# INTERRUPTED RECOVERY RESERVATIONS
# ============================================================

def reconcile_recovery_reservation(logical_id):
    state = get_state(
        logical_id,
        "RECOVERY#1",
    )

    if not state:
        return None

    if state["status"] != "RECOVERY_RESERVED":
        return state

    plan = read_json(
        recovery_root(logical_id) + "plan.json",
        missing_ok=True,
    )

    if plan is None:
        # A reservation exists without a committed plan.
        # Do not consume another attempt or invent a plan.
        transition_state(
            logical_id,
            "RECOVERY#1",
            "RECOVERY_RESERVED",
            "RECOVERY_FAILED",
        )

        print(
            "Interrupted recovery reservation: "
            f"{logical_id}"
        )

        return get_state(
            logical_id,
            "RECOVERY#1",
        )

    if (
        plan.get("logical_workflow_id") != logical_id
        or plan.get("recovery_request_id")
        != state.get("recovery_request_id")
        or plan.get("recovery_attempt") != 1
    ):
        transition_state(
            logical_id,
            "RECOVERY#1",
            "RECOVERY_RESERVED",
            "RECOVERY_FAILED",
        )

        return get_state(
            logical_id,
            "RECOVERY#1",
        )

    transition_state(
        logical_id,
        "RECOVERY#1",
        "RECOVERY_RESERVED",
        "RECOVERY_RUNNING",
    )

    return get_state(
        logical_id,
        "RECOVERY#1",
    )


# ============================================================
# INTERRUPTED JOB LAUNCHES
# ============================================================

def elapsed_state_seconds(state):
    value = (
        state.get("updated_at_utc")
        or state.get("created_at_utc")
    )

    if not value:
        raise RuntimeError(
            "Recovery state timestamp missing"
        )

    recorded_at = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    return (
        utc_now() - recorded_at
    ).total_seconds()


def refresh_job_status(
    logical_id,
    alias,
    request_id,
):
    record = f"RECOVERY#1#JOB#{alias}"

    state = get_state(
        logical_id,
        record,
    )

    if state is None:
        return "NOT_STARTED"

    status = state["status"]

    if status == "LAUNCH_RESERVED":
        if (
            elapsed_state_seconds(state)
            >= LAUNCH_RECONCILIATION_SECONDS
        ):
            transition_state(
                logical_id,
                record,
                "LAUNCH_RESERVED",
                "FAILED",
            )

            print(
                f"Interrupted launch reservation: {alias}"
            )

            return "FAILED"

        return status

    if status in {
        "LAUNCHING",
        "BINDING_PENDING",
    }:
        authorization = read_json(
            recovery_root(logical_id)
            + f"{alias}-authorization.json",
            missing_ok=True,
        )

        if authorization is not None:
            expires_at = datetime.fromisoformat(
                authorization["expires_at_utc"]
                .replace("Z", "+00:00")
            )

            if utc_now() >= expires_at:
                stop_recovery_job(
                    logical_id,
                    alias,
                    request_id,
                )

                transition_state(
                    logical_id,
                    record,
                    status,
                    "FAILED",
                )

                return "FAILED"

        if status == "LAUNCHING":
            matches = find_matching_job_runs(
                logical_id,
                alias,
                request_id,
            )

            if len(matches) > 1:
                stop_recovery_job(
                    logical_id,
                    alias,
                    request_id,
                )

                transition_state(
                    logical_id,
                    record,
                    "LAUNCHING",
                    "FAILED",
                )

                return "FAILED"

            if not matches:
                if (
                    elapsed_state_seconds(state)
                    >= LAUNCH_RECONCILIATION_SECONDS
                ):
                    transition_state(
                        logical_id,
                        record,
                        "LAUNCHING",
                        "FAILED",
                    )

                    return "FAILED"

                return "LAUNCHING"

        if status == "BINDING_PENDING":
            binding = read_json(
                recovery_root(logical_id)
                + f"{alias}-binding.json",
                missing_ok=True,
            )

            if binding is not None:
                raw = read_object(
                    recovery_root(logical_id)
                    + f"{alias}-authorization.json"
                )

                if (
                    binding.get("job_run_id")
                    != state.get("job_run_id")
                    or binding.get("recovery_request_id")
                    != request_id
                    or binding.get("authorization_sha256")
                    != sha256_digest(raw)
                    or binding.get("job_name")
                    != JOB_NAMES[alias]
                    or binding.get("logical_workflow_id")
                    != logical_id
                ):
                    raise RuntimeError(
                        f"Existing binding mismatch: {alias}"
                    )

                transition_state(
                    logical_id,
                    record,
                    "BINDING_PENDING",
                    "RUNNING",
                )

    return _original_refresh_job_status(
        logical_id,
        alias,
        request_id,
    )


# ============================================================
# DEADLINE ENFORCEMENT
# ============================================================

def stop_recovery_job(
    logical_id,
    alias,
    request_id,
):
    matches = find_matching_job_runs(
        logical_id,
        alias,
        request_id,
    )

    active_ids = [
        run["Id"]
        for run in matches
        if run["JobRunState"] in ACTIVE_GLUE_STATES
    ]

    if not active_ids:
        return []

    response = glue.batch_stop_job_run(
        JobName=JOB_NAMES[alias],
        JobRunIds=active_ids,
    )

    errors = response.get("Errors", [])

    if errors:
        raise RuntimeError(
            f"Glue stop request failed: {errors}"
        )

    print(
        f"Stop requested for {alias}: {active_ids}"
    )

    return active_ids


def enforce_recovery_deadlines(logical_id):
    recovery = get_state(
        logical_id,
        "RECOVERY#1",
    )

    if (
        not recovery
        or recovery["status"] != "RECOVERY_RUNNING"
    ):
        return None

    plan = read_plan(logical_id)

    if (
        plan.get("logical_workflow_id") != logical_id
        or plan.get("recovery_request_id")
        != recovery.get("recovery_request_id")
    ):
        raise RuntimeError(
            "Recovery plan identity mismatch"
        )

    started = datetime.fromisoformat(
        plan["original_workflow_started_at_utc"]
        .replace("Z", "+00:00")
    )

    request_id = recovery["recovery_request_id"]

    for alias in plan["recovery_jobs"]:
        state = get_state(
            logical_id,
            f"RECOVERY#1#JOB#{alias}",
        )

        if state and state["status"] == "SUCCEEDED":
            continue

        deadline = started + timedelta(
            minutes=STAGE_DEADLINES[alias]
        )

        if utc_now() >= deadline:
            # Stop every active recovery job for this
            # logical workflow before declaring failure.
            for recovery_alias in plan["recovery_jobs"]:
                stop_recovery_job(
                    logical_id,
                    recovery_alias,
                    request_id,
                )

            return fail_recovery(
                logical_id,
                f"Recovery deadline exceeded: {alias}",
            )

    return None


# ============================================================
# GUARDED RECOVERY ADVANCEMENT
# ============================================================

def advance_recovery(logical_id):
    reconcile_recovery_reservation(
        logical_id
    )

    deadline_result = enforce_recovery_deadlines(
        logical_id
    )

    if deadline_result is not None:
        return deadline_result

    result = _original_advance_recovery(
        logical_id
    )

    if result.get("status") == "RECOVERY_FAILED":
        recovery = get_state(
            logical_id,
            "RECOVERY#1",
        )

        if recovery:
            for alias in JOB_NAMES:
                stop_recovery_job(
                    logical_id,
                    alias,
                    recovery["recovery_request_id"],
                )

    return result


# ============================================================
# EVENTBRIDGE MONITORING
# ============================================================

def monitor_active_recoveries(context):
    results = []
    scan_arguments = {
        "FilterExpression": (
            "SK = :record AND "
            "(#status = :reserved "
            "OR #status = :running)"
        ),
        "ExpressionAttributeNames": {
            "#status": "status",
        },
        "ExpressionAttributeValues": {
            ":record": "RECOVERY#1",
            ":reserved": "RECOVERY_RESERVED",
            ":running": "RECOVERY_RUNNING",
        },
    }

    while True:
        response = table.scan(
            **scan_arguments
        )

        for item in response.get("Items", []):
            if len(results) >= MAX_MONITOR_WORKFLOWS:
                return {
                    "status": "MONITOR_BATCH_COMPLETE",
                    "results": results,
                }

            if (
                context is not None
                and context.get_remaining_time_in_millis()
                < 30000
            ):
                return {
                    "status": "MONITOR_TIME_LIMIT",
                    "results": results,
                }

            logical_id = item["logical_workflow_id"]

            try:
                with controller_lock(logical_id):
                    result = advance_recovery(
                        logical_id
                    )

                results.append(result)

            except ControllerLockUnavailable:
                results.append({
                    "logical_workflow_id": logical_id,
                    "status": "CONTROLLER_BUSY",
                })

            except Exception as exc:
                print(
                    f"Monitoring error for "
                    f"{logical_id}: {exc}"
                )

                results.append({
                    "logical_workflow_id": logical_id,
                    "status": "MONITOR_ERROR",
                    "error": str(exc),
                })

        last_key = response.get(
            "LastEvaluatedKey"
        )

        if not last_key:
            break

        scan_arguments["ExclusiveStartKey"] = last_key

    return {
        "status": "MONITOR_COMPLETE",
        "results": results,
    }


# ============================================================
# FINAL LAMBDA ENTRY POINT
# ============================================================

def lambda_handler(event, context):
    action = event.get("action", "health")

    if action == "health":
        result = _original_lambda_handler(
            event,
            context,
        )

        result["controller_lock"] = "DYNAMODB"
        result["lock_duration_seconds"] = (
            CONTROLLER_LOCK_SECONDS
        )
        result["monitoring_supported"] = True

        return result

    if action == "monitor":
        return monitor_active_recoveries(
            context
        )

    if action == "status":
        return _original_lambda_handler(
            event,
            context,
        )

    if action not in {"recover", "advance"}:
        raise ValueError(
            f"Unsupported action: {action}"
        )

    logical_id = event.get(
        "logical_workflow_id"
    )

    validate_identifier(logical_id)

    try:
        with controller_lock(logical_id):
            if action == "recover":
                existing = get_state(
                    logical_id,
                    "RECOVERY#1",
                )

                if existing:
                    return advance_recovery(
                        logical_id
                    )

                return initiate_recovery(
                    logical_id
                )

            return advance_recovery(
                logical_id
            )

    except ControllerLockUnavailable:
        return {
            "status": "CONTROLLER_BUSY",
            "logical_workflow_id": logical_id,
        }