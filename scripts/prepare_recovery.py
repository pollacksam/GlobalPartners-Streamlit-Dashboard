
import ast
import hashlib
import json

from pathlib import Path


# ============================================================
# CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "prepared"

HELPER = ROOT / "recovery_authorization.py"

JOBS = [
    "globalpartners-rds-extraction",
    "globalpartners-silver-order-items",
    "globalpartners-silver-order-item-options",
    "globalpartners-gold-customer-metrics",
]

RECOVERY_ARGUMENTS = [
    "RECOVERY_MODE",
    "ORIGINAL_WORKFLOW_NAME",
    "ORIGINAL_WORKFLOW_RUN_ID",
    "RECOVERY_ATTEMPT",
    "RECOVERY_REQUEST_ID",
    "RECOVERY_AUTHORIZATION_PATH",
]

ORIGINAL_ARGUMENTS = (
    'optional_names = ["WORKFLOW_NAME", '
    '"WORKFLOW_RUN_ID", "LOGICAL_WORKFLOW_ID"]'
)

ORIGINAL_RESOLVER = (
    "workflow_name, workflow_run_id, logical_id, "
    "requires_assignment = resolve_identity(args, job_run_id)"
)


# ============================================================
# UTILITIES
# ============================================================

def digest(value):
    return hashlib.sha256(value).hexdigest()


def replace_once(source, old, new, description):
    count = source.count(old)

    if count != 1:
        raise RuntimeError(
            f"{description}: expected exactly one match, "
            f"found {count}"
        )

    return source.replace(old, new, 1)


def find_source(job_name):
    exact = ROOT / f"{job_name}.py"

    if exact.is_file():
        return exact

    candidates = sorted(
        ROOT.glob(f"{job_name}(*).py")
    )

    if len(candidates) != 1:
        raise RuntimeError(
            f"Cannot uniquely identify source for {job_name}: "
            f"{candidates}"
        )

    return candidates[0]


# ============================================================
# LOAD SHARED AUTHORIZATION HELPER
# ============================================================

helper_source = HELPER.read_text(
    encoding="utf-8-sig"
)

compile(
    helper_source,
    str(HELPER),
    "exec",
)

helper_tree = ast.parse(helper_source)

helper_functions = {
    node.name
    for node in helper_tree.body
    if isinstance(node, ast.FunctionDef)
}

required_functions = {
    "authorize_recovery",
    "resolve_recovery_identity",
    "validate_pinned_inputs",
}

if not required_functions.issubset(helper_functions):
    raise RuntimeError(
        "Recovery helper is missing required functions"
    )


# ============================================================
# PATCH GLUE SCRIPTS
# ============================================================

def prepare_job(job_name):
    source_path = find_source(job_name)

    original_bytes = source_path.read_bytes()

    source = original_bytes.decode(
        "utf-8-sig"
    ).replace("\r\n", "\n")

    compile(source, str(source_path), "exec")

    if "_recovery_namespace" in source:
        raise RuntimeError(
            f"Source already patched: {source_path.name}"
        )

    # Extend the existing optional Glue arguments.
    new_arguments = (
        ORIGINAL_ARGUMENTS
        + "\noptional_names += "
        + repr(RECOVERY_ARGUMENTS)
    )

    source = replace_once(
        source,
        ORIGINAL_ARGUMENTS,
        new_arguments,
        "Optional Glue arguments",
    )

    # Standardize Bronze argument parsing.
    if job_name == "globalpartners-rds-extraction":
        source = replace_once(
            source,
            'name for name in optional_names '
            'if f"--{name}" in sys.argv',
            'name for name in optional_names\n'
            '    if any(a == f"--{name}" or '
            'a.startswith(f"--{name}=") '
            'for a in sys.argv)',
            "Bronze argument parsing",
        )

    # Embed the helper in an isolated namespace so that
    # helper functions cannot overwrite existing ETL functions.
    embedded_helper = (
        "\n# BEGIN SHARED RECOVERY AUTHORIZATION\n"
        "_recovery_namespace = {\n"
        '    "__name__": "recovery_authorization"\n'
        "}\n"
        "exec(\n"
        f"    compile({helper_source!r},\n"
        '            "recovery_authorization.py", "exec"),\n'
        "    _recovery_namespace,\n"
        ")\n\n"
        "workflow_name, workflow_run_id, "
        "logical_id, requires_assignment = (\n"
        '    _recovery_namespace["resolve_recovery_identity"](\n'
        "        s3,\n"
        "        args,\n"
        "        job_run_id,\n"
        "        resolve_identity,\n"
        "    )\n"
        ")\n"
        "# END SHARED RECOVERY AUTHORIZATION\n"
    )

    source = replace_once(
        source,
        ORIGINAL_RESOLVER,
        embedded_helper,
        "Workflow identity integration",
    )

    # Validate the complete modified Python script.
    compile(
        source,
        f"{job_name}.py",
        "exec",
    )

    return {
        "job_name": job_name,
        "source_path": source_path,
        "source_sha256": digest(original_bytes),
        "prepared_bytes": source.encode("utf-8"),
    }


# ============================================================
# PREPARE ALL JOBS BEFORE WRITING ANY OUTPUT
# ============================================================

prepared_jobs = [
    prepare_job(job_name)
    for job_name in JOBS
]

OUTPUT.mkdir(
    parents=True,
    exist_ok=True,
)

manifest = {
    "metadata_schema_version": 1,
    "authorization_helper_sha256": digest(
        HELPER.read_bytes()
    ),
    "jobs": [],
}

for job in prepared_jobs:
    destination = (
        OUTPUT / f"{job['job_name']}.py"
    )

    destination.write_bytes(
        job["prepared_bytes"]
    )

    manifest["jobs"].append({
        "job_name": job["job_name"],
        "original_file": job["source_path"].name,
        "original_sha256": job["source_sha256"],
        "prepared_file": destination.name,
        "prepared_sha256": digest(
            destination.read_bytes()
        ),
        "syntax_validation": "PASSED",
    })

    print(
        f"PASSED: {destination.name}"
    )

manifest_path = OUTPUT / "preparation-manifest.json"

manifest_path.write_text(
    json.dumps(manifest, indent=2),
    encoding="utf-8",
)

print()
print("All four Glue scripts prepared successfully.")
print(f"Output directory: {OUTPUT}")
print(f"Preparation manifest: {manifest_path}")
print("Original scripts preserved.")
print("No AWS resources modified.")