# GlobalPartners — Operational Runbook

## 1. Scope and prerequisites

This runbook covers the deployed archived S3 source → Glue → S3 → Streamlit platform and its checkpoint recovery controller. Normal replays and recovery initiation are manual. Use an authorized AWS CLI profile in the deployment region. Do not run production commands with dummy test credentials. Keep local deployment receipts, backups, credentials and recovery utilities containing environment-specific configuration outside the public repository.

Examples use Windows PowerShell. Replace placeholders with the actual resource identifiers from the private deployment receipts before running commands. Do not restore or provision RDS, launch a workflow, change policies or push code without operator approval.

```powershell
$Region = "us-east-1"
$Workflow = "<Glue workflow name>"
$Bucket = "<S3 bucket name>"
$Controller = "<recovery Lambda name>"
$Jobs = @(
    "globalpartners-rds-extraction",
    "globalpartners-silver-order-items",
    "globalpartners-silver-order-item-options",
    "globalpartners-gold-customer-metrics"
)
```

## 2. Normal replay

1. Confirm no original workflow or recovery attempt is active. Coordinate with other operators to prevent concurrent launches.
2. Confirm the Bronze job points to the version-pinned S3 replay script and has no SQL Server connection. Preserve the pinned archive and its source receipt.
3. Initiate the existing Glue workflow once. Bronze must succeed before parallel Silver jobs; both Silver jobs must succeed before Gold.
4. Verify individual job outcomes, the new Bronze release and archived-source identity, Gold lineage and expected record counts. Inspect CloudWatch logs and failure notifications as needed.
5. Refresh Streamlit and exercise all four dashboard sections.

```powershell
aws glue start-workflow-run --name $Workflow --region $Region
```

Record the returned workflow run ID. Do not blindly retry an ambiguous launch. Inspect existing runs first. Replay regenerates releases from a fixed historical archive; it does not acquire new transactions or require a database.

## 3. Archived source and database disaster recovery

The validated source is a pinned Bronze release of 60 Parquet files: date_dim (365 rows), order_items (203,519 rows) and order_item_options (193,017 rows). The replay script reads specific S3 object versions, verifies SHA-256 hashes and sizes, validates staged and published counts, and publishes a new execution-specific release with archived-source lineage. Retain the archive manifest, object versions, hashes and private validation receipt. Do not replace the source with a mutable current pointer, expire its versions or edit pinned metadata to bypass integrity checks.

RDS was permanently deleted on December 29, 2026. Automated backups were removed; one encrypted manual snapshot was retained for database-level disaster recovery. The SQL Server connection and STS and Secrets Manager interface endpoints were removed; the S3 gateway endpoint remains. The legacy SQL Server secret was scheduled for deletion with a 30-day recovery window requested.

A database restore is not a normal workflow operation. If a database is needed in the future, obtain approval for a new instance restored from the retained manual snapshot, re-establish approved networking and credentials, and validate connectivity and data before adopting a new source. No live snapshot restore has been tested; restored resources can incur charges. Keep the snapshot and its encryption key available.

```powershell
aws rds describe-db-snapshots --db-snapshot-identifier "<retained snapshot identifier>" --region $Region
```

## 4. Failure recovery

### Eligibility and initiation

- Inspect the original workflow and every job run. A workflow can be terminal even when a constituent job was stopped or a downstream job never started.
- Allow native retry handling to finish. The controller permits at most one recovery attempt per logical workflow, in addition to the configured native retry.
- Require a valid committed Bronze assignment and terminal original workflow. If Bronze never committed, investigate replay integrity and plan a new normal replay instead of attempting selective recovery.
- Use the deployed controller's manual `recover` action with the original workflow identity, following the exact request schema in `recovery/recovery_controller.py` and the private deployment receipt. Do not guess payload field names or manually construct authorization records.
- Inspect the Lambda response and recovery state before retrying any ambiguous invocation. EventBridge advances active attempts every minute. The controller reuses committed successful upstream outputs and launches only necessary failed or missing jobs and dependencies.

### Safeguards

DynamoDB conditional state updates and locks coordinate recovery. S3 plans, authorizations, bindings and assignment metadata pin inputs to specific releases and SHA-256 hashes. Glue permissions protect controller-owned recovery metadata. Do not bypass these controls, reset attempt counters, edit assignments, or manually start recovery-mode jobs.

Configured limits include 30-minute Glue job timeouts, one controller recovery attempt, 30-minute authorization validity, five-minute binding wait, and recovery deadlines of 80/160/240 minutes. Consult the deployed controller for exact deadline semantics.

### Failure handling

If recovery fails, inspect the original and recovery job IDs, Lambda logs, DynamoDB state and S3 metadata. Stop requests are asynchronous: verify actual terminal job states. Do not assume a failed controller state means all Glue jobs have stopped. A late or ambiguous launch may require manual reconciliation; never blindly relaunch. Escalate unresolved lineage or authorization errors rather than modifying metadata. Preserve the last valid published release.

## 5. Release validation and troubleshooting

```powershell
aws s3 cp "s3://$Bucket/gold/current.json" - --region $Region
```

Check release identity, publication time, all eight dataset manifests, exact versioned paths, record counts and shared Bronze lineage across Silver inputs. Gold manifests reference immutable execution-specific Parquet locations; legacy per-dataset pointers are not a substitute for the release pointer. Compare counts to the pinned archive and expected transformations; an approved new source requires a new baseline.

| Symptom | First checks |
| --- | --- |
| Bronze replay failure | Pinned manifest and object versions, SHA-256 hashes, version-specific S3 read permissions, staging counts and Glue logs |
| Silver or Gold failure | Job logs, committed inputs, schema and data quality |
| Recovery authorization error | Original workflow identity, plan/binding metadata, expiry and hashes |
| Dashboard access denied | Dedicated IAM policy, configured region, credentials and exact manifest paths |
| Dashboard stale | Publication timestamp, Gold completion, Streamlit cache and deployment status |
| Count mismatch | Release manifest and actual Parquet row counts; do not publish or bypass validation |

Reboot Streamlit after permission or deployment changes when a fresh read is required. Verify Customer Analytics, Sales & Revenue, Restaurant Performance, and Data Quality & Diagnostics. Customer-level metrics exclude null user IDs; sales metrics retain their revenue. Anomaly filtering is analytical, not destructive source cleanup.

## 6. Configuration and retention baseline

| Component | Validated configuration |
| --- | --- |
| Source / RDS | Fixed S3 archive; RDS deleted; one encrypted manual snapshot retained |
| Legacy connectivity | SQL Server connection and two interface endpoints removed; S3 gateway endpoint retained |
| Glue | Two G.1X workers, 30-minute timeout, one retry, bookmarks disabled |
| Glue versions | Bronze 5.0; Silver and Gold 6.0 |
| Lambda | Python 3.12, 256 MB, 120-second timeout |
| DynamoDB | On-demand capacity, deletion protection enabled |
| EventBridge | Active recovery monitor every minute |
| S3 | Versioning enabled; abort incomplete multipart uploads after seven days |
| Legacy Bronze/Silver | Noncurrent versions expire after 90 days |
| Versioned releases and recovery metadata | No automatic expiration |
| CloudWatch | Job and Lambda logs 90 days; Glue session logs 30 days |

Do not apply blanket expiration to the pinned archive object versions, versioned dataset prefixes or `gold/current.json`. Future cleanup must preserve the current release, at least three previous successful Gold releases, their complete upstream dependencies and all active or eligible recovery inputs. Treat this as a proposed retention floor, not an implemented deletion policy. Keep recovery metadata; require explicit review before deleting any unreferenced dataset, even after a proposed 30-day grace period. Actual AWS bills have not been audited.

## 7. IAM and rollback

The Streamlit user needs GetObject on `gold/current.json` and the Bronze/Silver/Gold versioned prefixes, plus ListBucket restricted to those prefixes. It does not need write access. Legacy managed read access was detached rather than deleted; dashboard functionality was confirmed afterward. Retain the private policy backup. Detachment was verified during the final audit.

If new permission errors arise, inspect the specific denied action first. If needed, reattach the exact backed-up legacy managed policy to the dedicated Streamlit user, then reboot and verify the dashboard. Do not modify other users or Glue/Lambda roles. Remove temporary restored access after resolving the issue.

For Glue script rollback, use a known-good replay-compatible script and the private configuration backup, verify script locations and recovery compatibility, and obtain approval before changing job configuration. Do not restore the legacy SQL Server extraction configuration: its database and connection were removed. For application rollback, review and revert the affected Git commit, pass CI, then redeploy. Do not manually overwrite the Gold current pointer: publication ordering and lineage must be preserved. A controlled data-release rollback procedure has not been validated.

## 8. CI/CD and final acceptance

Run compilation, the 36 mocked recovery unit tests and dependency checks in a clean Python 3.14 environment. See README for setup. The preparation utility was relocated into `scripts/`; its relocated runtime behavior still requires verification before reuse. Deployment utilities and environment-specific receipts remain private. Review staged files for secrets before committing. Push only with approval and verify GitHub Actions and the live Streamlit deployment.

Final read-only audit: confirm RDS absent, the retained snapshot available, the Bronze replay script deployed without a SQL Server connection, no active jobs or unresolved recovery attempts, valid current release and pinned archive, S3 lifecycle rules, log retention, active monitor, DynamoDB protection and Streamlit IAM policy attachment state. Verify all four dashboard sections and record the audit results. Historical normal and recovery tests passed 36 unit tests and 39 live recovery checks; these are not substitutes for current status checks.

## 9. Known limitations

- Manual normal replay and recovery initiation; no automatic discovery of all original workflow failures.
- Recovery depends on a committed Bronze checkpoint and cannot repair an uncommitted replay by itself.
- Controller deadlines and ambiguous launches can require operator reconciliation; stop requests are asynchronous and failed attempts may need cleanup outside the monitor.
- No exclusive lock prevents all normal workflow launches during maintenance; coordinate operators.
- Historical dataset cleanup and controlled data-release rollback are deferred; no full disaster recovery exercise or actual billing audit has been completed.
- The December 21 operational audit and December 29 RDS-independent normal/recovery and decommissioning checks passed. Actual billing and a live database restore remain outside their scope.

## Final Operational Validation

The December 21, 2026 audit passed 11/11 production audit sections, 36/36 recovery unit tests and 39/39 live recovery checks. Subsequent validation on December 29 confirmed:

| Validation metric | Result |
| --- | --- |
| Archived Bronze source | 3 datasets, 60 files, 396,901 records |
| RDS-independent normal workflow | 4/4 jobs succeeded |
| Controlled recovery | RECOVERED; one attempt |
| Successful upstream jobs | Reused |
| Gold manifest record counts | 8/8 matched |
| Streamlit dashboard sections | 4/4 verified |
| RDS instance and automated backups | Deleted; none retained |
| Encrypted manual snapshot | Available; restore not tested |
| SQL Server connection and interface endpoints | Removed |
| Legacy SQL Server secret | Scheduled for deletion |

The published release remained intact after decommissioning and networking cleanup. Unit tests and live validations are historical evidence, not a substitute for verifying current state after changes.