# GlobalPartners — Operational Runbook

## 1. Scope and prerequisites

This runbook covers the deployed SQL Server → Glue → S3 → Streamlit platform and its checkpoint recovery controller. Normal refreshes and recovery initiation are manual. Use an authorized AWS CLI profile in the deployment region. Do not run production commands with dummy test credentials. Keep local deployment receipts, backups, credentials and recovery utilities containing environment-specific configuration outside the public repository.

Examples use Windows PowerShell. Replace placeholders with the actual resource identifiers from the private deployment receipts before running commands. Do not start RDS, launch a workflow, detach policies or push code without operator approval.

```powershell
$Region = "us-east-1"
$Instance = "<RDS instance identifier>"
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

## 2. Normal refresh

1. Confirm no original workflow or recovery attempt is active. Review Glue workflow runs, job runs and recovery state. Coordinate with other operators to prevent concurrent launches.
2. If RDS is stopped, obtain approval to start it. Wait for availability and confirm the database connection before starting extraction.
3. Initiate the Glue workflow once. Bronze must succeed before the parallel Silver jobs; both Silver jobs must succeed before Gold.
4. Check individual job statuses, not only the overall workflow status. Inspect CloudWatch logs and failure notifications as needed.
5. Verify the published Gold manifest and its upstream lineage, then refresh Streamlit and exercise all four dashboard sections.
6. Stop RDS when no extraction or SQL Server work remains.

```powershell
aws rds start-db-instance --db-instance-identifier $Instance --region $Region
# Check the previous command's exit code before continuing.
aws rds wait db-instance-available --db-instance-identifier $Instance --region $Region
# Confirm availability and connectivity before launching.
aws glue start-workflow-run --name $Workflow --region $Region
```

Record the returned workflow run ID. Do not blindly retry a launch if the response is ambiguous; inspect existing runs first.

## 3. Safe RDS shutdown

RDS can be stopped without interrupting reads from the published S3 release. Check workflow and recovery activity separately; the following script checks job activity but cannot prevent another operator from starting work concurrently. Run only after coordinating a quiet maintenance window.

```powershell
$ErrorActionPreference = "Stop"
foreach ($Job in $Jobs) {
    $Count = aws glue get-job-runs --job-name $Job --region $Region `
        --query "length(JobRuns[?contains(['STARTING','RUNNING','STOPPING','WAITING'], JobRunState)])" --output json
    if ($LASTEXITCODE -ne 0 -or "$Count".Trim() -notmatch '^\d+$') {
        throw "Unable to verify $Job"
    }
    if ([int]$Count -gt 0) { throw "Active job: $Job" }
}
$Status = aws rds describe-db-instances --db-instance-identifier $Instance `
    --region $Region --query "DBInstances[0].DBInstanceStatus" --output text
if ($LASTEXITCODE -ne 0) { throw "Unable to verify RDS" }
if ($Status -eq "stopped") { Write-Host "Already stopped"; return }
if ($Status -ne "available") { throw "Unexpected state: $Status" }
if ((Read-Host "Confirm no active workflow, recovery or SQL work. Type STOP") -cne "STOP") {
    throw "Cancelled"
}
aws rds stop-db-instance --db-instance-identifier $Instance --region $Region
if ($LASTEXITCODE -ne 0) { throw "Stop request failed; inspect status" }
$Deadline = (Get-Date).AddMinutes(30)
do {
    Start-Sleep -Seconds 20
    $Status = aws rds describe-db-instances --db-instance-identifier $Instance `
        --region $Region --query "DBInstances[0].DBInstanceStatus" --output text
    if ($LASTEXITCODE -ne 0) { throw "Status check failed; inspect RDS" }
    Write-Host "RDS: $Status"
    if ($Status -eq "stopped") { break }
} while ((Get-Date) -lt $Deadline)
if ($Status -ne "stopped") { throw "Shutdown not confirmed; inspect RDS before retrying" }
Write-Host "RDS SHUTDOWN: PASSED"
```

This uses direct polling rather than the previously unsuccessful CLI stopped waiter. It is a proposed replacement procedure, not a newly live-tested script. AWS automatically restarts stopped RDS instances after seven days. Check status then and stop again only if safe. Storage and backup charges may continue.

## 4. Failure recovery

### Eligibility and initiation

- Inspect the original workflow and every job run. A workflow can be terminal even when a constituent job was stopped or a downstream job never started.
- Allow native retry handling to finish. The controller permits at most one recovery attempt per logical workflow, in addition to the configured native retry.
- Require a valid committed Bronze assignment and terminal original workflow. If Bronze never committed, investigate extraction and plan a new normal refresh instead of attempting selective recovery.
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

Check release identity, publication time, all eight dataset manifests, exact versioned paths, record counts and shared Bronze lineage across Silver inputs. Gold manifests reference immutable execution-specific Parquet locations; legacy per-dataset pointers are not a substitute for the release pointer. Compare counts to the source and expected transformations, not permanently fixed historical counts.

| Symptom | First checks |
| --- | --- |
| Bronze connection failure | RDS status, network access, Glue connection, secret configuration |
| Silver or Gold failure | Job logs, committed inputs, schema and data quality |
| Recovery authorization error | Original workflow identity, plan/binding metadata, expiry and hashes |
| Dashboard access denied | Dedicated IAM policy, configured region, credentials and exact manifest paths |
| Dashboard stale | Publication timestamp, Gold completion, Streamlit cache and deployment status |
| Count mismatch | Release manifest and actual Parquet row counts; do not publish or bypass validation |

Reboot Streamlit after permission or deployment changes when a fresh read is required. Verify Customer Analytics, Sales & Revenue, Restaurant Performance, and Data Quality & Diagnostics. Customer-level metrics exclude null user IDs; sales metrics retain their revenue. Anomaly filtering is analytical, not destructive source cleanup.

## 6. Configuration and retention baseline

| Component | Validated configuration |
| --- | --- |
| RDS | SQL Server Express, db.t3.micro, 200 GB gp3, single AZ, seven-day backups |
| Glue | Two G.1X workers, 30-minute timeout, one retry, bookmarks disabled |
| Glue versions | Bronze 5.0; Silver and Gold 6.0 |
| Lambda | Python 3.12, 256 MB, 120-second timeout |
| DynamoDB | On-demand capacity, deletion protection enabled |
| EventBridge | Active recovery monitor every minute |
| S3 | Versioning enabled; abort incomplete multipart uploads after seven days |
| Legacy Bronze/Silver | Noncurrent versions expire after 90 days |
| Versioned releases and recovery metadata | No automatic expiration |
| CloudWatch | Job and Lambda logs 90 days; Glue session logs 30 days |

Do not apply blanket expiration to versioned dataset prefixes or `gold/current.json`. Future cleanup must preserve the current release, at least three previous successful Gold releases, their complete upstream dependencies and all active or eligible recovery inputs. Treat this as a proposed retention floor, not an implemented deletion policy. Keep recovery metadata; require explicit review before deleting any unreferenced dataset, even after a proposed 30-day grace period. Actual AWS bills have not been audited.

## 7. IAM and rollback

The Streamlit user needs GetObject on `gold/current.json` and the Bronze/Silver/Gold versioned prefixes, plus ListBucket restricted to those prefixes. It does not need write access. Legacy managed read access was detached rather than deleted; dashboard functionality was confirmed afterward. Retain the private policy backup. Detachment was verified during the final audit.

If new permission errors arise, inspect the specific denied action first. If needed, reattach the exact backed-up legacy managed policy to the dedicated Streamlit user, then reboot and verify the dashboard. Do not modify other users or Glue/Lambda roles. Remove temporary restored access after resolving the issue.

For Glue script rollback, use the private configuration backup and rollback manifest, verify script locations and recovery compatibility, and obtain approval before changing job configuration. For application rollback, review and revert the affected Git commit, pass CI, then redeploy. Do not manually overwrite the Gold current pointer: publication ordering and lineage must be preserved. A controlled data-release rollback procedure has not been validated.

## 8. CI/CD and final acceptance

Run compilation, the 36 mocked recovery unit tests and dependency checks in a clean Python 3.14 environment. See README for setup. The preparation utility was relocated into `scripts/`; its relocated runtime behavior still requires verification before reuse. Deployment utilities and environment-specific receipts remain private. Review staged files for secrets before committing. Push only with approval and verify GitHub Actions and the live Streamlit deployment.

Final read-only audit: confirm RDS stopped, Glue configuration unchanged, no active jobs or unresolved recovery attempts, valid current release, S3 lifecycle rules, log retention, active monitor, DynamoDB protection and Streamlit IAM policy attachment state. Verify all four dashboard sections and record the audit results. Historical normal and recovery tests passed 36 unit tests and 39 live recovery checks; these are not substitutes for current status checks.

## 9. Known limitations

- Manual normal refresh and recovery initiation; no automatic discovery of all original workflow failures.
- Recovery depends on a committed Bronze checkpoint and cannot repair an uncommitted extraction by itself.
- Controller deadlines and ambiguous launches can require operator reconciliation; stop requests are asynchronous and failed attempts may need cleanup outside the monitor.
- No exclusive lock prevents a new workflow during RDS shutdown; coordinate operators.
- Historical dataset cleanup and controlled data-release rollback are deferred; no full disaster recovery exercise or actual billing audit has been completed.
- The final read-only operational audit passed on December 21, 2026. Actual billing and full disaster recovery remain outside its scope.

## Final Operational Validation

The final read-only production audit was completed on December 21, 2026.

| Validation Metric | Result |
| --- | --- |
| Production audit sections | 11/11 passed |
| Automated recovery unit tests | 36/36 passed |
| Historical live recovery checks | 39/39 passed |
| Gold dataset record count matches | 8/8 |
| Gold manifest record count discrepancies | 0 |
| Active Glue executions | 0 |
| Unresolved recovery attempts | 0 |
| Streamlit dashboard sections validated | 4/4 |
| RDS shutdown | Confirmed |
| S3 lifecycle and log retention | Verified |
| Streamlit least-privilege access | Verified |

The production dashboard remains functional while the source RDS
instance is stopped. Recovery infrastructure remains enabled, and
published versioned datasets remain available for analytics.
