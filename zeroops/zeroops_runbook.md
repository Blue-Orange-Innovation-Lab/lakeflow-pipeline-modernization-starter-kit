# ZeroOps Operational Runbook

Databricks Lakeflow Pipeline Modernization Starter Kit - Blue Orange Digital

## Overview

ZeroOps is an AI-assisted operations agent for Lakeflow DLT pipelines. It monitors pipeline health, classifies incidents, traces root causes through Unity Catalog lineage, and proposes fixes for human review.

**ZeroOps does NOT autonomously fix production pipelines.** In its default configuration, every proposed fix requires explicit human approval before it is applied. This runbook describes how to deploy ZeroOps safely with conservative defaults, how to operate it day-to-day, and how to gradually expand its autonomy as trust is established through a track record of correct proposals.

---

## Table of Contents

1. [Deployment Timeline](#deployment-timeline)
2. [Day 1 Setup](#day-1-setup)
3. [Week 1: Monitor-Only Mode](#week-1-monitor-only-mode)
4. [Week 2: Propose Mode](#week-2-propose-mode)
5. [Week 3-4: Selective Auto-Approval](#week-3-4-selective-auto-approval)
6. [Maturity Model](#maturity-model)
7. [Common Scenarios](#common-scenarios)
8. [Reviewing ZeroOps Proposals](#reviewing-zeroops-proposals)
9. [Auditing ZeroOps Actions](#auditing-zeroops-actions)
10. [Troubleshooting ZeroOps](#troubleshooting-zeroops)

---

## Deployment Timeline

| Phase | Duration | Mode | ZeroOps Behavior |
|-------|----------|------|-----------------|
| Day 1 | 1 day | Setup | Configure, connect, verify |
| Week 1 | 5-7 days | Monitor | Observe only. No proposals. Baseline learning. |
| Week 2 | 7 days | Propose | Propose fixes. All require human approval. |
| Week 3-4 | 14 days | Selective Auto-Approve | Low-risk retries may auto-approve after track record. |
| Month 2+ | Ongoing | Graduated Autonomy | Expand auto-approval based on category success rates. |

---

## Day 1 Setup

### Prerequisites

- Databricks workspace with Unity Catalog enabled
- Lakeflow DLT pipelines running in production
- A service principal for ZeroOps (`zeroops-agent-sp`)
- Notification channels configured (Slack webhook, email, optional PagerDuty)

### Step 1: Create the ZeroOps Service Principal

Create a dedicated service principal with minimal permissions. ZeroOps should have:

- **READ** access to production catalogs (to monitor pipelines and trace lineage)
- **READ/WRITE** access to its operational catalog (`ops_zeroops`)
- **READ/WRITE** access to the test catalog (`ops_zeroops_test`)
- **NO WRITE** access to production catalogs

```sql
-- Grant read access to production
GRANT USE CATALOG ON CATALOG prod TO `zeroops-agent-sp`;
GRANT USE SCHEMA ON CATALOG prod TO `zeroops-agent-sp`;
GRANT SELECT ON CATALOG prod TO `zeroops-agent-sp`;

-- Grant full access to ZeroOps operational catalog
CREATE CATALOG IF NOT EXISTS ops_zeroops;
GRANT ALL PRIVILEGES ON CATALOG ops_zeroops TO `zeroops-agent-sp`;

-- Grant full access to test catalog
CREATE CATALOG IF NOT EXISTS ops_zeroops_test;
GRANT ALL PRIVILEGES ON CATALOG ops_zeroops_test TO `zeroops-agent-sp`;
```

### Step 2: Deploy Configuration

Copy `zeroops_config.yml` to your Databricks workspace and customize:

1. Set `zeroops.mode` to `"monitor"` (Week 1 default)
2. Configure `monitoring.pipelines.include` with your production pipeline names
3. Set notification channel webhook URLs and email addresses
4. Verify `remediation_policy.global_settings.auto_remediation_enabled` is `false`

### Step 3: Run Test Environment Setup

Execute `test_environment_setup.py` as a Databricks notebook to verify the test environment infrastructure works:

```
Action: setup
prod_catalog: prod
test_catalog: ops_zeroops_test
pipeline_names: <one non-critical pipeline for testing>
```

Verify the shallow clone completed successfully, then clean up:

```
Action: cleanup
pipeline_names: <same pipeline>
```

### Step 4: Verify Notification Channels

Send a test notification through each configured channel:

- Slack: verify the webhook delivers to the correct channel
- Email: verify SMTP configuration and recipient routing
- PagerDuty (if enabled): verify routing key and severity mapping

### Step 5: Enable ZeroOps

Start the ZeroOps agent. In monitor mode, it will begin collecting baseline metrics but will not generate any proposals or alerts (except for P1 incidents, which always generate alerts regardless of mode).

---

## Week 1: Monitor-Only Mode

**Goal:** Let ZeroOps learn baseline pipeline behavior without taking any action.

### What ZeroOps Does

- Polls pipeline health at the configured interval (default: 60 seconds)
- Collects execution duration, row count, and error metrics
- Builds baseline performance profiles for each pipeline
- Traces Unity Catalog lineage to map pipeline dependencies
- Logs all observations to the `ops_zeroops.agent_metadata` schema

### What ZeroOps Does NOT Do

- Does not propose fixes
- Does not send alerts (except P1 critical incidents)
- Does not create test environments
- Does not modify any pipeline configuration

### What to Watch For

Review the ZeroOps operational dashboard daily to verify:

1. **Coverage**: All expected pipelines appear in the monitoring scope
2. **Baseline accuracy**: Duration and row count baselines are reasonable
3. **Lineage mapping**: Dependency graphs are correctly traced
4. **False signals**: Note any pipeline states that ZeroOps misinterprets

### End of Week 1 Checklist

- [ ] All production pipelines are being monitored
- [ ] Baseline metrics are stable and reasonable
- [ ] Lineage dependency graph is accurate
- [ ] No false positive P1 alerts were generated
- [ ] Team is comfortable with ZeroOps observation data

If all items pass, proceed to Week 2 by changing `zeroops.mode` to `"propose"`.

---

## Week 2: Propose Mode

**Goal:** ZeroOps begins proposing fixes for detected incidents. Every proposal requires human approval.

### Configuration Change

```yaml
zeroops:
  mode: "propose"

remediation_policy:
  global_settings:
    auto_remediation_enabled: false  # Keep this false
```

### What Changes

- ZeroOps now generates fix proposals when it detects failures
- Proposals are validated in the test environment before presentation
- Notifications include the proposed fix, test validation results, and lineage trace
- Engineers review proposals and approve or reject them

### Approval Workflow

1. ZeroOps detects a pipeline failure
2. ZeroOps classifies the incident (severity, failure type)
3. ZeroOps traces root cause via Unity Catalog lineage
4. ZeroOps proposes a fix and creates a test environment
5. ZeroOps validates the fix against the test environment
6. Notification sent to the appropriate team with:
   - Incident summary
   - Root cause analysis
   - Proposed fix details
   - Test validation results (pass/fail)
   - Approval link
7. Engineer reviews and approves or rejects
8. If approved, ZeroOps applies the fix via the pipeline's execution context
9. ZeroOps monitors the pipeline for regression after the fix

### What to Track

- **Proposal accuracy**: What percentage of proposals would have been correct?
- **False positives**: How many proposals were unnecessary?
- **Missed incidents**: Did ZeroOps miss any failures that required manual intervention?
- **Proposal quality**: Are the proposed fixes appropriate and well-explained?

### End of Week 2 Checklist

- [ ] At least 10 proposals have been reviewed by the team
- [ ] Proposal accuracy rate is above 80%
- [ ] False positive rate is below 20%
- [ ] No proposals caused unintended side effects when approved
- [ ] Team is comfortable with the proposal quality

---

## Week 3-4: Selective Auto-Approval

**Goal:** Begin allowing low-risk fix types to auto-approve after establishing a track record.

### Eligibility Criteria for Auto-Approval

A fix type may be promoted to auto-approval **only** when all of the following are true:

1. At least 10 proposals of that type have been reviewed and approved
2. Zero proposals of that type were rejected due to correctness issues
3. Zero approved proposals of that type caused regression
4. The fix type is classified as "low" risk
5. The team has explicitly voted to enable auto-approval for that type

### First Candidate: Retry Transient Failures

The lowest-risk fix type is retrying a pipeline after a transient infrastructure error (spot instance loss, brief network interruption, temporary API throttle). To enable:

```yaml
remediation_policy:
  global_settings:
    auto_remediation_enabled: true  # Enable the master switch
    max_auto_remediations_per_hour: 5  # Start with a tight limit

  fix_types:
    retry_transient_failure:
      requires_approval: false  # Auto-approve this type
      risk_level: "low"
      max_retries: 2  # Maximum retries before escalating to human
      backoff_minutes: [5, 15]  # Exponential backoff between retries
```

### Safety Rails

Even with auto-approval enabled, these safety mechanisms remain active:

- **Max auto-remediations per hour**: Hard cap prevents runaway retry loops
- **Cooldown between attempts**: Minimum 30 minutes between remediations on the same pipeline
- **Test validation required**: Every fix is still validated in the test environment first
- **Audit logging**: Every auto-approved fix is logged with full context
- **Instant revoke**: Setting `auto_remediation_enabled: false` immediately stops all auto-approvals

### Do NOT Auto-Approve These in Week 3-4

The following fix types remain human-approval-only regardless of track record:

- **checkpoint_reset**: Risk of data loss or replay
- **schema_evolution_allow**: Requires understanding of downstream impact
- **permission_grant**: Security-sensitive operation
- **rollback_pipeline_version**: May revert intentional changes
- **dq_rule_adjust**: Requires data steward judgment

---

## Maturity Model

ZeroOps trust is earned gradually, measured in months, not days.

### Level 1: Observer (Week 1)

- ZeroOps monitors only
- No proposals, no actions
- Building baseline understanding

### Level 2: Advisor (Week 2)

- ZeroOps proposes fixes
- All require human approval
- Engineers review every proposal

### Level 3: Trusted Assistant (Month 1-2)

- Low-risk retries auto-approved
- Medium-risk proposals require single-engineer approval
- High-risk proposals require senior engineer approval
- Weekly review of auto-approval track record

### Level 4: Reliable Operator (Month 3-6)

- Low and medium-risk fixes auto-approved (with proven track record)
- High-risk proposals require approval
- Critical fixes always require approval
- Monthly review of auto-approval categories

### Level 5: Trusted Autonomy (Month 6+)

- Most fix types auto-approved based on category track records
- Human approval only for novel failure modes and critical operations
- Continuous monitoring of proposal accuracy
- Immediate revocation if accuracy drops below threshold

**Advancement criteria between levels:**

- Minimum time at each level (cannot skip)
- Accuracy threshold maintained (>95% for auto-approved categories)
- Zero regression incidents caused by auto-approved fixes
- Explicit team sign-off to advance

---

## Common Scenarios

### Schema Evolution

**Symptoms:** Pipeline fails with `AnalysisException: cannot resolve column` or `DELTA_SCHEMA_CHANGE_SINCE_ANALYSIS`.

**ZeroOps behavior:**
1. Detects schema mismatch between source and pipeline expectation
2. Analyzes the schema diff (columns added, removed, type changed)
3. Classifies the change as additive (low risk) or breaking (high risk)
4. For additive changes: proposes enabling schema evolution merge mode
5. For breaking changes: proposes a column mapping transformation
6. Validates the proposal in the test environment

**Human review focus:**
- Is the schema change intentional (upstream migration) or accidental?
- Are downstream consumers prepared for the schema change?
- Does the proposed mapping preserve data semantics?

### Source Unavailable

**Symptoms:** Pipeline fails with connection errors, HTTP 5xx, or access denied to external locations.

**ZeroOps behavior:**
1. Detects source connectivity failure
2. Checks if the source is in a planned maintenance window
3. Verifies source endpoint health via connectivity probe
4. If transient: proposes retry with exponential backoff
5. If backup source configured: proposes failover
6. Notifies source system owner

**Human review focus:**
- Is the outage expected or unexpected?
- Has the source system owner been contacted?
- Is failover to a backup source acceptable (potential data gaps)?

### Data Quality Violation

**Symptoms:** DLT expectations report violations. Pipeline may continue (EXPECT, EXPECT_OR_DROP) or fail (EXPECT_OR_FAIL).

**ZeroOps behavior:**
1. Identifies which expectations were violated
2. Samples violating records (up to 100 rows) for review
3. Traces upstream lineage to find the source of bad data
4. If source issue: notifies upstream pipeline owner
5. If threshold issue: analyzes historical violation rates and proposes threshold adjustment

**Human review focus:**
- Is the data genuinely bad, or has the distribution shifted legitimately?
- Should violating records be quarantined or dropped?
- Does the expectation threshold need adjustment?

### Compute Timeout

**Symptoms:** Pipeline exceeds timeout or cluster terminates before completion.

**ZeroOps behavior:**
1. Analyzes execution plan from Spark UI metrics
2. Compares current data volume to historical baseline
3. Checks for data skew in partition sizes
4. Proposes increased timeout, cluster scaling, or query optimization

**Human review focus:**
- Is the data volume increase expected (seasonal, one-time load)?
- Is the cluster right-sized for the workload?
- Are there query optimization opportunities?

### Out of Memory

**Symptoms:** `OutOfMemoryError`, `ExecutorLostFailure`, or container killed by YARN.

**ZeroOps behavior:**
1. Analyzes memory usage profile from cluster metrics
2. Identifies skewed partitions or large broadcast variables
3. Proposes cluster upsize (larger node type or more workers)
4. Proposes repartitioning strategy if skew detected

**Human review focus:**
- Is the OOM caused by a data skew or an undersized cluster?
- Is the proposed cluster size cost-appropriate?
- Can the query be optimized to reduce memory pressure?

### Permission Denied

**Symptoms:** `PERMISSION_DENIED`, `AccessDeniedException`, or `INSUFFICIENT_PRIVILEGES`.

**ZeroOps behavior:**
1. Identifies the exact permission missing (SELECT, USE SCHEMA, MODIFY, etc.)
2. Identifies the principal that needs the grant
3. Checks audit log for recent permission revocations
4. Drafts the GRANT statement for security admin review

**Human review focus:**
- Was the permission intentionally revoked?
- Does the grant follow the principle of least privilege?
- Should the grant be scoped more narrowly?

### Checkpoint Corruption

**Symptoms:** `Failed to read checkpoint`, `OffsetOutOfRangeException`, or streaming query exceptions referencing checkpoints.

**ZeroOps behavior:**
1. Identifies the last valid checkpoint offset
2. Assesses data loss risk from a checkpoint reset
3. Checks downstream tables for idempotency (can they handle replay?)
4. Proposes checkpoint reset to a specific offset with data loss assessment

**Human review focus:**
- What is the acceptable data loss window?
- Are downstream consumers idempotent (can they handle replayed records)?
- Should the checkpoint be reset to a specific offset or to the beginning?

### Dependency Failure

**Symptoms:** Input tables are stale, upstream pipeline in FAILED state, or data freshness SLA violated.

**ZeroOps behavior:**
1. Traces upstream dependencies via Unity Catalog lineage
2. Checks upstream pipeline status and recent run history
3. If upstream is being remediated: proposes wait-and-retry
4. If upstream is not being addressed: notifies upstream pipeline owner
5. If this pipeline can tolerate stale data: proposes running with a freshness warning

**Human review focus:**
- Is the upstream failure being actively remediated?
- Can this pipeline tolerate stale input data?
- Should downstream consumers be notified of potential delays?

---

## Reviewing ZeroOps Proposals

When you receive a ZeroOps proposal notification, review it using this checklist:

### Before Approving

1. **Read the incident summary.** Does ZeroOps correctly identify the failure?
2. **Check the root cause analysis.** Does the lineage trace make sense?
3. **Review the proposed fix.** Is it the right fix for this failure type?
4. **Check the test validation results.** Did the fix pass in the test environment?
5. **Consider side effects.** Could this fix break downstream consumers?
6. **Check timing.** Is now a good time to apply this fix (not during peak hours)?

### Approval Options

- **Approve**: ZeroOps applies the fix and monitors for regression
- **Approve with modifications**: Provide alternative parameters (e.g., different cluster size)
- **Reject**: ZeroOps does not apply the fix; incident escalates to the next tier
- **Defer**: Hold the proposal for later review (sets a reminder)

### After Approving

- Monitor the pipeline for 15-30 minutes after the fix is applied
- Verify the pipeline completes successfully
- Check downstream consumers for any unexpected impact
- If the fix causes regression, use the ZeroOps rollback feature

---

## Auditing ZeroOps Actions

All ZeroOps actions are logged to Unity Catalog system tables for audit and compliance.

### Where to Find Audit Data

```sql
-- All ZeroOps events in the last 24 hours
SELECT *
FROM ops_zeroops.agent_metadata.events
WHERE event_time > CURRENT_TIMESTAMP() - INTERVAL 24 HOURS
ORDER BY event_time DESC;

-- All proposals and their outcomes
SELECT
    incident_id,
    pipeline_name,
    failure_type,
    proposed_fix,
    test_validation_result,
    approval_status,
    approved_by,
    fix_applied_at,
    regression_detected
FROM ops_zeroops.agent_metadata.proposals
ORDER BY created_at DESC;

-- Auto-approved fixes (once selective auto-approval is enabled)
SELECT *
FROM ops_zeroops.agent_metadata.proposals
WHERE approval_status = 'auto_approved'
ORDER BY created_at DESC;
```

### Key Audit Questions

- **What did ZeroOps do?** Query the events table for a full timeline.
- **Who approved what?** The proposals table tracks approver identity and timestamp.
- **Did any fix cause regression?** Filter proposals where `regression_detected = true`.
- **What is the auto-approval track record?** Aggregate by fix type and outcome.

### Unity Catalog Lineage Integration

ZeroOps root cause traces are linked to Unity Catalog lineage graphs. To view the lineage context for an incident:

```sql
SELECT
    incident_id,
    lineage_trace_json,
    root_cause_table,
    root_cause_column,
    upstream_pipeline
FROM ops_zeroops.agent_metadata.lineage_traces
WHERE incident_id = '<incident_id>';
```

---

## Troubleshooting ZeroOps

### ZeroOps Agent Not Responding

**Symptoms:** No new events in the events table, no health check entries.

**Steps:**
1. Check the ZeroOps compute cluster status in the Databricks workspace
2. Verify the service principal token has not expired
3. Check the cluster driver logs for errors
4. Restart the ZeroOps agent job if the cluster is healthy

### False Positives (Too Many Alerts)

**Symptoms:** ZeroOps generates alerts for normal pipeline behavior.

**Steps:**
1. Review the baseline metrics: are the thresholds too tight?
2. Adjust `monitoring.thresholds` in `zeroops_config.yml`:
   - Increase `duration_multiplier` (e.g., from 2.0 to 3.0)
   - Increase `row_count_deviation_fraction` (e.g., from 0.5 to 0.7)
   - Increase `freshness_staleness_minutes`
3. Check if seasonal patterns are causing false positives (month-end, quarter-end)
4. Add alert suppression rules for known noisy pipelines

### Missed Incidents (False Negatives)

**Symptoms:** Pipeline failures occur but ZeroOps does not detect them.

**Steps:**
1. Verify the pipeline is in the `monitoring.pipelines.include` list
2. Check that the pipeline is not excluded by an exclude pattern
3. Verify the health check interval is frequent enough
4. Check if a maintenance window or suppression rule is active
5. Review the events table for any detection entries that were suppressed

### Test Environment Failures

**Symptoms:** ZeroOps cannot validate fixes because the test environment setup fails.

**Steps:**
1. Run `test_environment_setup.py` with action `validate` to check test schema health
2. Verify the ZeroOps service principal has permissions on the test catalog
3. Check if the test catalog has sufficient storage quota
4. Run `cleanup_all_expired` to remove stale test schemas
5. Check Databricks cluster logs for shallow clone errors

### Proposal Quality Issues

**Symptoms:** ZeroOps proposals are incorrect, incomplete, or inappropriate.

**Steps:**
1. Review the incident classification: is the failure type correctly identified?
2. Check the lineage trace: is ZeroOps looking at the right upstream dependencies?
3. Verify the runbook link in `incident_routing.yml` points to the correct section
4. If a specific fix type consistently produces bad proposals, review the detection signals
5. File a ticket to improve the proposal logic for that failure type

### High Auto-Remediation Rate

**Symptoms:** After enabling selective auto-approval, ZeroOps is applying too many fixes.

**Steps:**
1. Check `max_auto_remediations_per_hour` in `zeroops_config.yml`
2. Reduce the limit or temporarily set `auto_remediation_enabled: false`
3. Review which fix types are auto-approved and whether they should be
4. Check for retry storms (same pipeline failing and being retried repeatedly)
5. Verify the `cooldown_between_attempts_minutes` is set appropriately

---

## Appendix: Configuration Reference

| Setting | Default | Description |
|---------|---------|-------------|
| `zeroops.mode` | `monitor` | Agent mode: monitor, propose, auto_approve_selective |
| `auto_remediation_enabled` | `false` | Master switch for auto-remediation |
| `max_auto_remediations_per_hour` | `0` | Hard cap on auto-approved fixes per hour |
| `cooldown_between_attempts_minutes` | `30` | Minimum gap between fix attempts on same pipeline |
| `require_test_validation` | `true` | Require test env validation before any fix |
| `health_check_seconds` | `60` | Pipeline health poll interval |
| `duration_multiplier` | `2.0` | Alert when duration exceeds Nx P95 baseline |
| `row_count_deviation_fraction` | `0.5` | Alert when row count deviates >50% from baseline |
| `freshness_staleness_minutes` | `120` | Alert when target table not updated in N minutes |
| `dedup_window_minutes` | `15` | Suppress duplicate notifications within window |
| `cleanup_after_hours` | `24` | Auto-drop test schemas older than N hours |
