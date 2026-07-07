# Lakeflow Designer Enablement Workshop

**Duration:** 4 hours (half-day)
**Audience:** Business analysts, reporting analysts, data-savvy domain experts
**Facilitator:** Blue Orange Digital -- Data Platform Team
**Format:** Instructor-led with hands-on labs

---

## Prerequisites

Before attending, participants must complete the following:

- [ ] Databricks workspace access confirmed (can log in to the workspace)
- [ ] Added to the appropriate `designer-analysts-{team}` Unity Catalog group
- [ ] Completed the Databricks "Data Engineering with Databricks" introductory module (30 min, self-paced)
- [ ] Familiarity with SQL SELECT statements (JOINs, GROUP BY, WHERE clauses)
- [ ] Laptop with a modern browser (Chrome, Edge, or Firefox)
- [ ] Bookmarked the workspace URL and verified single sign-on works

---

## Setup Checklist (Facilitator)

Before the workshop, the facilitator must verify:

- [ ] The `uc_permissions.py` notebook has been run in the **development** environment
- [ ] Sample datasets are loaded in the `enterprise` catalog dev clone
- [ ] The template gallery (`template_gallery.yml`) is deployed to the workspace
- [ ] Governance guardrails (`governance_guardrails.yml`) are active in the dev environment
- [ ] Each participant has a personal dev schema: `dev_sandbox.{username}_workshop`
- [ ] Cluster policy `designer-workshop` is configured with 2-worker autoscaling
- [ ] Screen sharing and projector are tested
- [ ] Printed quick-reference cards are available (pipeline naming conventions, approval workflow diagram)
- [ ] Slack channel `#designer-workshop-support` is created for live Q&A overflow

---

## Agenda Overview

| Time | Session | Format |
|------|---------|--------|
| 0:00 -- 1:00 | Introduction to Lakeflow Designer | Presentation + Live Demo |
| 1:00 -- 1:10 | Break | |
| 1:10 -- 2:10 | Hands-On Lab 1: Build Your First Pipeline | Guided Exercise |
| 2:10 -- 2:20 | Break | |
| 2:20 -- 3:20 | Governance, Quality, and the Approval Workflow | Presentation + Lab 2 |
| 3:20 -- 3:30 | Break | |
| 3:30 -- 4:00 | Advanced Patterns, Troubleshooting, and Q&A | Discussion + Demo |

---

## Hour 1: Introduction to Lakeflow Designer (0:00 -- 1:00)

### Learning Objectives

By the end of this session, participants will be able to:

1. Explain what Lakeflow Designer is and how it fits into the enterprise data platform
2. Navigate the Designer interface and identify key components
3. Describe the relationship between Designer pipelines, Delta Live Tables, and Unity Catalog

### Agenda

**0:00 -- 0:15 | Welcome and Context Setting**

- Introductions (facilitator and participants)
- Workshop goals and ground rules
- Where does Designer fit?
  - The data platform architecture: ingestion, transformation, serving
  - Designer's role: enabling analysts to build governed, production-quality pipelines without writing code
  - How Designer pipelines become Delta Live Tables under the hood
- What Designer is NOT: it is not a replacement for complex data engineering, streaming, or ML pipelines

**0:15 -- 0:35 | Live Demo: Designer Interface Walkthrough**

- Opening Designer from the Databricks workspace sidebar
- The canvas: sources, transformations, and sinks
- Connecting to a Unity Catalog source table
  - Browsing the catalog tree
  - Previewing data before adding to the pipeline
- Adding transformations
  - Filter rows
  - Select and rename columns
  - Join two tables
  - Aggregate with GROUP BY
- Configuring the output (sink) table
  - Selecting the target catalog and schema
  - Choosing append vs. overwrite
- Running the pipeline in development mode
  - Viewing the execution graph
  - Inspecting row counts at each stage
  - Reading error messages when something fails

**0:35 -- 0:50 | Architecture Deep Dive**

- How Designer pipelines are stored (as DLT pipeline JSON definitions)
- Unity Catalog integration: every table is registered, every column is tracked
- Lineage: how to trace data from source to output
  - Live demo: viewing lineage in the UC explorer
- Compute: cluster policies and how Designer pipelines share resources
- Scheduling: how pipelines move from ad-hoc runs to scheduled production jobs

**0:50 -- 1:00 | Q&A and Knowledge Check**

- Open questions from participants
- Quick poll: "On a scale of 1-5, how comfortable do you feel navigating the Designer interface?"

---

**1:00 -- 1:10 | Break**

---

## Hour 2: Hands-On Lab 1 -- Build Your First Pipeline (1:10 -- 2:10)

### Learning Objectives

By the end of this lab, participants will have:

1. Built a complete Designer pipeline from source to output
2. Used an approved template from the template gallery
3. Run the pipeline in development mode and verified results

### Lab Exercise: Daily Sales Report

**Scenario:** You are a reporting analyst on the operations team. Your manager needs a daily summary of sales by region and product category. You will use the `daily_reporting_aggregation` template to build this pipeline.

#### Step 1: Select a Template (5 min)

1. Open Lakeflow Designer from the workspace sidebar
2. Click **New Pipeline**
3. From the template gallery, select **daily_reporting_aggregation**
4. Review the template details:
   - Approved sources: `enterprise.raw_finance`, `enterprise.raw_operations`, `enterprise.curated_dimensions`
   - Output destination: `analytics.reporting`
   - Required expectations: row count, null-key check, freshness
5. Click **Use Template**

#### Step 2: Configure Sources (10 min)

1. From the source panel, add `enterprise.raw_operations.sales_transactions`
   - Click the table name to preview the first 100 rows
   - Note the columns: `transaction_id`, `transaction_date`, `region_id`, `product_category_id`, `amount`, `quantity`
2. Add a second source: `enterprise.curated_dimensions.dim_region`
   - Columns: `region_id`, `region_name`, `country`
3. Add a third source: `enterprise.curated_dimensions.dim_product_category`
   - Columns: `product_category_id`, `category_name`, `department`

#### Step 3: Build Transformations (20 min)

1. **Join sales to region dimension**
   - Drag a **Join** node onto the canvas
   - Connect `sales_transactions` and `dim_region`
   - Join condition: `sales_transactions.region_id = dim_region.region_id`
   - Join type: LEFT (to preserve all transactions even if region lookup fails)
   - Name this node: `sales_with_region`

2. **Join to product category dimension**
   - Drag another **Join** node
   - Connect `sales_with_region` and `dim_product_category`
   - Join condition: `sales_with_region.product_category_id = dim_product_category.product_category_id`
   - Join type: LEFT
   - Name this node: `sales_enriched`

3. **Filter to current reporting period**
   - Add a **Filter** node after `sales_enriched`
   - Condition: `transaction_date >= CURRENT_DATE - INTERVAL 30 DAYS`
   - Name this node: `recent_sales`

4. **Aggregate by region and category**
   - Add an **Aggregate** node
   - Group by: `region_name`, `category_name`, `transaction_date`
   - Aggregations:
     - `SUM(amount)` as `total_revenue`
     - `SUM(quantity)` as `total_units`
     - `COUNT(transaction_id)` as `transaction_count`
   - Name this node: `daily_sales_summary`

5. **Add a calculated column**
   - Add an **Add Column** node
   - Column name: `avg_order_value`
   - Expression: `total_revenue / transaction_count`
   - Name this node: `daily_sales_report`

#### Step 4: Configure Output (5 min)

1. Connect the final node to a **Sink** node
2. Target catalog: `analytics`
3. Target schema: `reporting`
4. Table name: `ops_daily_sales_report`
5. Write mode: **Overwrite** (full refresh for this exercise)
6. Name your pipeline: `ops_dsgnr_daily_sales_report`

#### Step 5: Run and Verify (15 min)

1. Click **Validate** -- the system checks your pipeline against governance guardrails
   - Verify: naming convention passes
   - Verify: all sources are in the approved list
   - Verify: output destination matches the template
2. Click **Run (Development)**
3. Observe the execution:
   - Watch each node turn green as it completes
   - Click on any node to see row counts and a data preview
4. When the run completes, navigate to **Unity Catalog > analytics > reporting > ops_daily_sales_report**
5. Preview the output table and verify:
   - Columns match your expectations
   - Row counts are reasonable
   - No null values in `region_name` or `category_name`

#### Step 6: Review Expectations (5 min)

1. In the pipeline view, click **Expectations**
2. Note the three mandatory expectations that were auto-attached:
   - `row_count_positive`: PASSED
   - `no_null_keys`: check the result
   - `freshness_check`: check the result
3. If any expectation shows a warning, discuss with the facilitator what it means

### Facilitator Notes

- Walk the room during Steps 3-5. Common issues:
  - Wrong join type selected (INNER instead of LEFT drops unmatched rows)
  - Aggregation columns misconfigured (forgetting to include `transaction_date` in GROUP BY)
  - Pipeline name not matching the convention (missing `ops_dsgnr_` prefix)
- If a participant finishes early, challenge them to add a second output that filters to only their region

---

**2:10 -- 2:20 | Break**

---

## Hour 3: Governance, Quality, and the Approval Workflow (2:20 -- 3:20)

### Learning Objectives

By the end of this session, participants will be able to:

1. Explain the governance guardrails and why they exist
2. Add custom data quality expectations to a pipeline
3. Walk through the approval workflow from development to production

### Agenda

**2:20 -- 2:40 | Understanding Governance Guardrails**

- Why guardrails matter:
  - Data consistency across the organization
  - Cost control (DBU limits, scheduling restrictions)
  - Regulatory compliance (PII handling, audit trails)
- Walkthrough of `governance_guardrails.yml`:
  - Source and sink restrictions: "You can read from here, write to there"
  - Forbidden operations: why DROP TABLE and DELETE are blocked
  - Naming conventions: how the `{team}_dsgnr_{name}` pattern enables automated cost attribution
  - Scheduling limits: minimum 1-hour intervals, concurrent pipeline caps
- Data classification levels:
  - Public, Internal, Confidential, Restricted
  - What each level means for your pipeline design
  - PII handling: columns tagged as PII are automatically flagged; you must apply masking

**2:40 -- 3:00 | Lab 2: Adding Quality Expectations**

Using the pipeline from Lab 1, participants add custom expectations:

1. Open your `ops_dsgnr_daily_sales_report` pipeline
2. Click on the `daily_sales_report` (final) node
3. Open the **Expectations** tab
4. Add a custom expectation:
   - Name: `revenue_non_negative`
   - Expression: `total_revenue >= 0`
   - On violation: **Fail** (stop the pipeline if negative revenue appears)
5. Add another expectation:
   - Name: `reasonable_avg_order`
   - Expression: `avg_order_value BETWEEN 1.0 AND 100000.0`
   - On violation: **Warn** (flag but do not stop)
6. Re-run the pipeline in development mode
7. Check the **Expectations** tab to see results for both auto-attached and custom expectations

**3:00 -- 3:20 | The Approval Workflow**

- The four stages:
  1. **Development**: build and iterate freely in the dev workspace
  2. **Staging Review**: automated validation (naming, guardrails, expectations, cost estimate)
  3. **Peer Review**: a member of the reviewer group examines your pipeline
  4. **Production Promotion**: final sign-off, including data-steward approval for sensitive data
- Live demo: submitting a pipeline for promotion
  - Click **Promote to Staging**
  - View the automated validation results
  - See what the reviewer sees (pipeline config, lineage diagram, expectation results, cost estimate)
- What happens when your pipeline is rejected:
  - You receive specific feedback on what to fix
  - Make changes in dev, re-submit
- SLAs: reviewers have 24 hours for peer review, 48 hours for data-steward review
- Ongoing governance:
  - Templates are reviewed quarterly
  - Your pipeline's data classification may change if source data classification changes
  - Monthly review for restricted-classification pipelines

---

**3:20 -- 3:30 | Break**

---

## Hour 4: Advanced Patterns, Troubleshooting, and Q&A (3:30 -- 4:00)

### Advanced Patterns (3:30 -- 3:45)

**Parameterization**

- Using pipeline parameters to make templates reusable:
  - Date range parameters: `start_date`, `end_date`
  - Filter parameters: `region_filter`, `department_filter`
- Demo: adding a `region_filter` parameter to the daily sales pipeline
  - In the Filter node, change the condition to: `region_name = '${region_filter}' OR '${region_filter}' = 'ALL'`
  - Set a default value of `ALL`
  - Run with `region_filter = 'North America'` to produce a region-specific report

**Scheduling**

- How to schedule your pipeline after production promotion
- Allowed cron windows (business hours, nightly batch, weekly weekend)
- Setting up failure notifications:
  - Email alerts for pipeline failures
  - Slack integration for team channels
- Dependencies: how to chain pipelines (Pipeline A must complete before Pipeline B runs)

**Incremental Processing**

- Overwrite vs. append vs. merge
- When to use each:
  - Overwrite: small lookup tables, full-refresh reports
  - Append: event logs, audit trails, time-series data
  - Merge (advanced): slowly changing dimensions, upsert patterns
- Designer support for incremental: using the `_committed_timestamp` column for change tracking

### Troubleshooting Common Issues (3:45 -- 3:55)

| Issue | Cause | Resolution |
|-------|-------|------------|
| "Source not permitted" error | Referencing a schema not in the approved list | Check `template_gallery.yml` for your template's `approved_sources` |
| Pipeline name validation fails | Name does not match `{team}_dsgnr_{name}` pattern | Rename using your team code prefix |
| Expectation failure stops pipeline | A `fail`-level expectation triggered | Investigate the failing data, fix the upstream issue or adjust the expectation threshold |
| "Insufficient privileges" on output | Missing GRANT on the target schema | Contact your team admin or run `uc_permissions.py` for your group |
| Pipeline exceeds DBU limit | Too much data or too many transformations | Add filters to reduce data volume, simplify joins, or request a limit increase |
| Schema drift detected | Source table columns changed | Compare current schema to expected schema, update your pipeline to handle new or removed columns |
| Stale data warning | Source data not updated recently | Check upstream pipeline status in lineage view; alert the data engineering team if ingestion is delayed |
| Join produces duplicate rows | Wrong join type or missing join keys | Switch to LEFT join with all key columns; add a dedup node after the join |

### Open Q&A (3:55 -- 4:00)

- Open floor for questions
- Collect feedback: "What would make Designer more useful for your daily work?"
- Distribute post-workshop resources:
  - Link to the template gallery documentation
  - Link to the governance guardrails reference
  - Slack channel for ongoing support: `#lakeflow-designer-users`
  - Office hours schedule: Tuesdays 2:00--3:00 PM with the data platform team

---

## Post-Workshop Action Items

### For Participants

1. Build one pipeline using an approved template within the next two weeks
2. Submit it through the approval workflow (development, staging, peer review)
3. Document any questions or issues in the `#lakeflow-designer-users` Slack channel
4. Complete the post-workshop survey (link sent via email)

### For Facilitators

1. Review the post-workshop survey results within one week
2. Address any recurring questions in a follow-up FAQ document
3. Schedule one-on-one sessions with participants who need additional support
4. Update workshop materials based on feedback before the next cohort
5. Report adoption metrics (pipelines created, approval rates, time-to-production)

---

## Quick Reference Card

```
PIPELINE NAMING:     {team_code}_dsgnr_{descriptive_name}
                     Example: fin_dsgnr_monthly_reconciliation

TEAM CODES:          fin | mktg | hr | prod | ops | cust | comp | sales

APPROVAL STAGES:     Dev -> Staging (auto) -> Peer Review (24h) -> Production

MAX PIPELINE TASKS:  See template (typically 10-20)
MAX DBUs PER RUN:    50
MIN RUN INTERVAL:    60 minutes

SUPPORT:             #lakeflow-designer-users (Slack)
OFFICE HOURS:        Tuesdays 2:00-3:00 PM
ESCALATION:          data-platform-leads@company.com
```

---

## Appendix A: Lab Environment Details

| Resource | Value |
|----------|-------|
| Workspace URL | `https://{region}.azuredatabricks.net/?o={workspace_id}` |
| Source Catalog | `enterprise` (dev clone) |
| Output Catalog | `analytics` (dev sandbox) |
| Personal Schema | `dev_sandbox.{your_username}_workshop` |
| Cluster Policy | `designer-workshop` |
| Template Gallery | Available in Designer sidebar under "Templates" |

## Appendix B: Glossary

| Term | Definition |
|------|------------|
| **Lakeflow Designer** | A visual, low-code interface for building data pipelines in Databricks |
| **Delta Live Tables (DLT)** | The underlying engine that executes Designer pipelines |
| **Unity Catalog (UC)** | Databricks' unified governance layer for data and AI assets |
| **Expectation** | A data quality rule applied to a pipeline output (pass, warn, or fail) |
| **Template** | A pre-approved pipeline configuration that defines allowed sources, outputs, and rules |
| **Guardrail** | A governance control that restricts what analysts can do in Designer |
| **Lineage** | The visual representation of data flow from source to destination |
| **DBU** | Databricks Unit -- a unit of compute consumption used for billing |
| **PII** | Personally Identifiable Information -- data that can identify an individual |
