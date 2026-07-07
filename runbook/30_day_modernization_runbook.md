# 30-Day Lakeflow Pipeline Modernization Runbook

**Blue Orange Digital — Lakeflow Pipeline Modernization Starter Kit**

**Version**: 1.0.0
**Audience**: Senior Data Engineers, Engagement Leads, Solutions Architects
**Prerequisite**: Databricks workspace with Unity Catalog enabled, admin access provisioned, legacy orchestrator access confirmed

---

## Table of Contents

1. [Engagement Overview](#engagement-overview)
2. [RACI Matrix](#raci-matrix)
3. [Risk Register](#risk-register)
4. [Escalation Procedures](#escalation-procedures)
5. [Week 1: Foundation and First Wins (Days 1-5)](#week-1-foundation-and-first-wins-days-1-5)
6. [Week 2: Medallion Architecture and Data Quality (Days 6-10)](#week-2-medallion-architecture-and-data-quality-days-6-10)
7. [Week 3: Scale and Self-Service (Days 11-15)](#week-3-scale-and-self-service-days-11-15)
8. [Week 4: Operations and Handoff (Days 16-20)](#week-4-operations-and-handoff-days-16-20)
9. [Hypercare Window (Days 21-50)](#hypercare-window-days-21-50)
10. [Stakeholder Communication Plan](#stakeholder-communication-plan)
11. [Daily Standup Agenda Template](#daily-standup-agenda-template)

---

## Engagement Overview

This runbook guides a 20-working-day (4-week) engagement to migrate a customer's legacy ETL/ELT pipelines to Databricks Lakeflow Pipelines. The engagement follows a structured progression: establish foundations, build the medallion architecture with data quality, scale to production volume, then hand off to the customer's engineering team.

**Scope**: Migrate 20-30 priority pipelines from Airflow, Azure Data Factory, or Informatica to Lakeflow Pipelines, establish governance and monitoring frameworks, and enable the customer's team to independently build and operate pipelines.

**Out of Scope**: Custom connector development for unsupported sources, data warehouse migration (Snowflake/Redshift to Databricks SQL), ML model pipeline migration (handled in a separate engagement), and organizational change management beyond the engineering team.

---

## RACI Matrix

| Activity | BOD Engagement Lead | BOD Senior Engineer | BOD Data Engineer | Customer Data Eng Lead | Customer Platform Admin | Customer Analysts |
|----------|:---:|:---:|:---:|:---:|:---:|:---:|
| Stakeholder kickoff | **R** | C | I | A | C | I |
| DAG assessment and inventory | C | **R** | A | C | I | I |
| Workspace and Unity Catalog setup | I | C | I | C | **R** | I |
| Lakeflow Connect configuration | I | **R** | A | C | C | I |
| Bronze pipeline migration | I | **R** | **R** | A | I | I |
| Silver/Gold transform development | I | **R** | **R** | A | I | I |
| DQ expectations framework | I | **R** | A | C | I | I |
| Lakeflow Jobs scheduling | I | **R** | **R** | A | C | I |
| ZeroOps monitoring setup | I | **R** | A | C | C | I |
| FinOps dashboard deployment | I | **R** | C | A | C | I |
| Governance tagging | C | **R** | **R** | A | C | I |
| Audit query deployment | I | **R** | C | A | C | I |
| Designer self-service setup | I | **R** | C | C | C | **A** |
| Analyst training workshop | C | **R** | C | C | I | **A** |
| Airflow DAG retirement | I | C | C | **R** | A | I |
| Engineering team handoff | **R** | **R** | C | **A** | C | I |
| Hypercare support | **R** | **R** | C | A | C | I |

**R** = Responsible, **A** = Accountable, **C** = Consulted, **I** = Informed

---

## Risk Register

| ID | Risk | Probability | Impact | Mitigation | Contingency | Owner |
|----|------|:-----------:|:------:|------------|-------------|-------|
| R1 | Legacy Airflow DAGs have undocumented dependencies or side effects | High | High | Run `airflow_dag_assessment.py` on Day 1; interview DAG authors for institutional knowledge | Maintain parallel execution of legacy and Lakeflow pipelines for 2 weeks post-migration | BOD Senior Engineer |
| R2 | Source system credentials unavailable or expired for Lakeflow Connect | Medium | High | Request all credentials in the pre-engagement checklist 1 week before Day 1 | Use staging/dev credentials for initial setup; escalate to customer platform admin for production credentials | Customer Platform Admin |
| R3 | Unity Catalog not enabled or partially configured | Low | Critical | Confirm UC status in pre-engagement technical readiness call | Allocate Day 1 for UC enablement; adjust Week 1 timeline by 1 day | Customer Platform Admin |
| R4 | Customer data engineers unavailable for knowledge transfer sessions | Medium | Medium | Lock calendar invites for paired programming sessions during Week 2-3 at engagement kickoff | Record all sessions; provide written documentation as fallback | BOD Engagement Lead |
| R5 | Complex DAGs with custom operators have no Lakeflow equivalent | Medium | Medium | Identify complex DAGs during assessment; classify as "requires custom development" | Defer complex DAGs to a Phase 2 engagement; focus on standard patterns for the 30-day scope | BOD Senior Engineer |
| R6 | Pipeline performance regression after migration (slower than legacy) | Low | High | Run parallel performance benchmarks during Week 2-3; tune cluster configurations | Use Lakeflow enhanced autoscaling and Photon acceleration; escalate to Databricks support for persistent issues | BOD Senior Engineer |
| R7 | Stakeholder scope creep (requests for additional pipelines or features) | High | Medium | Define scope in the kickoff document with explicit "in scope" and "out of scope" sections | Log requests in a backlog for Phase 2; do not expand scope without Engagement Lead approval | BOD Engagement Lead |
| R8 | Data quality expectations block pipeline execution (overly strict rules) | Medium | Medium | Start with warning-mode expectations in Week 2; promote to fail-mode in Week 3 after tuning | Adjust thresholds based on historical data profiling; use quarantine tables for bad records | BOD Senior Engineer |

---

## Escalation Procedures

### Severity Levels

| Level | Definition | Response Time | Escalation Path |
|-------|-----------|:-------------:|-----------------|
| **SEV-1** | Production data pipeline down; downstream consumers impacted; data delivery SLA breached | 15 minutes | BOD Senior Engineer -> BOD Engagement Lead -> Customer Data Eng Lead -> Databricks Support (P1) |
| **SEV-2** | Pipeline degraded performance; data freshness delayed but within SLA buffer; non-critical pipeline failure | 1 hour | BOD Data Engineer -> BOD Senior Engineer -> Customer Data Eng Lead |
| **SEV-3** | Development blocker; configuration issue; access permission problem | 4 hours | BOD Data Engineer -> BOD Senior Engineer -> Customer Platform Admin |
| **SEV-4** | Enhancement request; documentation gap; non-blocking question | Next standup | Log in daily standup; address in next sprint |

### Escalation Contacts

| Role | Name | Email | Phone | Availability |
|------|------|-------|-------|:------------:|
| BOD Engagement Lead | (Assign at kickoff) | | | Business hours + on-call |
| BOD Senior Engineer | (Assign at kickoff) | | | Business hours + on-call |
| Customer Data Eng Lead | (Assign at kickoff) | | | Business hours |
| Customer Platform Admin | (Assign at kickoff) | | | Business hours |
| Databricks Account Team | (Assign at kickoff) | | | Business hours |
| Databricks Support | N/A | support@databricks.com | N/A | 24/7 for P1 |

---

## Week 1: Foundation and First Wins (Days 1-5)

### Objective
Establish the migration baseline, configure the Databricks environment, and deliver the first running pipelines on Lakeflow to build stakeholder confidence.

---

### Day 1: Source Inventory and Stakeholder Kickoff

**Morning: Engagement Kickoff (2 hours)**

1. Conduct kickoff meeting with all stakeholders identified in the RACI matrix.
2. Present the 30-day engagement plan, milestones, and success criteria.
3. Confirm access to the Databricks workspace, legacy orchestrator, and source systems.
4. Distribute the RACI matrix and escalation procedures.
5. Schedule recurring daily standups (15 minutes, same time each day).
6. Confirm the pre-engagement checklist is complete:
   - [ ] Databricks workspace provisioned with Unity Catalog enabled
   - [ ] Workspace admin access granted to BOD team service principal
   - [ ] Legacy Airflow/ADF/Informatica access granted (read-only minimum)
   - [ ] Source system credentials documented and tested
   - [ ] Customer data engineering lead identified and available
   - [ ] Network connectivity confirmed between Databricks and source systems

**Afternoon: DAG Assessment — Automated Scan (4 hours)**

1. Export the legacy DAG inventory:
   - **Airflow**: Export DAG definitions and metadata from the Airflow metadata database and DAG folder.
   - **ADF**: Export pipeline JSON definitions via the ADF REST API or Azure portal.
   - **Informatica**: Export workflow definitions from the Repository Manager.

2. Run the automated assessment tool:
   ```bash
   python migration/airflow_dag_assessment.py \
     --dag-folder /path/to/exported/dags \
     --output-format json \
     --output-path assessment_results/
   ```

3. Review the assessment output:
   - Total DAG count and complexity distribution (low/medium/high/critical)
   - Operator usage frequency (identifies custom operators needing manual migration)
   - Dependency graph complexity (linear chains vs. diamond patterns vs. complex DAGs)
   - Schedule frequency distribution
   - Estimated migration effort per DAG

4. Build the migration priority matrix:

   | Priority | Criteria | Target Week |
   |:--------:|----------|:-----------:|
   | P1 | Low complexity, high business value, daily schedule | Week 1 |
   | P2 | Medium complexity, silver/gold transforms needed | Week 2 |
   | P3 | Medium-high complexity, bulk migration candidates | Week 3 |
   | P4 | High complexity, custom operators, deferred to Phase 2 | Backlog |

**Day 1 Deliverable**: Assessment report with prioritized migration backlog.

---

### Day 2: Environment Setup and Migration Planning

**Morning: Databricks Workspace Configuration (3 hours)**

1. Verify Unity Catalog metastore configuration:
   ```sql
   -- Confirm UC metastore is assigned
   SELECT current_metastore();

   -- Verify catalog structure
   SHOW CATALOGS;
   ```

2. Create the catalog and schema structure for the medallion architecture:
   ```sql
   -- Create catalogs for each environment
   CREATE CATALOG IF NOT EXISTS dev;
   CREATE CATALOG IF NOT EXISTS staging;
   CREATE CATALOG IF NOT EXISTS prod;

   -- Create medallion schemas in each catalog
   CREATE SCHEMA IF NOT EXISTS dev.bronze;
   CREATE SCHEMA IF NOT EXISTS dev.silver;
   CREATE SCHEMA IF NOT EXISTS dev.gold;

   CREATE SCHEMA IF NOT EXISTS staging.bronze;
   CREATE SCHEMA IF NOT EXISTS staging.silver;
   CREATE SCHEMA IF NOT EXISTS staging.gold;

   CREATE SCHEMA IF NOT EXISTS prod.bronze;
   CREATE SCHEMA IF NOT EXISTS prod.silver;
   CREATE SCHEMA IF NOT EXISTS prod.gold;
   ```

3. Configure service principal permissions:
   ```sql
   -- Grant pipeline execution permissions
   GRANT USE CATALOG ON CATALOG dev TO `pipeline-service-principal`;
   GRANT USE SCHEMA ON SCHEMA dev.bronze TO `pipeline-service-principal`;
   GRANT CREATE TABLE ON SCHEMA dev.bronze TO `pipeline-service-principal`;
   -- Repeat for silver, gold, staging, prod as appropriate
   ```

4. Deploy the starter kit repository to the workspace:
   ```bash
   databricks repos create \
     --url <repository-url> \
     --path /Repos/lakeflow-modernization/starter-kit
   ```

**Afternoon: Migration Plan Finalization (3 hours)**

1. Review the P1 DAGs (3-5 low-complexity pipelines) identified in the Day 1 assessment.
2. For each P1 DAG, document:
   - Source system and connection details
   - Transformation logic (SQL, Python, or both)
   - Target table and schema
   - Schedule and dependencies
   - Downstream consumers
3. Map each DAG to a pipeline template from `pipelines/`:
   - Simple extract-load -> Bronze template
   - Extract-transform-load -> Bronze + Silver template
   - Aggregation/reporting -> Gold template
4. Create a detailed migration plan for Days 3-5 with hour-level granularity.

**Day 2 Deliverable**: Configured workspace, medallion schema structure, detailed Day 3-5 migration plan.

---

### Day 3: Lakeflow Connect Configuration

**Full Day: Configure Top 5 Source Connectors (8 hours)**

1. Identify the top 5 data sources by downstream consumer count from the Day 1 assessment.

2. For each source, configure Lakeflow Connect using the templates in `connectors/`:

   **Source 1-5 Configuration Pattern**:
   ```
   a. Select the appropriate connector template from connectors/
   b. Configure connection credentials in the Databricks secret scope:
      databricks secrets create-scope --scope lakeflow-connect
      databricks secrets put --scope lakeflow-connect --key <source>-credentials
   c. Customize the ingestion configuration:
      - Source tables/objects to ingest
      - Ingestion mode (full refresh vs. incremental/CDC)
      - Target bronze schema and table naming convention
      - Schedule (aligned with legacy pipeline schedule)
   d. Deploy the connector and run an initial test ingestion
   e. Validate row counts match between source and bronze tables
   ```

3. Validate each connector:
   ```sql
   -- Verify data landed in bronze
   SELECT COUNT(*) FROM dev.bronze.<table_name>;

   -- Compare with source system count
   -- (run equivalent count query on source system)

   -- Check for schema correctness
   DESCRIBE TABLE EXTENDED dev.bronze.<table_name>;
   ```

4. Document any source-specific issues (network timeouts, schema mismatches, credential problems) and log them in the risk register.

**Day 3 Deliverable**: 5 source connectors configured and validated, data flowing into bronze layer.

---

### Day 4-5: First Pipeline Migrations (Bronze Layer)

**Day 4: Migrate First 3 Low-Complexity Pipelines (8 hours)**

1. For each P1 pipeline, follow this migration pattern:

   **Step 1: Create the Lakeflow Pipeline definition**
   - Use the bronze pipeline template from `pipelines/`
   - Map the legacy DAG's source tables to Lakeflow Connect ingestion tables
   - Translate any lightweight transformations (column renames, type casts, filters)
   - Configure the pipeline cluster policy (start with the default; tune in Week 4)

   **Step 2: Apply governance tags immediately**
   - Apply all mandatory tags from `governance/uc_tagging_schema.yml`:
     ```
     team, owner_email, cost_center, sla_tier,
     refresh_frequency, pii_contains, data_classification,
     migration_source, original_dag_id, migration_date
     ```
   - Set `migration_source` to the legacy platform (airflow/adf/informatica)
   - Set `original_dag_id` to the legacy DAG/pipeline identifier
   - Set `migration_date` to today's date

   **Step 3: Run and validate**
   - Execute the pipeline in development mode
   - Compare output with the legacy pipeline's output:
     ```sql
     -- Row count parity
     SELECT
       (SELECT COUNT(*) FROM dev.bronze.<new_table>) AS lakeflow_count,
       (SELECT COUNT(*) FROM <legacy_table>)          AS legacy_count;

     -- Schema parity
     -- Compare column names and types between new and legacy tables

     -- Sample data parity (spot check 100 rows)
     SELECT * FROM dev.bronze.<new_table> LIMIT 100;
     ```
   - Document any discrepancies and resolve before proceeding

   **Step 4: Configure scheduling**
   - Create a Lakeflow Job to schedule the pipeline at the same frequency as the legacy DAG
   - Set up a dependency chain if the pipeline depends on upstream pipelines

2. Repeat for all 3 P1 pipelines.

**Day 5: ZeroOps Baseline and Week 1 Review (8 hours)**

**Morning: Deploy ZeroOps Monitoring (4 hours)**

1. Deploy the ZeroOps monitoring framework from `zeroops/`:
   - Configure pipeline health checks for all 3 migrated pipelines
   - Set up SLA tracking based on the `sla_tier` and `max_latency_minutes` tags
   - Configure alert destinations (email, Slack, PagerDuty as appropriate)
   - Run a baseline health check to establish monitoring benchmarks

2. Verify monitoring is active:
   - Trigger a test alert to confirm routing
   - Verify pipeline run history is being captured in system tables
   - Confirm SLA calculations are correct

**Afternoon: Week 1 Review and Week 2 Planning (4 hours)**

3. Conduct Week 1 review meeting with customer stakeholders:
   - Present: 3 pipelines migrated and running on Lakeflow
   - Present: Source connectors configured, data flowing to bronze
   - Present: Monitoring baseline established
   - Review: Any issues encountered and resolutions
   - Preview: Week 2 plan (silver/gold transforms, DQ framework)

4. Update the migration backlog: promote P2 pipelines to Week 2 schedule.

### Week 1 Milestone Checklist

- [ ] DAG assessment complete with prioritized migration backlog
- [ ] Databricks workspace configured with medallion schema structure
- [ ] 5 Lakeflow Connect source connectors deployed and validated
- [ ] 3 bronze pipelines migrated from legacy orchestrator and running on Lakeflow
- [ ] Governance tags applied to all migrated pipelines
- [ ] ZeroOps monitoring active with SLA tracking for migrated pipelines
- [ ] Week 1 review meeting conducted with stakeholders
- [ ] Risk register updated with any new risks identified

### Week 1 Deliverables

| Deliverable | Format | Recipient |
|-------------|--------|-----------|
| DAG Assessment Report | JSON + Summary PDF | Customer Data Eng Lead, Stakeholders |
| Migration Priority Matrix | Spreadsheet | Customer Data Eng Lead |
| Workspace Configuration Runbook | Markdown (committed to repo) | Customer Platform Admin |
| Week 1 Status Report | Email + Slide Deck | All Stakeholders |

---

## Week 2: Medallion Architecture and Data Quality (Days 6-10)

### Objective
Build silver and gold transformation layers on the bronze foundation, deploy the data quality expectations framework, configure Lakeflow Jobs scheduling, and begin retiring legacy DAGs.

---

### Day 6-7: Silver and Gold Transform Development

**Day 6: Silver Layer Transforms (8 hours)**

1. Identify the silver-layer transformations for the migrated bronze pipelines:
   - Data cleansing (null handling, deduplication, type standardization)
   - Schema conformance (rename columns to business naming conventions)
   - Slowly Changing Dimension (SCD) logic where applicable
   - Join enrichment from reference data tables

2. Build silver transforms using templates from `pipelines/`:
   - For each bronze table, create a corresponding silver table definition
   - Apply the standard silver-layer patterns:
     ```
     Bronze -> Silver Transformation Checklist:
     - [ ] Deduplicate records (use window functions on business keys)
     - [ ] Cast data types to canonical forms (timestamps to UTC, strings trimmed)
     - [ ] Apply null-handling rules (default values, COALESCE, or filter)
     - [ ] Rename columns to business naming convention (snake_case, no abbreviations)
     - [ ] Add audit columns (_loaded_at, _source_file, _pipeline_run_id)
     - [ ] Apply row-level filters (remove test data, internal records)
     ```

3. Test each silver transform:
   ```sql
   -- Verify silver table populated
   SELECT COUNT(*) FROM dev.silver.<table_name>;

   -- Check for duplicates on business key
   SELECT business_key, COUNT(*) AS cnt
   FROM dev.silver.<table_name>
   GROUP BY business_key
   HAVING cnt > 1;

   -- Verify no unexpected nulls in required columns
   SELECT COUNT(*) AS null_count
   FROM dev.silver.<table_name>
   WHERE required_column IS NULL;
   ```

**Day 7: Gold Layer Aggregates (8 hours)**

1. Build gold-layer aggregates based on the customer's reporting and analytics requirements:
   - Business-level aggregations (daily summaries, running totals, KPI calculations)
   - Dimensional models (fact and dimension tables for BI consumption)
   - Materialized views for high-frequency dashboard queries

2. Apply gold-layer patterns:
   ```
   Silver -> Gold Transformation Checklist:
   - [ ] Define grain (one row per entity per time period)
   - [ ] Calculate business metrics (revenue, counts, rates, percentages)
   - [ ] Join dimension tables for denormalized reporting
   - [ ] Apply business rules and calculation logic
   - [ ] Add surrogate keys if needed for BI tool compatibility
   - [ ] Optimize for query patterns (partitioning, Z-ordering)
   ```

3. Validate gold tables with the customer's analytics team:
   - Run the customer's existing dashboard queries against the gold tables
   - Compare results with legacy reporting outputs
   - Document and resolve any calculation discrepancies

**Day 6-7 Deliverable**: Silver and gold transforms deployed in development, parity validated with legacy outputs.

---

### Day 8-9: Data Quality Expectations Framework

**Day 8: Deploy DQ Expectations (8 hours)**

1. Deploy the data quality expectations framework from `data_quality/`:

   **Bronze Layer Expectations** (completeness and freshness):
   ```
   - Row count non-zero after each load
   - Schema matches expected column set
   - Load timestamp within expected freshness window
   - No entirely null rows (corrupt record detection)
   ```

   **Silver Layer Expectations** (accuracy and consistency):
   ```
   - Business key uniqueness (no duplicates after dedup)
   - Referential integrity (foreign keys exist in reference tables)
   - Value range checks (amounts > 0, dates within business range)
   - Pattern matching (email format, phone format, ID format)
   - Null rate below threshold for required fields
   ```

   **Gold Layer Expectations** (business rule validation):
   ```
   - Aggregate totals reconcile with source (within tolerance)
   - KPI calculations within expected ranges
   - Time series continuity (no gaps in daily aggregates)
   - Cross-table consistency (fact totals match dimension counts)
   ```

2. Configure expectations using the templates in `data_quality/expectations/`:
   - Start all expectations in **warning mode** (log violations but do not fail the pipeline)
   - This allows tuning thresholds based on real data before enforcing

3. Run the DQ framework against all migrated pipelines and review violation reports.

**Day 9: Tune and Promote DQ Rules (8 hours)**

1. Review Day 8 violation reports with the customer data engineering team:
   - Identify false positives (thresholds too strict for the actual data)
   - Identify true positives (real data quality issues to address)
   - Adjust thresholds based on historical data profiling

2. For validated expectations:
   - Promote critical rules to **fail mode** (pipeline stops on violation; bad records quarantined)
   - Keep informational rules in **warning mode** (logged for review)

3. Configure DQ alerting:
   - DQ violations feed into the ZeroOps monitoring framework
   - Gold-tier pipeline violations generate SEV-2 alerts
   - Silver-tier pipeline violations generate daily digest reports

4. Document the DQ rules and thresholds for the customer team.

**Day 8-9 Deliverable**: DQ expectations framework deployed across all layers, thresholds tuned, alerting configured.

---

### Day 10: Lakeflow Jobs Scheduling and First DAG Retirements

**Morning: Configure Lakeflow Jobs (4 hours)**

1. Create Lakeflow Job definitions for all migrated pipelines:
   - Configure schedules matching the legacy orchestrator's cron expressions
   - Set up inter-pipeline dependencies (pipeline B runs after pipeline A completes)
   - Configure retry policies:
     ```
     Gold tier:  3 retries, 5-minute backoff, alert after final failure
     Silver tier: 2 retries, 10-minute backoff, alert after final failure
     Bronze tier: 2 retries, 15-minute backoff, daily digest notification
     ```
   - Set timeout limits based on historical run durations (2x the p95 duration)

2. Run all scheduled jobs once in development to validate the dependency chain executes correctly.

**Afternoon: First Legacy DAG Retirements (4 hours)**

3. For the 3 bronze pipelines migrated in Week 1:
   - Run both legacy and Lakeflow pipelines in parallel for at least 5 consecutive executions
   - Compare outputs for each execution (row counts, checksums, sample data)
   - If parity is confirmed:
     ```
     a. Pause the legacy DAG (do NOT delete yet — keep for rollback)
     b. Update downstream consumers to point to the Lakeflow output tables
     c. Monitor for 48 hours before proceeding to additional retirements
     d. Document the retirement in the migration tracker
     ```

4. Update the migration tracker:

   | DAG ID | Legacy Status | Lakeflow Status | Parity Confirmed | Retired Date |
   |--------|:------------:|:---------------:|:----------------:|:------------:|
   | dag_001 | Paused | Running | Yes | YYYY-MM-DD |
   | dag_002 | Paused | Running | Yes | YYYY-MM-DD |
   | dag_003 | Paused | Running | Yes | YYYY-MM-DD |

### Week 2 Milestone Checklist

- [ ] Silver-layer transforms deployed for all Week 1 bronze pipelines
- [ ] Gold-layer aggregates deployed and validated with analytics team
- [ ] DQ expectations framework active across bronze, silver, and gold layers
- [ ] Expectations thresholds tuned based on actual data profiling
- [ ] Lakeflow Jobs scheduling configured with dependencies and retry policies
- [ ] First 3 legacy DAGs paused after parity confirmation
- [ ] Downstream consumers redirected to Lakeflow output tables
- [ ] Week 2 review meeting conducted with stakeholders

### Week 2 Deliverables

| Deliverable | Format | Recipient |
|-------------|--------|-----------|
| Medallion Architecture Documentation | Markdown + Diagrams | Customer Data Eng Lead |
| DQ Expectations Catalog | Spreadsheet | Customer Data Eng Lead, Analytics Lead |
| DAG Retirement Tracker | Spreadsheet | Customer Data Eng Lead, Platform Admin |
| Week 2 Status Report | Email + Slide Deck | All Stakeholders |

---

## Week 3: Scale and Self-Service (Days 11-15)

### Objective
Migrate the remaining priority pipelines in bulk, set up streaming ingestion if applicable, deploy the Lakeflow Designer for self-service analytics, and run the analyst enablement workshop.

---

### Day 11-13: Bulk Pipeline Migration

**Day 11: P2 Pipeline Migration — Batch 1 (8 hours)**

1. Migrate 4-5 P2 pipelines following the established pattern from Week 1:
   - Create pipeline definitions using templates
   - Apply governance tags
   - Run in development mode
   - Validate parity with legacy outputs

2. By Day 11, the migration pattern should be well-rehearsed. Target throughput: 4-5 pipelines per day for medium-complexity DAGs.

**Day 12: P2 Pipeline Migration — Batch 2 (8 hours)**

1. Migrate another 4-5 P2 pipelines.
2. Begin silver/gold transforms for Day 11 migrations (overlap development with migration).
3. Deploy DQ expectations for newly migrated pipelines (reuse patterns from Week 2).

**Day 13: P3 Pipeline Migration and Silver/Gold Completion (8 hours)**

1. Migrate remaining P3 pipelines (3-5 more).
2. Complete silver and gold transforms for all Day 11-12 migrations.
3. Configure Lakeflow Jobs scheduling for all newly migrated pipelines.
4. Run parity checks and begin parallel execution for retirement candidates.

**Migration Velocity Tracker** (update daily):

| Day | Pipelines Migrated (Cumulative) | Bronze Complete | Silver Complete | Gold Complete | DQ Active |
|:---:|:-------------------------------:|:---------------:|:---------------:|:-------------:|:---------:|
| 11 | 7-8 | 7-8 | 3 | 3 | 3 |
| 12 | 12-13 | 12-13 | 7-8 | 3 | 7-8 |
| 13 | 15-18 | 15-18 | 12-13 | 7-8 | 12-13 |

**Day 11-13 Deliverable**: 10-15 additional pipelines migrated, full medallion architecture for priority pipelines.

---

### Day 14: Streaming Pipeline Setup (Optional)

> This day is optional. Execute only if the customer has real-time or near-real-time data processing requirements. If not applicable, use Day 14 for additional batch pipeline migrations or DQ tuning.

**If Applicable: Configure Streaming Ingestion (8 hours)**

1. Identify streaming sources from the Day 1 assessment:
   - Kafka topics
   - Event Hubs / Kinesis streams
   - Change Data Capture (CDC) feeds from databases

2. Configure Lakeflow Pipelines in continuous mode:
   - Set `continuous = True` in the pipeline definition
   - Configure micro-batch intervals based on latency requirements
   - Set up checkpointing for exactly-once processing guarantees

3. Deploy streaming-specific DQ expectations:
   - Late-arriving data detection (watermark-based)
   - Throughput monitoring (records per second within expected range)
   - Schema drift detection on streaming sources

4. Configure ZeroOps monitoring for streaming pipelines:
   - Lag monitoring (consumer offset lag for Kafka)
   - Throughput alerts (sustained drop below baseline)
   - Processing time alerts (micro-batch duration exceeding threshold)

**If Not Applicable: Use This Day For**
- Migrating additional batch pipelines from the P3 backlog
- Tuning DQ expectations based on Week 2-3 violation reports
- Performance optimization for existing pipelines (cluster tuning, Z-ordering)

**Day 14 Deliverable**: Streaming pipelines operational (if applicable), or additional batch migrations complete.

---

### Day 15: Lakeflow Designer and Analyst Workshop

**Morning: Deploy Lakeflow Designer Governance (4 hours)**

1. Configure the Lakeflow Designer workspace for self-service analytics:
   - Create a dedicated catalog and schemas for analyst-built pipelines:
     ```sql
     CREATE CATALOG IF NOT EXISTS analyst_workspace;
     CREATE SCHEMA IF NOT EXISTS analyst_workspace.sandbox;
     CREATE SCHEMA IF NOT EXISTS analyst_workspace.published;
     ```
   - Configure permissions: analysts can read from `prod.gold.*` and write to `analyst_workspace.*`
   - Deploy the Designer governance templates from `designer/`
   - Set up guardrails:
     - Maximum cluster size limits for analyst pipelines
     - Required governance tags (auto-populated where possible)
     - Approval workflow for promoting analyst pipelines to production

2. Pre-build 2-3 example Designer pipelines that analysts can use as starting points.

**Afternoon: Analyst Enablement Workshop (4 hours)**

3. Run a hands-on workshop for the customer's analyst team (5-10 analysts):

   **Workshop Agenda** (4 hours):
   ```
   0:00 - 0:30  Introduction to Lakeflow and the medallion architecture
   0:30 - 1:00  Tour of available gold-layer datasets and their contents
   1:00 - 1:30  Lakeflow Designer walkthrough: building a pipeline visually
   1:30 - 2:00  Hands-on: Each analyst builds a simple pipeline from a gold table
   2:00 - 2:15  Break
   2:15 - 2:45  Data quality expectations: how to add validation to your pipelines
   2:45 - 3:15  Scheduling and monitoring: setting up automated runs
   3:15 - 3:45  Governance: tagging, permissions, and promotion workflow
   3:45 - 4:00  Q&A and next steps
   ```

4. Distribute post-workshop materials:
   - Quick-reference guide for Lakeflow Designer
   - Catalog of available gold-layer datasets with descriptions
   - Self-service pipeline creation checklist
   - Support channel information (Slack channel, office hours schedule)

**Day 15 Deliverable**: Designer workspace configured, analyst workshop complete, self-service documentation distributed.

### Week 3 Milestone Checklist

- [ ] 10-15 additional pipelines migrated (20-30 cumulative)
- [ ] Silver and gold transforms complete for all priority pipelines
- [ ] DQ expectations active on all migrated pipelines
- [ ] Streaming pipelines operational (if applicable; marked N/A if not)
- [ ] Lakeflow Designer workspace configured with governance guardrails
- [ ] Analyst enablement workshop conducted with 5+ attendees
- [ ] Self-service documentation distributed to analyst team
- [ ] Migration velocity on track (20+ pipelines migrated)
- [ ] Week 3 review meeting conducted with stakeholders

### Week 3 Deliverables

| Deliverable | Format | Recipient |
|-------------|--------|-----------|
| Migration Velocity Report | Spreadsheet + Charts | All Stakeholders |
| Streaming Architecture Doc (if applicable) | Markdown + Diagrams | Customer Data Eng Lead |
| Analyst Workshop Materials | Slide Deck + Guides | Customer Analysts |
| Designer Governance Configuration | Committed to Repo | Customer Platform Admin |
| Week 3 Status Report | Email + Slide Deck | All Stakeholders |

---

## Week 4: Operations and Handoff (Days 16-20)

### Objective
Deploy FinOps cost monitoring, complete governance tagging, finalize legacy DAG retirement, and hand off operational ownership to the customer's engineering team.

---

### Day 16-17: FinOps Dashboard Deployment

**Day 16: Deploy FinOps Framework (8 hours)**

1. Deploy the FinOps dashboard from `finops/`:
   - Configure cost data sources from Databricks system tables:
     ```sql
     -- Verify billing system tables are accessible
     SELECT * FROM system.billing.usage LIMIT 10;
     SELECT * FROM system.billing.list_prices LIMIT 10;
     ```
   - Build the cost attribution model:
     - Per-pipeline cost (DBU consumption by pipeline_id)
     - Per-team cost (aggregated by the `team` governance tag)
     - Per-cost-center cost (aggregated by the `cost_center` governance tag)
     - Per-SLA-tier cost (compare investment in gold vs. silver vs. bronze)

2. Create the cost baseline:
   - Capture the legacy orchestrator's compute costs for the past 3 months
   - Calculate the Lakeflow compute costs for the migrated pipelines over Weeks 1-3
   - Produce a comparison showing cost delta

3. Deploy cost alerts:
   - Daily spend threshold (alert if daily DBU consumption exceeds 120% of the 7-day average)
   - Per-pipeline anomaly detection (alert if any single pipeline's cost spikes above 200% of its average)
   - Monthly budget tracking (alert at 80% and 95% of monthly budget)

**Day 17: Cost Optimization and Documentation (8 hours)**

1. Review the cost data from Weeks 1-3 and identify optimization opportunities:
   - Pipelines with excessive cluster idle time (right-size or switch to serverless)
   - Pipelines that would benefit from Photon acceleration
   - Tables that need Z-ordering or partitioning for query cost reduction
   - Opportunities to consolidate pipelines that share source data

2. Implement quick wins (optimizations that require no pipeline logic changes):
   - Adjust cluster autoscaling min/max workers
   - Enable Photon on compute-heavy pipelines
   - Apply Z-ORDER to tables with known query patterns
   - Configure auto-compaction for streaming tables

3. Document the FinOps framework:
   - Dashboard access and interpretation guide
   - Alert response playbook (what to do when a cost alert fires)
   - Monthly cost review process

**Day 16-17 Deliverable**: FinOps dashboard operational, cost baseline established, optimization recommendations documented.

---

### Day 18-19: Governance Completion and Audit Deployment

**Day 18: Complete Governance Tagging (8 hours)**

1. Audit all migrated pipelines against `governance/uc_tagging_schema.yml`:
   ```sql
   -- Run the governance compliance report from audit_log_queries.sql
   -- (Query #7: Governance Compliance Report)
   ```

2. Remediate any tagging gaps:
   - Apply missing mandatory tags to all production pipelines
   - Validate tag values against the allowed values in the schema
   - Apply gold-tier additional tags (max_latency_minutes, downstream_consumer_count, business_domain) to all gold-tier pipelines
   - Apply migration metadata tags to all migrated pipelines

3. Target: 100% compliance on the governance compliance report.

**Day 19: Deploy Audit Queries and Compliance Monitoring (8 hours)**

1. Deploy all 8 audit queries from `governance/audit_log_queries.sql` as scheduled Databricks SQL queries:

   | Query | Schedule | Alert Condition |
   |-------|----------|----------------|
   | 1. Pipeline Modification History | Daily 6:00 AM | Any modification to gold-tier pipeline |
   | 2. Run-As Identity Changes | Daily 6:00 AM | Any run-as identity change (always alert) |
   | 3. Permission Grant/Revoke | Weekly Monday 8:00 AM | Grant to broad principals (account users) |
   | 4. Pipeline Creation/Deletion | Daily 6:00 AM | Any deletion event |
   | 5. Schema Evolution Events | Daily 6:00 AM | Schema change on gold tables |
   | 6. Failed Runs by Cause | Daily 8:00 AM | Gold-tier failure count > 0 |
   | 7. Governance Compliance | Weekly Monday 8:00 AM | Compliance < 100% |
   | 8. Sensitive Data Access | Daily 6:00 AM | Access by non-team-member to PII tables |

2. Configure alert routing:
   - Security-critical alerts (queries 2, 3, 8) -> Security team email + Slack channel
   - Operational alerts (queries 1, 4, 5, 6) -> Data engineering team Slack channel
   - Compliance alerts (query 7) -> Governance team weekly digest

3. Run each query once to validate results and confirm alert routing.

**Day 18-19 Deliverable**: 100% governance tag compliance, all audit queries deployed and alerting.

---

### Day 20: Final Retirement Plan and Engineering Handoff

**Morning: Finalize Legacy DAG Retirement (4 hours)**

1. Review the migration tracker and categorize all legacy DAGs:

   | Status | Action | Timeline |
   |--------|--------|----------|
   | Migrated + parity confirmed | Delete legacy DAG | Within hypercare window |
   | Migrated + in parallel execution | Continue parallel for 1 more week, then delete | Week 5 |
   | Not migrated (P4 / complex) | Document in Phase 2 backlog | Future engagement |
   | Not migrating (deprecated) | Disable and archive | Immediate |

2. For DAGs ready for final retirement:
   - Confirm all downstream consumers are using Lakeflow output tables
   - Take a final snapshot of the legacy DAG configuration for archival
   - Disable the legacy DAG (do not delete until end of hypercare window)
   - Update the migration tracker with retirement status

**Afternoon: Engineering Team Handoff (4 hours)**

3. Conduct a structured handoff session with the customer's data engineering team:

   **Handoff Agenda** (4 hours):
   ```
   0:00 - 0:30  Architecture overview: what was built and why
   0:30 - 1:00  Pipeline operations: how to monitor, troubleshoot, restart
   1:00 - 1:30  Adding new pipelines: step-by-step using templates
   1:30 - 2:00  Data quality: how to add/modify expectations, handle violations
   2:00 - 2:15  Break
   2:15 - 2:45  Governance: tagging new pipelines, running compliance reports
   2:45 - 3:15  FinOps: reading the dashboard, responding to cost alerts
   3:15 - 3:45  Incident response: escalation paths, common failure patterns and fixes
   3:45 - 4:00  Hypercare support model and contact information
   ```

4. Deliver the handoff documentation package:
   - Operations runbook (condensed version of this document for day-to-day reference)
   - Pipeline catalog (all migrated pipelines with metadata, tags, schedules)
   - Incident response playbook (common failure patterns and resolution steps)
   - DQ exceptions catalog (all expectations, thresholds, and tuning history)
   - FinOps cost review guide (monthly process, alert response, optimization checklist)
   - Governance maintenance guide (tagging new pipelines, running audit queries)

### Week 4 Milestone Checklist

- [ ] FinOps dashboard deployed with per-pipeline and per-team cost attribution
- [ ] Cost baseline established (legacy vs. Lakeflow comparison)
- [ ] Cost optimization quick wins implemented
- [ ] 100% governance tag compliance across all production pipelines
- [ ] All 8 audit queries deployed as scheduled Databricks SQL queries
- [ ] Audit alert routing configured and tested
- [ ] Legacy DAG retirement plan finalized with timeline
- [ ] Engineering team handoff session conducted (4 hours)
- [ ] Handoff documentation package delivered
- [ ] Week 4 / final review meeting conducted with executive stakeholders

### Week 4 Deliverables

| Deliverable | Format | Recipient |
|-------------|--------|-----------|
| FinOps Dashboard and Cost Baseline Report | SQL Dashboard + PDF Summary | Customer Data Eng Lead, Finance |
| Cost Optimization Recommendations | Document | Customer Data Eng Lead, Platform Admin |
| Governance Compliance Report (100%) | Query Output | Customer Data Eng Lead, Compliance |
| DAG Retirement Plan and Timeline | Spreadsheet | Customer Data Eng Lead, Platform Admin |
| Engineering Handoff Documentation Package | Markdown (committed to repo) | Customer Data Eng Team |
| Final Engagement Summary | Slide Deck + PDF | Executive Stakeholders |

---

## Hypercare Window (Days 21-50)

### Support Model

The 30-day hypercare window provides a safety net as the customer's team assumes full operational ownership.

| Week | Support Level | Activities |
|:----:|:------------:|------------|
| Week 5 (Days 21-25) | High | Daily check-in, same-day response to issues, final parallel DAG retirements |
| Week 6 (Days 26-30) | Medium | Every-other-day check-in, 4-hour response to issues, DQ threshold tuning |
| Week 7-8 (Days 31-40) | Low | Weekly check-in, next-business-day response, optimization recommendations |
| Week 9-10 (Days 41-50) | Minimal | On-demand support, final engagement closure, lessons learned |

### Weekly Health Check Report

During hypercare, produce a weekly report covering:

1. **Pipeline Health**: Run success rate, SLA compliance percentage, failure count by tier
2. **Data Quality**: Expectation pass rate, top violations, newly detected issues
3. **Cost Tracking**: Week-over-week DBU consumption, cost per pipeline trend, anomalies
4. **Governance**: Tag compliance percentage, audit alert summary, access anomalies
5. **Migration Status**: Remaining legacy DAGs, parallel execution status, retirement progress
6. **Action Items**: Open issues, optimization opportunities, customer team questions

### Hypercare Exit Criteria

The hypercare window closes when all of the following are met:

- [ ] All migrated pipelines running without BOD intervention for 2+ consecutive weeks
- [ ] Customer team has independently built and deployed at least 1 new pipeline
- [ ] All legacy DAGs marked for retirement have been disabled or deleted
- [ ] Governance compliance sustained at 100% for 2+ consecutive weeks
- [ ] No open SEV-1 or SEV-2 issues
- [ ] Customer team confirms readiness to operate independently
- [ ] Final lessons-learned session conducted and documented

---

## Stakeholder Communication Plan

### Communication Cadence

| Audience | Format | Frequency | Owner | Content |
|----------|--------|:---------:|-------|---------|
| Engagement Team | Daily standup | Daily 9:00 AM | BOD Senior Engineer | Blockers, progress, plan for the day |
| Customer Data Eng Team | Working session | Daily (Week 1-3), as-needed (Week 4) | BOD Senior Engineer | Technical collaboration, knowledge transfer |
| Customer Data Eng Lead | Status sync | 3x per week | BOD Engagement Lead | Progress against milestones, risks, decisions needed |
| Executive Stakeholders | Milestone review | Weekly (end of each week) | BOD Engagement Lead | Milestone completion, metrics, next week preview |
| Executive Stakeholders | Final readout | Day 20 | BOD Engagement Lead | Engagement outcomes, metrics, recommendations |
| All Stakeholders | Hypercare report | Weekly (Days 21-50) | BOD Senior Engineer | Pipeline health, DQ, cost, governance metrics |

### Status Report Template

**Subject**: Lakeflow Modernization — Week N Status

```
OVERALL STATUS: [GREEN / YELLOW / RED]

MILESTONES:
  Completed this week: [list]
  In progress: [list]
  At risk: [list with mitigation]

METRICS:
  Pipelines migrated (cumulative): X / target Y
  Legacy DAGs retired: X / target Y
  DQ expectations active: X
  Governance compliance: X%

RISKS AND ISSUES:
  [Risk ID]: [Description] — [Status: mitigated / monitoring / escalated]

NEXT WEEK PLAN:
  [Day-by-day summary of planned activities]

DECISIONS NEEDED:
  [List any decisions required from stakeholders]
```

---

## Daily Standup Agenda Template

**Duration**: 15 minutes (strict)
**Attendees**: BOD Engagement Team + Customer Data Engineering Lead
**Time**: 9:00 AM local time, daily

```
1. BLOCKERS (5 min)
   - Any blockers preventing progress? Resolve or escalate immediately.
   - Blockers from yesterday resolved? Confirm.

2. YESTERDAY (3 min)
   - What was completed yesterday?
   - Any deviations from plan? Why?

3. TODAY (3 min)
   - What is the plan for today?
   - Any dependencies on customer team actions?

4. RISKS (2 min)
   - Any new risks identified?
   - Updates on existing risks in the register?

5. METRICS (2 min)
   - Pipelines migrated (cumulative): ___
   - Pipelines in parallel execution: ___
   - Legacy DAGs retired: ___
   - Open issues: ___

NOTES:
  - Keep it brief. Detailed discussions go to a follow-up session.
  - Action items are logged with owner and due date.
  - If a blocker cannot be resolved in standup, schedule a breakout within 1 hour.
```

---

## Appendix A: Pre-Engagement Checklist

Send this checklist to the customer 2 weeks before Day 1. All items must be confirmed before the engagement starts.

- [ ] Databricks workspace provisioned and accessible
- [ ] Unity Catalog metastore created and assigned to the workspace
- [ ] Workspace admin access granted to BOD service principal and team members
- [ ] Legacy orchestrator access granted (read-only):
  - [ ] Airflow: UI access + metadata database read access + DAG folder access
  - [ ] ADF: Portal access + Reader role on ADF resource
  - [ ] Informatica: Repository Manager access + workflow export permissions
- [ ] Source system credentials documented and tested:
  - [ ] Database connection strings and credentials
  - [ ] API keys and OAuth tokens for SaaS sources
  - [ ] Network connectivity confirmed (firewall rules, VPN, private endpoints)
- [ ] Databricks secret scope created for credential storage
- [ ] Customer data engineering lead identified and calendar blocked for Weeks 1-4
- [ ] Customer platform admin identified and available for Days 1-2
- [ ] Customer analyst team identified for Day 15 workshop (5-10 people)
- [ ] Executive stakeholder identified for weekly milestone reviews
- [ ] Communication channels established (Slack channel, email distribution list)
- [ ] Existing documentation gathered:
  - [ ] Legacy pipeline inventory (if available)
  - [ ] Data dictionary or catalog
  - [ ] Current SLA definitions
  - [ ] Cost reports from legacy orchestrator

## Appendix B: Common Failure Patterns and Resolutions

| Failure Pattern | Symptoms | Root Cause | Resolution |
|----------------|----------|------------|------------|
| Cluster startup timeout | Pipeline stuck in "Starting" for 10+ minutes | Instance pool exhausted or cloud provider capacity | Check instance pool availability; switch to a different instance type or availability zone |
| Source connection failure | Pipeline fails at ingestion step with connection error | Credential rotation, network change, or source system maintenance | Verify credentials in secret scope; check network connectivity; confirm source system status |
| Schema mismatch | Pipeline fails with "AnalysisException: cannot resolve column" | Source system schema changed without notification | Run schema evolution audit query; update pipeline to handle new schema; add column-level expectations |
| Out of memory | Pipeline fails with OOM error on driver or worker | Data volume spike or inefficient transformation | Increase cluster size; optimize transformation (avoid collect/toPandas); add data sampling for development |
| DQ expectation failure | Pipeline completes but quarantines records | Data quality issue in source data | Review quarantined records; trace to source; adjust threshold if false positive; escalate to data producer if real issue |
| Concurrent write conflict | Pipeline fails with "ConcurrentModificationException" | Two pipelines writing to the same table simultaneously | Review pipeline scheduling; add dependency to prevent concurrent writes; use MERGE instead of overwrite |
| Permission denied | Pipeline fails with "PERMISSION_DENIED" on Unity Catalog object | Missing GRANT or run-as identity lacks access | Check pipeline run-as identity; verify grants on catalog/schema/table; review permission audit query |

## Appendix C: Pipeline Naming Convention

Consistent naming enables automated governance, monitoring, and cost attribution.

**Pattern**: `{domain}_{layer}_{entity}_{action}`

| Component | Description | Examples |
|-----------|-------------|---------|
| `domain` | Business domain | `sales`, `finance`, `customer`, `product` |
| `layer` | Medallion layer | `bronze`, `silver`, `gold` |
| `entity` | Primary data entity | `orders`, `transactions`, `users`, `inventory` |
| `action` | What the pipeline does | `ingest`, `cleanse`, `aggregate`, `snapshot` |

**Examples**:
- `sales_bronze_orders_ingest` — Ingests raw sales orders into bronze
- `sales_silver_orders_cleanse` — Cleans and deduplicates sales orders
- `finance_gold_revenue_aggregate` — Aggregates revenue metrics for reporting
- `customer_silver_profiles_snapshot` — Creates SCD Type 2 snapshots of customer profiles
