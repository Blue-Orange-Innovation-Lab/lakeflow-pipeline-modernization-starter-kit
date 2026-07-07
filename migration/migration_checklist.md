# Airflow-to-Lakeflow Migration Checklist

**Blue Orange Digital -- Lakeflow Pipeline Modernization Starter Kit**

This checklist guides a structured migration from Apache Airflow to Databricks Lakeflow (Declarative Pipelines + Lakeflow Jobs). Each section contains actionable items with clear owners, acceptance criteria, and references to automation notebooks in this repository.

---

## Phase 0: Pre-Migration Assessment

**Goal:** Build a complete inventory of Airflow workloads and score them for migration complexity.

### Source Inventory

- [ ] **Catalog all Airflow DAGs** -- export the list from Airflow metadata DB (`SELECT dag_id, schedule_interval, is_paused FROM dag`). Record DAG count, active vs. paused, and owning team.
- [ ] **Export DAG source files** -- copy all DAG Python files to a Unity Catalog Volume or cloud storage path accessible from Databricks (e.g., `/Volumes/main/migration/airflow_dags`).
- [ ] **Document Airflow infrastructure** -- record Airflow version, executor type (Celery/Kubernetes/Local), number of workers, metadata DB engine, log storage location, and plugin inventory.
- [ ] **Inventory Airflow Connections** -- export connection IDs, types, and host/schema info (not passwords) using `airflow connections list --output json`. Identify which map to Unity Catalog connections, Databricks secrets, or service principals.
- [ ] **Inventory Airflow Variables** -- export variable keys using `airflow variables list`. Classify each as a Databricks job parameter, secret, or cluster environment variable.
- [ ] **Catalog custom operators and plugins** -- list all files under `plugins/`, `operators/`, `hooks/`, and `sensors/` directories. These require manual rewrite and are the highest-effort items.

### DAG Audit

- [ ] **Run the DAG Assessment notebook** -- execute `migration/airflow_dag_assessment.py` against your exported DAGs. Review the output Delta table for complexity scores.
- [ ] **Review CRITICAL-priority DAGs** -- for each DAG scored CRITICAL (23-30), create a dedicated migration design document addressing custom operators, cross-system dependencies, and data-aware scheduling patterns.
- [ ] **Identify DAGs suitable for Lakeflow Declarative Pipelines** -- DAGs that are purely ETL (read -> transform -> write) with Delta/Parquet sources are strong candidates for DLT refactoring rather than Lakeflow Jobs conversion.
- [ ] **Identify DAGs suitable for direct Lakeflow Jobs conversion** -- orchestration DAGs, multi-system workflows, and notification-heavy DAGs map well to Lakeflow Jobs tasks.
- [ ] **Flag DAGs for retirement** -- identify paused, broken, or obsolete DAGs that should be decommissioned rather than migrated.

### Dependency Mapping

- [ ] **Map cross-DAG dependencies** -- extract `ExternalTaskSensor` and `TriggerDagRunOperator` references to build a DAG dependency graph. Identify migration batches that must move together.
- [ ] **Map external system dependencies** -- for each external system (databases, APIs, cloud services, SFTP endpoints), confirm connectivity from the Databricks workspace.
- [ ] **Identify shared data contracts** -- document tables, files, and API endpoints that multiple DAGs read from or write to. These are migration coupling points.
- [ ] **Map secret and credential dependencies** -- for each Airflow Connection, identify the target Databricks secret scope and key name.

---

## Phase 1: Environment Setup

**Goal:** Prepare the Databricks workspace, Unity Catalog, and supporting infrastructure.

### Lakeflow Workspace Configuration

- [ ] **Provision or verify Databricks workspace** -- confirm the workspace is on a runtime version that supports Lakeflow Declarative Pipelines (DBR 13.3 LTS or later recommended).
- [ ] **Enable Unity Catalog** -- verify UC is enabled and a metastore is assigned to the workspace. Create the target catalog and schemas for migrated pipelines.
  ```sql
  -- CUSTOMIZE: catalog and schema names
  CREATE CATALOG IF NOT EXISTS analytics;
  CREATE SCHEMA IF NOT EXISTS analytics.bronze;
  CREATE SCHEMA IF NOT EXISTS analytics.silver;
  CREATE SCHEMA IF NOT EXISTS analytics.gold;
  CREATE SCHEMA IF NOT EXISTS analytics.migration;
  ```
- [ ] **Configure cluster policies** -- create or update cluster policies for Lakeflow Jobs compute. Set defaults for instance types, autoscaling, spot pricing, and data security mode.
- [ ] **Set up Databricks Asset Bundles** -- initialize a bundle project for managing Lakeflow Jobs and DLT pipeline definitions as code. See [Databricks documentation](https://docs.databricks.com/en/dev-tools/bundles/).
- [ ] **Configure workspace repos** -- set up a Git repo connection for the migrated notebook code.

### Unity Catalog Configuration

- [ ] **Create external locations** -- register cloud storage paths (S3, ADLS, GCS) used by Airflow DAGs as UC external locations with appropriate storage credentials.
- [ ] **Create UC connections** -- for each external database (Postgres, MySQL, Snowflake, etc.) accessed by Airflow, create a Unity Catalog connection.
  ```sql
  -- CUSTOMIZE: connection details
  CREATE CONNECTION IF NOT EXISTS warehouse_postgres
  TYPE POSTGRESQL
  OPTIONS (
    host 'db.example.com',
    port '5432',
    user secret('migration-scope', 'pg-user'),
    password secret('migration-scope', 'pg-password')
  );
  ```
- [ ] **Set up Volumes** -- create UC Volumes for any file-based data currently accessed via DBFS, local mounts, or SFTP staging.
- [ ] **Configure access controls** -- grant appropriate permissions on catalogs, schemas, tables, and external locations to the service principals and groups that will run migrated jobs.

### Secrets Migration

- [ ] **Create Databricks secret scopes** -- one scope per logical environment or team.
  ```bash
  # CUSTOMIZE: scope names
  databricks secrets create-scope migration-scope
  databricks secrets create-scope analytics-prod
  ```
- [ ] **Migrate credentials** -- for each Airflow Connection, store the credentials in the corresponding Databricks secret scope. Never store secrets in notebook code or job parameters.
  ```bash
  # CUSTOMIZE: secret keys and values
  databricks secrets put-secret migration-scope pg-user --string-value "..."
  databricks secrets put-secret migration-scope pg-password --string-value "..."
  ```
- [ ] **Verify secret access** -- confirm that job service principals and cluster users can read the required secrets. Test with `dbutils.secrets.get(scope="migration-scope", key="pg-user")`.
- [ ] **Remove hardcoded credentials** -- audit migrated notebooks for any hardcoded passwords, tokens, or API keys. Replace with `dbutils.secrets.get()` calls.

### Monitoring and Alerting Setup

- [ ] **Configure email notifications** -- set up email notification destinations in the Databricks workspace for job success/failure alerts.
- [ ] **Configure Slack/PagerDuty integration** -- if Airflow DAGs used Slack or PagerDuty callbacks, configure equivalent webhook notification destinations in Databricks.
- [ ] **Set up Databricks SQL alerts** -- create SQL-based alerts on pipeline quality metrics tables for data quality monitoring.
- [ ] **Establish SLA monitoring** -- define expected completion times for each migrated job. Use Lakeflow Jobs timeout settings and notification triggers.

---

## Phase 2: Migration Execution

**Goal:** Convert and deploy Airflow DAGs to Lakeflow in priority order.

### Priority Ordering

- [ ] **Establish migration waves** -- group DAGs into waves based on the assessment scores and dependency graph:
  - **Wave 1:** LOW complexity, no cross-DAG dependencies (build confidence)
  - **Wave 2:** MEDIUM complexity, self-contained workflows
  - **Wave 3:** HIGH complexity, cross-system integrations
  - **Wave 4:** CRITICAL complexity, architectural redesign required
- [ ] **Identify pilot DAGs** -- select 2-3 representative LOW-complexity DAGs as the pilot. These prove the migration pattern end-to-end before scaling.
- [ ] **Schedule migration sprints** -- allocate 1-2 week sprints per wave with clear ownership. Each sprint: convert, validate, deploy, monitor.

### Batch Migration Process

For each DAG in the current wave:

- [ ] **Run the DAG Converter notebook** -- execute `migration/dag_converter.py` to generate initial Lakeflow Jobs YAML.
- [ ] **Review and customize generated YAML** -- search for `# CUSTOMIZE` markers. Update cluster configs, notebook paths, warehouse IDs, and secret references.
- [ ] **Create migrated notebooks** -- for each `notebook_task` in the generated YAML, create the corresponding Databricks notebook:
  - `PythonOperator` -- extract the callable and its imports into a notebook.
  - `BashOperator` -- wrap the bash command in a `%sh` cell or `subprocess.run()`.
  - `SparkSubmitOperator` -- adapt the Spark application to run as a notebook or `spark_python_task`.
  - `SQL operators` -- place SQL in a `sql_task` query or a notebook with `spark.sql()`.
- [ ] **Migrate XCom patterns** -- replace `xcom_push`/`xcom_pull` with one of:
  - Lakeflow Jobs task values (`dbutils.jobs.taskValues.set()` / `.get()`)
  - Intermediate Delta tables
  - Job parameters passed between tasks
- [ ] **Migrate Airflow Variables** -- replace `Variable.get()` with:
  - `dbutils.widgets.get()` for job-level parameters
  - `dbutils.secrets.get()` for sensitive values
  - Spark config or environment variables for cluster-level settings
- [ ] **Handle branching logic** -- convert `BranchPythonOperator` to:
  - Lakeflow Jobs `condition_task` with `run_if` expressions
  - A gate notebook that calls `dbutils.notebook.exit("skip")` to control downstream flow
- [ ] **Handle sensors** -- convert Airflow sensors to:
  - File-arrival triggers (for `S3KeySensor`, `FileSensor`)
  - Lakeflow Jobs `depends_on` (for `ExternalTaskSensor`)
  - Polling notebooks with retry logic (for `HttpSensor`, `SqlSensor`)

### Validation Per DAG

- [ ] **Deploy to non-production workspace** -- push the Lakeflow Jobs config via Databricks Asset Bundles to a staging/dev workspace.
- [ ] **Dry-run execution** -- trigger a manual run and verify:
  - All tasks complete successfully
  - Output data matches expected schema
  - Execution time is within acceptable range
  - Error handling works (intentionally fail a task and verify retry/notification)
- [ ] **Data reconciliation** -- compare output of the migrated Lakeflow Job against the last successful Airflow run:
  - Row counts match
  - Checksums / hash aggregates match for key columns
  - No data loss or duplication
- [ ] **Update the conversion log** -- record pass/fail status in the `dag_conversion_log` Delta table.

---

## Phase 3: Post-Migration Validation

**Goal:** Confirm migrated pipelines meet production SLAs and data quality standards.

### Data Reconciliation

- [ ] **Automated reconciliation queries** -- for each migrated pipeline, create a reconciliation notebook that compares:
  ```sql
  -- CUSTOMIZE: table names
  SELECT
    'airflow' AS source,
    COUNT(*) AS row_count,
    SUM(HASH(key_col_1, key_col_2)) AS hash_sum
  FROM legacy_output_table
  UNION ALL
  SELECT
    'lakeflow' AS source,
    COUNT(*) AS row_count,
    SUM(HASH(key_col_1, key_col_2)) AS hash_sum
  FROM migrated_output_table;
  ```
- [ ] **Run reconciliation for 3+ consecutive scheduled runs** -- a single matching run is not sufficient. Verify consistency across multiple execution windows.
- [ ] **Document reconciliation results** -- store results in a Delta table for audit trail.
- [ ] **Sign off reconciliation** -- data owner for each pipeline confirms data parity.

### SLA Verification

- [ ] **Compare execution times** -- measure p50 and p95 execution times for Lakeflow Jobs vs. the equivalent Airflow DAG runs. Flag any regressions greater than 20%.
- [ ] **Verify schedule accuracy** -- confirm Lakeflow Jobs trigger at the correct times using the Jobs run history API.
- [ ] **Verify timeout behavior** -- confirm that jobs exceeding the timeout threshold are terminated and notifications are sent.
- [ ] **Verify retry behavior** -- confirm retry policies work as configured (max retries, backoff).
- [ ] **Load test** -- for high-volume pipelines, run a load test with production-scale data to validate cluster sizing and autoscaling.

### Monitoring Setup

- [ ] **Dashboard creation** -- build a Databricks SQL dashboard showing:
  - Job run success/failure rates over time
  - Average execution duration by job
  - Data freshness (time since last successful write to each target table)
  - Cost per job run (DBU consumption)
- [ ] **Alert configuration** -- verify that all production Lakeflow Jobs have:
  - Failure notification (email + Slack/PagerDuty)
  - Duration anomaly alerts (>2x normal runtime)
  - Data quality check integration (link to `data_quality/` framework)
- [ ] **Runbook creation** -- for each migrated job, document:
  - What the job does (business purpose)
  - Expected schedule and SLA
  - Common failure modes and remediation steps
  - Escalation contacts
  - Link to the corresponding entry in `runbook/` directory

---

## Phase 4: Parallel Run and Cutover

**Goal:** Run Airflow and Lakeflow in parallel, then decommission Airflow.

### Parallel Run Period

- [ ] **Enable dual-write** -- configure both Airflow DAGs and Lakeflow Jobs to run on the same schedule, writing to separate output locations (e.g., `legacy_schema.table` vs. `migrated_schema.table`).
- [ ] **Define parallel run duration** -- minimum 2 weeks for LOW/MEDIUM complexity, 4 weeks for HIGH/CRITICAL. Document the agreed duration per wave.
- [ ] **Automated comparison** -- schedule daily reconciliation jobs that compare Airflow and Lakeflow outputs. Alert on any discrepancy.
- [ ] **Stakeholder review** -- present parallel run results to data consumers (analysts, ML engineers, downstream teams) for sign-off.

### Cutover

- [ ] **Announce cutover window** -- notify all stakeholders at least 1 week before the cutover date. Include rollback plan.
- [ ] **Pause Airflow DAGs** -- pause (do not delete) all DAGs in the current migration wave.
  ```bash
  # CUSTOMIZE: DAG IDs
  airflow dags pause daily_etl_pipeline
  airflow dags pause fan_out_fan_in_pipeline
  ```
- [ ] **Unpause Lakeflow Jobs** -- change schedule `pause_status` from `PAUSED` to `UNPAUSED` for all migrated jobs.
- [ ] **Update downstream consumers** -- redirect any systems reading from legacy output tables/paths to the new UC locations. Update BI dashboards, ML feature stores, and API data sources.
- [ ] **Verify first unattended run** -- monitor the first scheduled Lakeflow Jobs execution after cutover. Confirm success and data delivery.
- [ ] **48-hour watch period** -- maintain heightened monitoring for 48 hours post-cutover. Keep Airflow DAGs paused (not deleted) as a rollback option.

### Rollback Plan

- [ ] **Document rollback triggers** -- define specific conditions that warrant rollback (e.g., >2 consecutive failures, data quality below threshold, SLA breach on critical pipeline).
- [ ] **Rollback procedure:**
  1. Pause the Lakeflow Job.
  2. Unpause the Airflow DAG.
  3. Trigger a manual Airflow DAG run to fill any gap.
  4. Notify stakeholders.
  5. Create a post-incident report documenting the failure and required fixes.
- [ ] **Test the rollback procedure** -- during the parallel run, intentionally pause the Lakeflow Job and verify the Airflow DAG resumes correctly.

---

## Phase 5: Airflow Decommission

**Goal:** Safely retire Airflow infrastructure after all DAGs are migrated.

### Pre-Decommission Checks

- [ ] **Confirm all DAGs are migrated or retired** -- verify that every active Airflow DAG has a corresponding Lakeflow Job or has been explicitly marked for retirement with stakeholder approval.
- [ ] **Confirm no remaining dependencies** -- verify that no external systems (cron jobs, CI/CD pipelines, monitoring tools) depend on Airflow's REST API, CLI, or metadata DB.
- [ ] **Archive Airflow metadata** -- export final DAG run history, task instance logs, and XCom data to cloud storage or a Delta table for audit purposes.
  ```bash
  # CUSTOMIZE: paths
  pg_dump airflow_metadata > /archive/airflow_metadata_final.sql
  ```
- [ ] **Archive DAG source code** -- ensure all Airflow DAG source files are committed to version control with a clear tag (e.g., `airflow-final-archive`).

### Infrastructure Cleanup

- [ ] **Decommission Airflow workers** -- scale down Celery/Kubernetes workers. If running on managed Airflow (MWAA, Cloud Composer, Astronomer), initiate environment deletion.
- [ ] **Decommission Airflow scheduler and webserver** -- shut down scheduler and webserver processes. Remove systemd units, Docker containers, or Kubernetes deployments.
- [ ] **Decommission metadata database** -- after archiving, decommission the Airflow metadata Postgres/MySQL database. Retain the archive dump for the organization's data retention period.
- [ ] **Remove Airflow IAM roles and service accounts** -- delete or disable cloud IAM roles, service accounts, and API keys that were dedicated to Airflow.
- [ ] **Remove Airflow secrets** -- delete Airflow-specific secrets from cloud secret managers (AWS Secrets Manager, Azure Key Vault, GCP Secret Manager) after confirming they are replicated in Databricks secret scopes.
- [ ] **Clean up networking** -- remove firewall rules, VPN configurations, and private endpoints that were dedicated to Airflow connectivity.
- [ ] **Update DNS and load balancers** -- remove any DNS records or load balancer configurations pointing to the Airflow webserver.

### Documentation and Knowledge Transfer

- [ ] **Update architecture diagrams** -- replace Airflow components with Lakeflow equivalents in all architecture documentation.
- [ ] **Update runbooks** -- ensure `runbook/` entries reference Lakeflow Jobs rather than Airflow DAGs.
- [ ] **Update onboarding docs** -- revise developer onboarding to cover Lakeflow Declarative Pipelines and Lakeflow Jobs instead of Airflow.
- [ ] **Conduct knowledge transfer session** -- present the new Lakeflow architecture to the data engineering team, covering:
  - How to create new pipelines
  - How to monitor and troubleshoot
  - How to deploy via Databricks Asset Bundles
  - Where to find migrated notebooks and YAML configs
- [ ] **Final migration report** -- produce a summary document for leadership:
  - Total DAGs migrated vs. retired
  - Migration timeline and effort
  - Cost comparison (Airflow infrastructure vs. Lakeflow compute)
  - Performance comparison (execution times, reliability)
  - Lessons learned

---

## Quick Reference: Airflow-to-Lakeflow Concept Mapping

| Airflow Concept | Lakeflow Equivalent | Notes |
|---|---|---|
| DAG | Lakeflow Job | Top-level workflow definition |
| Task / Operator | Job Task | `notebook_task`, `spark_python_task`, `sql_task`, etc. |
| `>>` dependencies | `depends_on` | Task dependency within a job |
| `schedule_interval` | `schedule.quartz_cron_expression` | 5-field cron becomes 6-field Quartz |
| `ExternalTaskSensor` | Cross-job dependency or trigger | Use `run_job_task` or event-based trigger |
| `TriggerDagRunOperator` | `run_job_task` | Triggers another Lakeflow Job |
| XCom | `dbutils.jobs.taskValues` / Delta table | Prefer Delta for large payloads |
| Airflow Variable | Job parameter / `dbutils.secrets` | Sensitive values go to secrets |
| Airflow Connection | UC Connection / Databricks secret scope | Use UC connections for databases |
| `BranchPythonOperator` | `condition_task` / `run_if` | Conditional task execution |
| `S3KeySensor` / `FileSensor` | File-arrival trigger / Auto Loader | Event-driven ingestion |
| `@daily` / cron preset | Quartz cron in schedule config | See converter notebook |
| Airflow UI | Databricks Jobs UI / SQL Dashboard | Monitoring and run history |
| `airflow dags trigger` | Jobs API `POST /jobs/run-now` | Programmatic triggering |
| DAG tags | Job tags | Key-value metadata |
| Task retries | Job task retry policy | `max_retries`, `min_retry_interval_millis` |
| SLA miss callback | Job timeout + notification | Timeout triggers email/webhook |
| Airflow pools | Cluster policies / max concurrent runs | Resource governance |
| Airflow plugins | Workspace libraries / cluster init scripts | Custom code packaging |

---

## Automation Notebooks Reference

| Notebook | Purpose |
|---|---|
| `migration/airflow_dag_assessment.py` | Parse and score DAGs for migration complexity |
| `migration/dag_converter.py` | Convert Airflow DAGs to Lakeflow Jobs YAML |
| `data_quality/` | Post-migration data quality checks |
| `runbook/` | Operational runbooks for migrated pipelines |
| `finops/` | Cost monitoring for Lakeflow compute |
