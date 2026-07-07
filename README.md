[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Databricks Asset Bundle](https://img.shields.io/badge/Databricks-Asset_Bundle-FF3621?logo=databricks&logoColor=white)](https://docs.databricks.com/dev-tools/bundles/)

# Lakeflow Pipeline Modernization Starter Kit

**Retire Airflow in 30 days.** Move your pipelines to Lakeflow — with AI-driven operations, 100+ connectors, and data quality governance built in from day one.

*A Brickbuilder Accelerator by [Blue Orange Digital](https://www.blueorange.digital)*

---

## Architecture

```
                           Lakeflow Pipeline Modernization
  ┌──────────────────────────────────────────────────────────────────────────────┐
  │                                                                              │
  │  ┌─────────────────┐    ┌──────────────┐    ┌────────────────────────────┐  │
  │  │ Legacy           │    │  Migration   │    │  Lakeflow Pipelines        │  │
  │  │ Orchestration    │───>│  Playbook    │───>│                            │  │
  │  │                  │    │              │    │  ┌───────┐ ┌───────┐ ┌───┐ │  │
  │  │ - Apache Airflow │    │ - Assessment │    │  │Bronze │>│Silver │>│Gold│ │  │
  │  │ - Azure ADF      │    │ - Mapping    │    │  └───┬───┘ └───┬───┘ └─┬─┘ │  │
  │  │ - Cron jobs      │    │ - Cutover    │    │      │         │       │   │  │
  │  │ - Custom scripts │    │   runbook    │    │  UC Data Quality (all layers)│  │
  │  └─────────────────┘    └──────────────┘    └────────────────────────────┘  │
  │                                                        │                     │
  │  ┌─────────────────┐                      ┌────────────┴──────────────────┐  │
  │  │ Lakeflow Connect│─── 100+ connectors──>│ ZeroOps Monitoring            │  │
  │  │ & Designer      │   (SaaS, DB, files)  │                               │  │
  │  │                  │                      │ - Genie AI alerts             │  │
  │  │ Analyst          │                      │ - Auto-recovery               │  │
  │  │ self-service     │                      │ - FinOps dashboard            │  │
  │  └─────────────────┘                      └───────────────────────────────┘  │
  │                                                                              │
  └──────────────────────────────────────────────────────────────────────────────┘
```

---

## What's Included

| # | Component | Description | Directory |
|---|-----------|-------------|-----------|
| 1 | **Medallion Pipeline** | Bronze-Silver-Gold pattern with auto-schema evolution and incremental processing | `pipelines/` |
| 2 | **SCD Type 2 Pipeline** | Slowly Changing Dimensions with history tracking and merge semantics | `pipelines/` |
| 3 | **CDC Streaming Pipeline** | Continuous change data capture with exactly-once guarantees | `pipelines/` |
| 4 | **Snapshot Backfill Pipeline** | Historical data loading for initial migration and catch-up scenarios | `pipelines/` |
| 5 | **Streaming Zerobus Pipeline** | Event-driven ingestion using Databricks Zerobus for zero-latency streaming | `pipelines/` |
| 6 | **Data Quality Framework** | Unity Catalog expectations, quarantine patterns, and health monitoring | `data_quality/` |
| 7 | **Migration Playbook** | Assessment templates, DAG-to-Lakeflow mapping, and cutover runbook | `migration/` |
| 8 | **ZeroOps Monitoring** | Genie-powered alerting, auto-recovery playbooks, and operational dashboards | `zeroops/` |
| 9 | **FinOps Dashboard** | Pipeline cost attribution, anomaly detection, and optimization recommendations | `finops/` |

---

## Quick Start

### Prerequisites

- Databricks workspace (Premium or Enterprise tier)
- Unity Catalog enabled with a metastore attached
- Databricks CLI v0.230+ ([installation guide](https://docs.databricks.com/dev-tools/cli/install.html))
- Python 3.10 or later
- Git

### 1. Clone the repository

```bash
git clone https://github.com/BlueOrangeDigital/lakeflow-pipeline-modernization-starter-kit.git
cd lakeflow-pipeline-modernization-starter-kit
```

### 2. Authenticate with Databricks

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
```

### 3. Configure variables

Edit `databricks.yml` or pass variables at deploy time:

```bash
databricks bundle deploy --target dev \
  --var warehouse_id=<your-warehouse-id> \
  --var notification_email=team@yourcompany.com
```

### 4. Run the migration assessment

```bash
python migration/assess.py \
  --airflow-dag-dir /path/to/dags \
  --output migration/assessment_report.json
```

Review the output to understand which DAGs map to which Lakeflow pipeline patterns.

### 5. Deploy your first pipeline

```bash
# Validate the bundle configuration
databricks bundle validate --target dev

# Deploy all resources to the dev workspace
databricks bundle deploy --target dev

# Run the medallion pipeline
databricks bundle run medallion --target dev
```

### 6. Enable ZeroOps monitoring

```bash
# Deploy the monitoring dashboards and alert configurations
databricks bundle run --target dev
```

Review the ZeroOps dashboard in your Databricks SQL workspace. Configure Genie alert thresholds in the `zeroops/` configuration files.

### 7. Deploy the FinOps dashboard

The FinOps dashboard deploys automatically with `databricks bundle deploy`. Open it from the Databricks SQL Dashboards section to view pipeline cost attribution and anomaly detection.

---

## Directory Structure

```
lakeflow-pipeline-modernization-starter-kit/
├── databricks.yml              # Databricks Asset Bundle configuration
├── LICENSE                     # Apache 2.0
├── README.md                   # This file
│
├── pipelines/                  # Lakeflow Spark Declarative Pipeline notebooks
│   ├── medallion_pipeline.py           # Bronze > Silver > Gold
│   ├── scd_type2_pipeline.py           # Slowly Changing Dimensions
│   ├── cdc_streaming_pipeline.py       # Change Data Capture (continuous)
│   ├── snapshot_backfill_pipeline.py   # Historical backfill
│   └── streaming_zerobus_pipeline.py   # Zerobus event streaming
│
├── connectors/                 # Lakeflow Connect ingestion configurations
│   └── (connector configs)             # SaaS, database, file-based sources
│
├── data_quality/               # Unity Catalog data quality framework
│   └── expectations/                   # Expectation definitions per table
│
├── designer/                   # Lakeflow Designer assets for analyst self-service
│   └── (visual pipeline definitions)
│
├── finops/                     # FinOps cost monitoring and dashboards
│   └── pipeline_finops_dashboard.lvdash.json
│
├── governance/                 # Unity Catalog governance policies
│   └── (access policies, tagging rules)
│
├── migration/                  # Airflow-to-Lakeflow migration tooling
│   ├── assess.py                       # DAG assessment script
│   └── (mapping templates, runbooks)
│
├── runbook/                    # Operational runbooks for day-2 operations
│   └── (incident response, scaling guides)
│
└── zeroops/                    # ZeroOps monitoring and auto-recovery
    └── (alert configs, Genie prompts)
```

---

## Components

### Medallion Pipeline

The medallion pipeline implements the Bronze-Silver-Gold pattern using Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables). Bronze tables ingest raw data with minimal transformation and full audit columns. Silver tables apply schema enforcement, deduplication, and data quality expectations. Gold tables produce business-level aggregates and metrics ready for consumption by analysts and downstream applications.

Key features: auto-loader for incremental file ingestion, schema evolution handling, expectations-based data quality gates between layers, and Photon acceleration for compute-intensive transformations.

### SCD Type 2 Pipeline

Manages slowly changing dimensions with full history tracking. When a source record changes, the pipeline closes the current version (sets an `_end_date` and `_is_current = false`) and inserts a new version. This preserves a complete audit trail while keeping the current-state view simple to query.

Key features: APPLY CHANGES INTO syntax for merge semantics, surrogate key generation, configurable business key columns, and soft-delete handling.

### CDC Streaming Pipeline

Captures change data in real time from source systems using Databricks Auto Loader or direct Kafka/Kinesis integration. Runs in continuous mode with exactly-once processing guarantees. Ideal for operational databases where low-latency replication is required.

Key features: continuous processing mode, exactly-once semantics via checkpoint management, automatic schema drift detection, and dead-letter quarantine for malformed records.

### Snapshot Backfill Pipeline

Handles the initial historical load when migrating from a legacy system. Designed to process large volumes of historical data efficiently using partition-aware reads and adaptive query execution. Runs as a triggered (batch) pipeline that can be scheduled or executed on demand.

Key features: partition pruning for efficient reads, configurable batch sizing, idempotent writes for safe re-runs, and progress tracking for long-running backfills.

### Streaming Zerobus Pipeline

Event-driven ingestion pipeline built on Databricks Zerobus for zero-latency streaming. Consumes events from internal and external producers with automatic back-pressure handling. Runs continuously with sub-second latency targets.

Key features: Zerobus native integration, automatic back-pressure management, event deduplication, and schema registry integration for Avro/Protobuf payloads.

### Data Quality Framework

A reusable data quality framework built on Unity Catalog expectations. Define expectations as declarative YAML or SQL expressions, attach them to any Lakeflow pipeline table, and monitor pass/fail rates through the Data Quality Health Dashboard. Failed records are routed to quarantine tables for investigation rather than silently dropped.

Key features: declarative expectation definitions, quarantine routing, health monitoring dashboard, expectation drift detection, and integration with Unity Catalog lineage.

### Migration Playbook

Step-by-step guides and tooling for migrating from Apache Airflow, Azure Data Factory, or custom cron-based orchestration to Lakeflow. Includes an automated assessment script that analyzes existing DAGs and recommends target Lakeflow pipeline patterns, a mapping template for tracking migration progress, and a cutover runbook for production switchover.

### ZeroOps Monitoring

AI-driven operational monitoring powered by Databricks Genie. Surfaces pipeline health anomalies, predicts failures before they happen, and triggers auto-recovery playbooks. Reduces on-call burden by resolving common issues (cluster scaling, transient failures, schema drift) without human intervention.

### FinOps Dashboard

Attributes compute and storage costs to individual Lakeflow pipelines using Databricks system table billing records. Tracks cost trends over time, detects anomalous spend, and surfaces optimization recommendations (right-sizing clusters, reducing unnecessary materializations, Photon utilization).

---

## Technology Stack

| Databricks Product | Role in This Kit |
|--------------------|------------------|
| **Lakeflow Spark Declarative Pipelines** | Core pipeline orchestration and transformation engine |
| **Lakeflow Designer** | Visual pipeline builder for analyst self-service |
| **Lakeflow Connect** | 100+ pre-built connectors for SaaS, databases, and file sources |
| **Databricks Jobs** | Pipeline scheduling, orchestration, and dependency management |
| **Genie ZeroOps** | AI-driven monitoring, anomaly detection, and auto-recovery |
| **Zerobus** | Zero-latency event streaming and back-pressure management |
| **Unity Catalog Data Quality** | Declarative expectations, quarantine routing, and lineage |
| **Databricks SQL** | Cost attribution queries and FinOps dashboards |
| **AI/BI Dashboards** | Executive-level reporting and operational monitoring |

---

## Related Accelerators

This kit is part of the Blue Orange Digital Brickbuilder Accelerator series. Combine it with these companion kits for comprehensive Databricks platform governance:

- **[Acc #2 — Databricks FinOps Starter Kit](https://github.com/BlueOrangeDigital/databricks-finops-starter-kit)** — Full FinOps framework with system table analytics, cost allocation, and chargeback dashboards.
- **[Acc #3 — Unity Catalog Data Quality Starter Kit](https://github.com/BlueOrangeDigital/uc-data-quality-starter-kit)** — Deep-dive data quality framework with expectation libraries, profiling, and remediation workflows.
- **[Acc #5 — Streaming & Real-Time Analytics Starter Kit](https://github.com/BlueOrangeDigital/streaming-analytics-starter-kit)** — Production-grade streaming patterns with Structured Streaming, Zerobus, and real-time dashboards.

---

## Contributing

We welcome contributions. Please follow these conventions:

- **SQL** — Uppercase keywords (`SELECT`, `FROM`, `WHERE`). One clause per line. Use CTEs over subqueries.
- **Python** — PEP 8 formatting. Type hints on all function signatures. Docstrings on public functions.
- **YAML** — 2-space indentation. Comments for every non-obvious configuration value.
- **Commits** — Conventional Commits format (`feat:`, `fix:`, `docs:`, `chore:`).

To contribute:

1. Fork the repository
2. Create a feature branch (`feat/your-feature-name`)
3. Make your changes with tests where applicable
4. Submit a pull request with a clear description

---

## License

This project is licensed under the [Apache License 2.0](LICENSE).

You are free to use, modify, and distribute this software in compliance with the license terms. See the `LICENSE` file for details.

---

## Credit

Built by **[Blue Orange Digital](https://www.blueorange.digital)** — Brickbuilder-certified Databricks partner.

We help enterprises modernize their data platforms, migrate legacy orchestration to Lakeflow, and operationalize Databricks with FinOps, data quality, and governance best practices.
