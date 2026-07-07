# Source Inventory Template — Phase 0 Assessment

> **Purpose:** Catalog all client data sources during the Phase 0 discovery sprint
> to determine Lakeflow Connect compatibility, free tier eligibility, and migration
> complexity. This template is the single source of truth for ingestion planning.
>
> **Maintained by:** Blue Orange Digital

---

## Instructions

1. Complete the **Source Inventory** table below for every data source the client uses.
2. Fill in the **Volume Analysis** section to validate against Lakeflow Connect free tier limits.
3. Use the **Decision Matrix** to classify each source into the appropriate ingestion path.
4. Review with the client's engineering and data teams before finalizing.

---

## Source Inventory

| # | Source Name | System Type | Current Integration Method | Data Volume (GB/day) | Record Count/day | Refresh Frequency | Business Criticality | Lakeflow Connect Compatible | Free Tier Eligible | Migration Complexity | Notes |
|---|-------------|-------------|---------------------------|---------------------|-----------------|-------------------|---------------------|---------------------------|-------------------|---------------------|-------|
| 1 | Salesforce CRM | CRM/Sales | Custom Airflow DAG + Bulk API | 2.5 | 850,000 | Hourly | P1 | Y | Y | Low | CDC available on Enterprise Edition; existing DAG can be retired |
| 2 | SAP S/4HANA Finance | ERP/Finance | SAP BW extractors to on-prem SQL | 45.0 | 12,000,000 | Daily | P1 | Y | N | High | CDS views preferred over direct table reads; exceeds free tier DBU limits |
| 3 | PostgreSQL (App DB) | Database | pg_dump to S3 + Glue crawler | 8.0 | 5,200,000 | Every 6 hours | P1 | Y | Y | Medium | Enable logical replication for CDC; read replica recommended |
| 4 | Snowflake Analytics | Data Warehouse | Snowpipe + dbt | 15.0 | 3,000,000 | Hourly | P2 | Y | Y | Low | Key pair auth; leverage Snowflake streams for change tracking |
| 5 | Apache Kafka (Events) | Streaming | Custom Spark Structured Streaming | 120.0 | 95,000,000 | Continuous | P1 | Y | Y | Medium | Avro + Schema Registry; monitor consumer lag closely |
| 6 | Stripe Payments | SaaS | Fivetran (existing) | 0.3 | 45,000 | Hourly | P2 | Y | Y | Low | Restricted read-only API key; existing Fivetran can migrate to Connect |
| 7 | Internal REST API | Custom | Python scripts + cron | 1.2 | 200,000 | Daily | P3 | N | N/A | High | No Lakeflow connector available; requires custom Auto Loader pipeline |
| 8 | SFTP File Drops | File Transfer | Manual download + upload | 0.5 | 15,000 | Daily | P4 | N | N/A | Medium | Mount SFTP to cloud storage, then use Auto Loader |
| 9 | MongoDB Atlas | Database | mongodump to S3 | 3.0 | 1,800,000 | Daily | P2 | Y | Y | Medium | Change streams for real-time CDC; schema inference for polymorphic collections |
| 10 | *[Add source]* | | | | | | | | | | |
| 11 | *[Add source]* | | | | | | | | | | |
| 12 | *[Add source]* | | | | | | | | | | |

### Column Definitions

| Column | Description |
|--------|-------------|
| **Source Name** | Human-readable name for the data source |
| **System Type** | Category: CRM/Sales, ERP/Finance, Database, Cloud Storage, Streaming, SaaS, Data Warehouse, File Transfer, Custom API |
| **Current Integration Method** | How data currently moves from this source to the analytics environment |
| **Data Volume (GB/day)** | Average daily data volume extracted or produced |
| **Record Count/day** | Average daily record count (inserts + updates + deletes) |
| **Refresh Frequency** | How often the data needs to be refreshed: continuous, hourly, every N hours, daily, weekly |
| **Business Criticality** | P1 = mission-critical (revenue, compliance), P2 = important (analytics, reporting), P3 = useful (operational), P4 = nice-to-have |
| **Lakeflow Connect Compatible** | Y if a native Lakeflow Connect connector exists, N if custom pipeline required |
| **Free Tier Eligible** | Y if the source fits within 100 DBUs/day and 100M records/day limits, N if it will exceed them, N/A if not Connect-compatible |
| **Migration Complexity** | Low = drop-in connector replacement, Medium = some config/schema work, High = significant re-engineering |
| **Notes** | Caveats, dependencies, prerequisites, or migration considerations |

### Business Criticality Levels

| Level | Definition | SLA Expectation | Example |
|-------|-----------|----------------|---------|
| **P1** | Mission-critical — revenue impact or compliance requirement if unavailable | Data freshness < 1 hour; 99.9% uptime | CRM pipeline feeding real-time pricing; GL data for SOX compliance |
| **P2** | Important — significant business impact; analytics and reporting depend on it | Data freshness < 4 hours; 99.5% uptime | Marketing attribution; executive dashboards |
| **P3** | Useful — operational value but workarounds exist if delayed | Data freshness < 24 hours; best effort | Internal tooling metrics; HR headcount sync |
| **P4** | Nice-to-have — minimal business impact if delayed or unavailable | Weekly refresh acceptable | Historical archive sync; reference data |

---

## Volume Analysis

Use this section to validate whether the client's total ingestion volume fits within Lakeflow Connect's free tier.

### Free Tier Limits

| Metric | Free Tier Limit | Client Total (Estimated) | Headroom | Status |
|--------|----------------|--------------------------|----------|--------|
| Ingestion compute | 100 DBUs/day | *[Calculate]* | *[Calculate]* | *[OK / OVER]* |
| Record throughput | 100,000,000 records/day | *[Sum from inventory]* | *[Calculate]* | *[OK / OVER]* |

### Per-Source Volume Breakdown

| Source Name | Records/day | % of Free Tier Limit | Cumulative % | Within Budget |
|-------------|-------------|---------------------|--------------|---------------|
| Salesforce CRM | 850,000 | 0.85% | 0.85% | Yes |
| SAP S/4HANA Finance | 12,000,000 | 12.00% | 12.85% | Yes |
| PostgreSQL (App DB) | 5,200,000 | 5.20% | 18.05% | Yes |
| Snowflake Analytics | 3,000,000 | 3.00% | 21.05% | Yes |
| Apache Kafka (Events) | 95,000,000 | 95.00% | **116.05%** | **No** |
| Stripe Payments | 45,000 | 0.05% | 116.10% | **No** |
| MongoDB Atlas | 1,800,000 | 1.80% | 117.90% | **No** |
| **Total (Connect-eligible)** | **117,895,000** | **117.90%** | | **OVER** |

### Volume Mitigation Strategies

When the total exceeds free tier limits, consider these strategies in order of preference:

1. **Filter at source** — Reduce record counts by applying WHERE clauses, incremental-only extraction, or excluding low-value tables.
2. **Reduce frequency** — Move non-critical sources from hourly to daily extraction.
3. **Offload high-volume sources** — Route the largest source (e.g., Kafka at 95M records/day) through a custom Structured Streaming pipeline outside Lakeflow Connect, freeing budget for other sources.
4. **Purchase additional capacity** — If optimization is insufficient, budget for paid Lakeflow Connect tiers.

**Recommendation for the example above:** Move Apache Kafka to a custom Structured Streaming pipeline. Remaining sources total 22.9M records/day (22.9% of free tier), well within budget.

---

## Decision Matrix

Classify each source into the appropriate ingestion path based on connector availability, volume, and complexity.

### Path Definitions

| Path | Description | When to Use |
|------|-------------|-------------|
| **Lakeflow Connect (Free Tier)** | Native connector within free tier limits | Connector exists AND total volume within 100M records/day AND < 100 DBUs/day |
| **Lakeflow Connect (Paid)** | Native connector exceeding free tier | Connector exists but volume or compute exceeds free limits |
| **Custom Pipeline (Auto Loader)** | File-based ingestion via Auto Loader | Source produces files (CSV, Parquet, JSON) on cloud storage or SFTP |
| **Custom Pipeline (Structured Streaming)** | Custom Spark streaming job | High-volume streaming source or no native connector but real-time needed |
| **Custom Pipeline (Batch)** | Custom Spark batch job or notebook | No native connector; batch extraction via API or database query |
| **Partner Connector (Fivetran/Airbyte)** | Third-party managed connector | No native Lakeflow connector; managed solution preferred over custom code |
| **Retain Existing** | Keep current pipeline as-is | Working well, migration cost not justified, or unique requirements |

### Source Classification

| # | Source Name | Recommended Path | Rationale | Estimated Migration Effort |
|---|-------------|-----------------|-----------|---------------------------|
| 1 | Salesforce CRM | Lakeflow Connect (Free Tier) | Native connector, low volume, CDC supported | 1-2 days |
| 2 | SAP S/4HANA Finance | Lakeflow Connect (Paid) | Native connector but high compute for CDS view extraction | 3-5 days |
| 3 | PostgreSQL (App DB) | Lakeflow Connect (Free Tier) | Native connector with CDC via logical replication | 2-3 days |
| 4 | Snowflake Analytics | Lakeflow Connect (Free Tier) | Native connector, key pair auth, moderate volume | 1-2 days |
| 5 | Apache Kafka (Events) | Custom Pipeline (Structured Streaming) | Volume too high for free tier; existing Spark streaming can be adapted | 3-5 days |
| 6 | Stripe Payments | Lakeflow Connect (Free Tier) | Native connector, very low volume | 0.5-1 day |
| 7 | Internal REST API | Custom Pipeline (Batch) | No native connector; requires custom API client | 5-8 days |
| 8 | SFTP File Drops | Custom Pipeline (Auto Loader) | Mount to cloud storage, then Auto Loader for file detection | 2-3 days |
| 9 | MongoDB Atlas | Lakeflow Connect (Free Tier) | Native connector with change streams | 2-3 days |
| 10 | *[Add source]* | | | |

### Migration Effort Summary

| Path | Source Count | Total Estimated Days | Notes |
|------|-------------|---------------------|-------|
| Lakeflow Connect (Free Tier) | 5 | 7-11 days | Bulk of sources; fastest path |
| Lakeflow Connect (Paid) | 1 | 3-5 days | SAP only; evaluate paid tier cost vs. custom pipeline |
| Custom Pipeline (Structured Streaming) | 1 | 3-5 days | Kafka; adapt existing Spark job |
| Custom Pipeline (Auto Loader) | 1 | 2-3 days | SFTP file drops |
| Custom Pipeline (Batch) | 1 | 5-8 days | Internal REST API; highest effort |
| **Total** | **9** | **20-32 days** | **Estimate for 1-2 data engineers** |

---

## Next Steps

After completing this inventory:

1. **Validate with stakeholders** — Review the inventory with data engineering, data platform, and business teams.
2. **Prioritize migration waves** — Group sources into migration waves by business criticality and complexity:
   - **Wave 1 (Week 1-2):** P1 sources with Low complexity (quick wins that prove value)
   - **Wave 2 (Week 3-4):** P1 sources with Medium/High complexity
   - **Wave 3 (Week 5-6):** P2 sources
   - **Wave 4 (Week 7+):** P3/P4 sources and custom pipelines
3. **Set up monitoring** — Run `connection_testing.py` to validate connectivity for all Lakeflow Connect sources before migration.
4. **Estimate costs** — Use the volume analysis to project Lakeflow Connect compute costs for paid-tier sources.
5. **Document dependencies** — Map downstream consumers (dashboards, ML models, reverse ETL) for each source to plan cutover carefully.

---

## Appendix: Lakeflow Connect Supported Connectors

For the full list of pre-validated connector configurations, see `connector_configs.yml` in this directory. The following categories are covered:

| Category | Connectors | Free Tier Compatible |
|----------|-----------|---------------------|
| CRM/Sales | Salesforce, HubSpot, Microsoft Dynamics 365 | All |
| ERP/Finance | SAP S/4HANA, NetSuite, Workday | NetSuite, Workday (SAP often exceeds limits) |
| Databases | Snowflake, Azure SQL, PostgreSQL, MySQL, Oracle, MongoDB | All except Oracle (high volume) |
| Cloud Storage | S3, ADLS Gen2, GCS | All |
| Streaming | Apache Kafka, Amazon Kinesis, Azure Event Hubs | All (but continuous ingestion consumes DBUs) |
| SaaS | ServiceNow, Zendesk, Jira, Stripe, Shopify | All |
| Data Warehouses | Google BigQuery, Amazon Redshift | All |
