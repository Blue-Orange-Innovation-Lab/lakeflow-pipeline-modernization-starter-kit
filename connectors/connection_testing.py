# Databricks notebook source

# MAGIC %md
# MAGIC # Lakeflow Connect — Connection Health Testing
# MAGIC
# MAGIC This notebook validates connectivity for all configured Lakeflow Connect sources.
# MAGIC For each connector it tests authentication, runs a basic probe operation, measures
# MAGIC latency, and writes results to a Delta table for ongoing health monitoring.
# MAGIC
# MAGIC **Parameters:**
# MAGIC - `catalog`: Unity Catalog name for output tables
# MAGIC - `schema`: Schema name for output tables
# MAGIC - `config_path`: Workspace path to `connector_configs.yml`
# MAGIC
# MAGIC **Output:** `{catalog}.{schema}.connection_health_report` Delta table
# MAGIC
# MAGIC Maintained by: Blue Orange Digital

# COMMAND ----------

# DBTITLE 1,Widget Parameters
dbutils.widgets.text("catalog", "main", "Unity Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ops", "Schema Name")
dbutils.widgets.text("config_path", "/Workspace/Repos/lakeflow-pipeline-modernization-starter-kit/connectors/connector_configs.yml", "Config File Path")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
config_path = dbutils.widgets.get("config_path")

print(f"Catalog:     {catalog}")
print(f"Schema:      {schema}")
print(f"Config path: {config_path}")

# COMMAND ----------

# DBTITLE 1,Imports and Setup
import yaml
import time
import traceback
from datetime import datetime, timezone
from dataclasses import dataclass, field, asdict
from typing import Optional
from enum import Enum
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, BooleanType
)

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# DBTITLE 1,Data Structures

class HealthStatus(str, Enum):
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNREACHABLE = "UNREACHABLE"
    AUTH_FAILED = "AUTH_FAILED"
    CONFIG_ERROR = "CONFIG_ERROR"
    SKIPPED = "SKIPPED"


@dataclass
class ConnectionTestResult:
    connector_name: str
    display_name: str
    category: str
    connector_type: str
    status: str
    auth_ok: bool
    probe_ok: bool
    latency_ms: float
    error_message: Optional[str]
    tested_at: datetime
    secret_scope: str
    recommended_schedule: str
    free_tier_compatible: bool


REPORT_SCHEMA = StructType([
    StructField("connector_name", StringType(), False),
    StructField("display_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("connector_type", StringType(), False),
    StructField("status", StringType(), False),
    StructField("auth_ok", BooleanType(), False),
    StructField("probe_ok", BooleanType(), False),
    StructField("latency_ms", DoubleType(), False),
    StructField("error_message", StringType(), True),
    StructField("tested_at", TimestampType(), False),
    StructField("secret_scope", StringType(), False),
    StructField("recommended_schedule", StringType(), False),
    StructField("free_tier_compatible", BooleanType(), False),
])

# COMMAND ----------

# DBTITLE 1,Load Connector Configurations

def load_connector_configs(path: str) -> dict:
    """Load and parse the connector_configs.yml file from the workspace."""
    try:
        with open(path, "r") as f:
            raw = yaml.safe_load(f)
    except FileNotFoundError:
        # Workspace files may need the /Workspace prefix or dbutils
        raw_bytes = dbutils.fs.head(f"file:{path}", 1_000_000)
        raw = yaml.safe_load(raw_bytes)

    connectors = raw.get("connectors", {})
    print(f"Loaded {len(connectors)} connector configurations.")
    return connectors


configs = load_connector_configs(config_path)

# COMMAND ----------

# DBTITLE 1,Secret Scope Validation

def validate_secret_scope(scope: str, secret_keys: list) -> tuple:
    """
    Check that the secret scope exists and all required keys are present.
    Returns (auth_ok: bool, missing_keys: list[str], error: str | None).
    """
    missing = []
    try:
        # List available secrets in the scope to verify it exists
        available = {s.key for s in dbutils.secrets.list(scope)}
    except Exception as e:
        error_str = str(e)
        if "does not exist" in error_str.lower() or "RESOURCE_DOES_NOT_EXIST" in error_str:
            return False, [k["key"] for k in secret_keys], f"Secret scope '{scope}' does not exist"
        return False, [], f"Error accessing scope '{scope}': {error_str}"

    for key_def in secret_keys:
        key_name = key_def["key"]
        if key_name not in available:
            missing.append(key_name)

    if missing:
        return False, missing, f"Missing secret keys in scope '{scope}': {', '.join(missing)}"

    return True, [], None

# COMMAND ----------

# DBTITLE 1,Connector-Specific Probe Functions

def _probe_jdbc(connector_name: str, config: dict) -> tuple:
    """
    Probe JDBC-based connectors (SQL Server, PostgreSQL, MySQL, Oracle, Redshift).
    Returns (success: bool, latency_ms: float, error: str | None).
    """
    required = config.get("required_config", {})
    host = required.get("host", {}).get("example", "")
    port = required.get("port", {}).get("example", "")
    database = required.get("database", {}).get("example", "")

    if not all([host, port, database]):
        return False, 0.0, "Missing host, port, or database in config"

    # Map connector to JDBC driver prefix
    jdbc_drivers = {
        "azure_sql": "sqlserver",
        "postgresql": "postgresql",
        "mysql": "mysql",
        "oracle": "oracle:thin",
        "amazon_redshift": "redshift",
    }
    driver = jdbc_drivers.get(connector_name, "")
    if not driver:
        return False, 0.0, f"No JDBC driver mapping for {connector_name}"

    scope = config.get("uc_secret_scope", "")
    try:
        password = dbutils.secrets.get(scope=scope, key="password")
    except Exception:
        return False, 0.0, f"Could not retrieve password from scope '{scope}'"

    username = required.get("username", {}).get("example", "")
    jdbc_url = f"jdbc:{driver}://{host}:{port}/{database}"

    start = time.monotonic()
    try:
        df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("user", username)
            .option("password", password)
            .option("query", "SELECT 1")
            .option("connectTimeout", "10")
            .option("socketTimeout", "10")
            .load()
        )
        df.collect()
        latency = (time.monotonic() - start) * 1000
        return True, latency, None
    except Exception as e:
        latency = (time.monotonic() - start) * 1000
        return False, latency, f"JDBC probe failed: {str(e)[:500]}"


def _probe_rest_api(connector_name: str, config: dict) -> tuple:
    """
    Probe REST API-based connectors by checking that credentials can be retrieved
    and the base URL is configured. Actual HTTP calls require network access and
    appropriate firewall rules, so this validates readiness rather than full
    connectivity.

    Returns (success: bool, latency_ms: float, error: str | None).
    """
    scope = config.get("uc_secret_scope", "")
    secret_keys = config.get("secret_keys", [])

    start = time.monotonic()
    try:
        for key_def in secret_keys:
            key_name = key_def["key"]
            secret_val = dbutils.secrets.get(scope=scope, key=key_name)
            if not secret_val or secret_val.strip() == "":
                latency = (time.monotonic() - start) * 1000
                return False, latency, f"Secret '{key_name}' in scope '{scope}' is empty"
        latency = (time.monotonic() - start) * 1000
        return True, latency, None
    except Exception as e:
        latency = (time.monotonic() - start) * 1000
        return False, latency, f"REST API probe failed: {str(e)[:500]}"


def _probe_cloud_storage(connector_name: str, config: dict) -> tuple:
    """
    Probe cloud storage connectors (S3, ADLS Gen2, GCS) by listing the configured
    path. Returns (success: bool, latency_ms: float, error: str | None).
    """
    required = config.get("required_config", {})

    storage_paths = {
        "s3": lambda: f"s3a://{required.get('bucket', {}).get('example', '')}/{required.get('prefix', {}).get('example', '')}",
        "adls_gen2": lambda: f"abfss://{required.get('container', {}).get('example', '')}@{required.get('storage_account', {}).get('example', '')}.dfs.core.windows.net/{required.get('path', {}).get('example', '')}",
        "gcs": lambda: f"gs://{required.get('bucket', {}).get('example', '')}/{required.get('prefix', {}).get('example', '')}",
    }

    path_fn = storage_paths.get(connector_name)
    if not path_fn:
        return False, 0.0, f"No storage path mapping for {connector_name}"

    storage_path = path_fn()
    start = time.monotonic()
    try:
        files = dbutils.fs.ls(storage_path)
        latency = (time.monotonic() - start) * 1000
        return True, latency, None
    except Exception as e:
        latency = (time.monotonic() - start) * 1000
        return False, latency, f"Storage probe failed: {str(e)[:500]}"


def _probe_streaming(connector_name: str, config: dict) -> tuple:
    """
    Probe streaming connectors by validating configuration readiness.
    Full connectivity tests for Kafka/Kinesis/Event Hubs require sustained
    connections, so this validates credentials and config completeness.

    Returns (success: bool, latency_ms: float, error: str | None).
    """
    return _probe_rest_api(connector_name, config)


def _probe_snowflake(config: dict) -> tuple:
    """
    Probe Snowflake connectivity using the Spark Snowflake connector.
    Returns (success: bool, latency_ms: float, error: str | None).
    """
    scope = config.get("uc_secret_scope", "")
    required = config.get("required_config", {})
    account = required.get("account_identifier", {}).get("example", "")
    user = required.get("user", {}).get("example", "")
    warehouse = required.get("warehouse", {}).get("example", "")
    database = required.get("database", {}).get("example", "")

    try:
        private_key = dbutils.secrets.get(scope=scope, key="private_key")
    except Exception:
        return False, 0.0, f"Could not retrieve private_key from scope '{scope}'"

    start = time.monotonic()
    try:
        df = (
            spark.read.format("snowflake")
            .option("sfUrl", f"https://{account}.snowflakecomputing.com")
            .option("sfUser", user)
            .option("pem_private_key", private_key)
            .option("sfDatabase", database)
            .option("sfWarehouse", warehouse)
            .option("query", "SELECT 1 AS health_check")
            .load()
        )
        df.collect()
        latency = (time.monotonic() - start) * 1000
        return True, latency, None
    except Exception as e:
        latency = (time.monotonic() - start) * 1000
        return False, latency, f"Snowflake probe failed: {str(e)[:500]}"


def _probe_mongodb(config: dict) -> tuple:
    """
    Probe MongoDB connectivity using the Spark MongoDB connector.
    Returns (success: bool, latency_ms: float, error: str | None).
    """
    scope = config.get("uc_secret_scope", "")
    required = config.get("required_config", {})
    database = required.get("database", {}).get("example", "")

    try:
        connection_string = dbutils.secrets.get(scope=scope, key="connection_string")
    except Exception:
        return False, 0.0, f"Could not retrieve connection_string from scope '{scope}'"

    start = time.monotonic()
    try:
        df = (
            spark.read.format("mongodb")
            .option("connection.uri", connection_string)
            .option("database", database)
            .option("collection", "system.namespaces")
            .load()
            .limit(1)
        )
        df.collect()
        latency = (time.monotonic() - start) * 1000
        return True, latency, None
    except Exception as e:
        latency = (time.monotonic() - start) * 1000
        return False, latency, f"MongoDB probe failed: {str(e)[:500]}"


def _probe_bigquery(config: dict) -> tuple:
    """
    Probe BigQuery connectivity using the Spark BigQuery connector.
    Returns (success: bool, latency_ms: float, error: str | None).
    """
    scope = config.get("uc_secret_scope", "")
    required = config.get("required_config", {})
    project_id = required.get("project_id", {}).get("example", "")

    try:
        sa_json = dbutils.secrets.get(scope=scope, key="service_account_json")
    except Exception:
        return False, 0.0, f"Could not retrieve service_account_json from scope '{scope}'"

    start = time.monotonic()
    try:
        df = (
            spark.read.format("bigquery")
            .option("credentials", sa_json)
            .option("project", project_id)
            .option("query", "SELECT 1 AS health_check")
            .load()
        )
        df.collect()
        latency = (time.monotonic() - start) * 1000
        return True, latency, None
    except Exception as e:
        latency = (time.monotonic() - start) * 1000
        return False, latency, f"BigQuery probe failed: {str(e)[:500]}"

# COMMAND ----------

# DBTITLE 1,Probe Router

# Connectors that use JDBC probes
JDBC_CONNECTORS = {"azure_sql", "postgresql", "mysql", "oracle", "amazon_redshift"}

# Connectors that use REST API credential probes
REST_API_CONNECTORS = {
    "salesforce", "hubspot", "microsoft_dynamics_365",
    "netsuite", "workday", "servicenow", "zendesk",
    "jira", "stripe", "shopify", "sap_s4hana",
}

# Cloud storage connectors
CLOUD_STORAGE_CONNECTORS = {"s3", "adls_gen2", "gcs"}

# Streaming connectors
STREAMING_CONNECTORS = {"apache_kafka", "amazon_kinesis", "azure_event_hubs"}


def run_probe(connector_name: str, config: dict) -> tuple:
    """
    Route to the appropriate probe function based on connector type.
    Returns (success: bool, latency_ms: float, error: str | None).
    """
    if connector_name in JDBC_CONNECTORS:
        return _probe_jdbc(connector_name, config)
    elif connector_name in REST_API_CONNECTORS:
        return _probe_rest_api(connector_name, config)
    elif connector_name in CLOUD_STORAGE_CONNECTORS:
        return _probe_cloud_storage(connector_name, config)
    elif connector_name in STREAMING_CONNECTORS:
        return _probe_streaming(connector_name, config)
    elif connector_name == "snowflake":
        return _probe_snowflake(config)
    elif connector_name == "mongodb":
        return _probe_mongodb(config)
    elif connector_name == "google_bigquery":
        return _probe_bigquery(config)
    else:
        return False, 0.0, f"No probe function defined for connector '{connector_name}'"

# COMMAND ----------

# DBTITLE 1,Run All Connection Tests

TIMEOUT_SECONDS = 30


def test_connector(name: str, config: dict) -> ConnectionTestResult:
    """
    Run a full connectivity test for a single connector:
    1. Validate secret scope and keys
    2. Run connector-specific probe
    3. Determine overall health status
    """
    tested_at = datetime.now(timezone.utc)
    display_name = config.get("display_name", name)
    category = config.get("category", "Unknown")
    connector_type = config.get("connector_type", "unknown")
    scope = config.get("uc_secret_scope", "")
    secret_keys = config.get("secret_keys", [])
    schedule = config.get("recommended_schedule", "unknown")
    free_tier = config.get("free_tier_compatible", False)

    # Step 1: Validate secret scope
    auth_ok, missing_keys, auth_error = validate_secret_scope(scope, secret_keys)

    if not auth_ok:
        return ConnectionTestResult(
            connector_name=name,
            display_name=display_name,
            category=category,
            connector_type=connector_type,
            status=HealthStatus.AUTH_FAILED.value,
            auth_ok=False,
            probe_ok=False,
            latency_ms=0.0,
            error_message=auth_error,
            tested_at=tested_at,
            secret_scope=scope,
            recommended_schedule=schedule,
            free_tier_compatible=free_tier,
        )

    # Step 2: Run probe with timeout protection
    try:
        probe_ok, latency_ms, probe_error = run_probe(name, config)
    except Exception as e:
        probe_ok = False
        latency_ms = 0.0
        probe_error = f"Unhandled probe error: {traceback.format_exc()[:500]}"

    # Step 3: Determine health status
    if auth_ok and probe_ok:
        if latency_ms > 5000:
            status = HealthStatus.DEGRADED.value
            probe_error = f"High latency: {latency_ms:.0f}ms (threshold: 5000ms)"
        else:
            status = HealthStatus.HEALTHY.value
    elif auth_ok and not probe_ok:
        status = HealthStatus.UNREACHABLE.value
    else:
        status = HealthStatus.AUTH_FAILED.value

    return ConnectionTestResult(
        connector_name=name,
        display_name=display_name,
        category=category,
        connector_type=connector_type,
        status=status,
        auth_ok=auth_ok,
        probe_ok=probe_ok,
        latency_ms=round(latency_ms, 2),
        error_message=probe_error,
        tested_at=tested_at,
        secret_scope=scope,
        recommended_schedule=schedule,
        free_tier_compatible=free_tier,
    )


# Run tests for all connectors
results = []
for connector_name, connector_config in configs.items():
    print(f"Testing: {connector_config.get('display_name', connector_name)} ... ", end="")
    result = test_connector(connector_name, connector_config)
    results.append(result)
    print(result.status)

print(f"\nCompleted {len(results)} connection tests.")

# COMMAND ----------

# DBTITLE 1,Build Health Report DataFrame

rows = []
for r in results:
    rows.append((
        r.connector_name,
        r.display_name,
        r.category,
        r.connector_type,
        r.status,
        r.auth_ok,
        r.probe_ok,
        r.latency_ms,
        r.error_message,
        r.tested_at,
        r.secret_scope,
        r.recommended_schedule,
        r.free_tier_compatible,
    ))

report_df = spark.createDataFrame(rows, schema=REPORT_SCHEMA)
report_df.createOrReplaceTempView("connection_health")

display(report_df.orderBy("category", "connector_name"))

# COMMAND ----------

# DBTITLE 1,Write Health Report to Delta Table

# Ensure catalog and schema exist
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

table_name = f"{catalog}.{schema}.connection_health_report"

# Append results so we maintain history of health checks over time
(
    report_df
    .write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(table_name)
)

print(f"Health report written to: {table_name}")
print(f"Total rows appended: {report_df.count()}")

# COMMAND ----------

# DBTITLE 1,Health Summary Statistics

# MAGIC %sql
# MAGIC -- Summary of the latest health check run
# MAGIC SELECT
# MAGIC   status,
# MAGIC   COUNT(*) AS connector_count,
# MAGIC   ROUND(AVG(latency_ms), 2) AS avg_latency_ms,
# MAGIC   SUM(CASE WHEN free_tier_compatible THEN 1 ELSE 0 END) AS free_tier_count
# MAGIC FROM connection_health
# MAGIC GROUP BY status
# MAGIC ORDER BY connector_count DESC

# COMMAND ----------

# DBTITLE 1,Connectors Requiring Attention

# MAGIC %sql
# MAGIC -- Connectors that are not healthy
# MAGIC SELECT
# MAGIC   connector_name,
# MAGIC   display_name,
# MAGIC   category,
# MAGIC   status,
# MAGIC   error_message,
# MAGIC   latency_ms
# MAGIC FROM connection_health
# MAGIC WHERE status != 'HEALTHY'
# MAGIC ORDER BY
# MAGIC   CASE status
# MAGIC     WHEN 'AUTH_FAILED' THEN 1
# MAGIC     WHEN 'UNREACHABLE' THEN 2
# MAGIC     WHEN 'CONFIG_ERROR' THEN 3
# MAGIC     WHEN 'DEGRADED' THEN 4
# MAGIC     ELSE 5
# MAGIC   END

# COMMAND ----------

# DBTITLE 1,Free Tier Eligibility Overview

# MAGIC %sql
# MAGIC -- Free tier vs. paid connector breakdown
# MAGIC SELECT
# MAGIC   category,
# MAGIC   connector_name,
# MAGIC   display_name,
# MAGIC   free_tier_compatible,
# MAGIC   recommended_schedule,
# MAGIC   status
# MAGIC FROM connection_health
# MAGIC ORDER BY free_tier_compatible DESC, category, connector_name
