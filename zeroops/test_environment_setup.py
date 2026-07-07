# Databricks notebook source

# MAGIC %md
# MAGIC # ZeroOps Test Environment Setup
# MAGIC
# MAGIC This notebook creates a shallow-clone test environment for ZeroOps fix
# MAGIC validation. Before ZeroOps applies any proposed fix to production, it first
# MAGIC validates the fix against a lightweight clone of the affected pipeline tables.
# MAGIC
# MAGIC **How it works:**
# MAGIC 1. Shallow-clones production Delta tables into a test catalog/schema
# MAGIC 2. Configures ZeroOps service principal with write access to test, read-only to prod
# MAGIC 3. ZeroOps runs the proposed fix against the cloned tables
# MAGIC 4. If the fix succeeds in test, it is presented for human approval
# MAGIC 5. After validation, the test schema is cleaned up automatically
# MAGIC
# MAGIC **Important:** ZeroOps never writes to production tables directly. Even after
# MAGIC human approval, the fix is applied via the pipeline's own execution context,
# MAGIC not the ZeroOps service principal.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration Widgets

# COMMAND ----------

dbutils.widgets.text("prod_catalog", "prod", "Production Catalog")
dbutils.widgets.text("test_catalog", "ops_zeroops_test", "Test Catalog")
dbutils.widgets.text("pipeline_names", "", "Pipeline Names (comma-separated)")
dbutils.widgets.text("zeroops_sp", "zeroops-agent-sp", "ZeroOps Service Principal")
dbutils.widgets.dropdown("action", "setup", ["setup", "validate", "cleanup", "cleanup_all_expired"], "Action")
dbutils.widgets.text("cleanup_after_hours", "24", "Auto-cleanup After (hours)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Core Setup Logic

# COMMAND ----------

from datetime import datetime, timedelta, timezone
from typing import Optional

prod_catalog = dbutils.widgets.get("prod_catalog")
test_catalog = dbutils.widgets.get("test_catalog")
pipeline_names_raw = dbutils.widgets.get("pipeline_names")
zeroops_sp = dbutils.widgets.get("zeroops_sp")
action = dbutils.widgets.get("action")
cleanup_after_hours = int(dbutils.widgets.get("cleanup_after_hours"))

pipeline_names = [p.strip() for p in pipeline_names_raw.split(",") if p.strip()]

# Each test environment gets a unique schema name with a timestamp for cleanup tracking
run_timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Functions

# COMMAND ----------

def get_test_schema_name(pipeline_name: str, timestamp: str) -> str:
    """Generate a deterministic test schema name for a pipeline validation run."""
    sanitized = pipeline_name.replace("-", "_").replace(".", "_").lower()
    return f"fix_validation_{sanitized}_{timestamp}"


def get_pipeline_tables(catalog: str, pipeline_name: str) -> list:
    """
    Discover all tables associated with a pipeline by querying the
    information_schema. Returns a list of (schema, table) tuples.

    In a real deployment, this would also query the DLT pipeline definition
    to find the target schema. Here we use a convention-based approach:
    pipeline name maps to a schema name.
    """
    # Convention: pipeline name maps to a schema in the prod catalog
    # e.g., pipeline "prod_ingestion_orders" -> schema "ingestion_orders"
    schema_name = pipeline_name.replace("prod_", "", 1)

    tables = spark.sql(f"""
        SELECT table_schema, table_name
        FROM {catalog}.information_schema.tables
        WHERE table_schema = '{schema_name}'
        AND table_type = 'MANAGED'
        ORDER BY table_name
    """).collect()

    return [(row.table_schema, row.table_name) for row in tables]


def shallow_clone_table(
    source_catalog: str,
    source_schema: str,
    source_table: str,
    target_catalog: str,
    target_schema: str,
) -> None:
    """
    Create a Delta shallow clone of a production table in the test schema.

    Shallow clones reference the source table's data files without copying them,
    making this operation fast and storage-efficient. Writes to the clone do not
    affect the source table.
    """
    source_fqn = f"{source_catalog}.{source_schema}.{source_table}"
    target_fqn = f"{target_catalog}.{target_schema}.{source_table}"

    print(f"  Cloning {source_fqn} -> {target_fqn}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_fqn}
        SHALLOW CLONE {source_fqn}
    """)


def create_test_schema(catalog: str, schema_name: str) -> None:
    """Create the test schema with metadata tags for cleanup tracking."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}")
    spark.sql(f"""
        ALTER SCHEMA {catalog}.{schema_name}
        SET DBPROPERTIES (
            'zeroops.created_at' = '{datetime.now(timezone.utc).isoformat()}',
            'zeroops.purpose' = 'fix_validation',
            'zeroops.cleanup_after_hours' = '{cleanup_after_hours}'
        )
    """)


def grant_test_permissions(catalog: str, schema_name: str, service_principal: str) -> None:
    """
    Grant ZeroOps service principal appropriate permissions:
    - Write access to the test schema (so it can apply and test fixes)
    - The service principal should already have read-only access to prod
      via a separate, manually-maintained grant (not managed here).
    """
    print(f"  Granting USE SCHEMA on {catalog}.{schema_name} to {service_principal}")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {catalog}.{schema_name} TO `{service_principal}`")

    print(f"  Granting SELECT, MODIFY on {catalog}.{schema_name} to {service_principal}")
    spark.sql(f"GRANT SELECT, MODIFY ON SCHEMA {catalog}.{schema_name} TO `{service_principal}`")


def revoke_prod_write_access(catalog: str, service_principal: str) -> None:
    """
    Safety check: ensure ZeroOps service principal does NOT have write access
    to the production catalog. This is a defensive measure; the principal should
    never have been granted write access in the first place.
    """
    print(f"  Verifying {service_principal} has no write access to {catalog}")
    try:
        # Attempt to revoke MODIFY just in case it was accidentally granted.
        # This is idempotent; if the grant does not exist, this is a no-op
        # on most Unity Catalog configurations.
        spark.sql(f"REVOKE MODIFY ON CATALOG {catalog} FROM `{service_principal}`")
        print(f"  WARNING: Revoked unexpected MODIFY grant on {catalog} from {service_principal}")
    except Exception as e:
        if "PERMISSION_NOT_FOUND" in str(e) or "Cannot revoke" in str(e):
            print(f"  Confirmed: {service_principal} has no MODIFY on {catalog}")
        else:
            print(f"  Could not verify permissions (non-critical): {e}")


def drop_test_schema(catalog: str, schema_name: str) -> None:
    """Drop a test schema and all its tables."""
    print(f"  Dropping schema {catalog}.{schema_name}")
    spark.sql(f"DROP SCHEMA IF EXISTS {catalog}.{schema_name} CASCADE")


def find_expired_test_schemas(catalog: str, max_age_hours: int) -> list:
    """
    Find test schemas that have exceeded their cleanup window.
    Returns a list of schema names that should be dropped.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(hours=max_age_hours)
    expired = []

    schemas = spark.sql(f"""
        SELECT schema_name
        FROM {catalog}.information_schema.schemata
        WHERE schema_name LIKE 'fix_validation_%'
    """).collect()

    for row in schemas:
        schema_name = row.schema_name
        try:
            props = spark.sql(
                f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema_name}"
            ).collect()
            props_dict = {r.info_name: r.info_value for r in props}

            created_at_str = props_dict.get("zeroops.created_at", "")
            if not created_at_str:
                # Schema predates tagging; consider it expired if old naming pattern
                expired.append(schema_name)
                continue

            # Handle both offset-aware and offset-naive parsing
            created_at_str_clean = created_at_str.replace("+00:00", "").replace("Z", "")
            created_at = datetime.fromisoformat(created_at_str_clean).replace(
                tzinfo=timezone.utc
            )

            if created_at < cutoff:
                expired.append(schema_name)
        except Exception as e:
            print(f"  Warning: could not inspect schema {schema_name}: {e}")
            # Do not drop schemas we cannot inspect
            continue

    return expired

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execution

# COMMAND ----------

if action == "setup":
    # -------------------------------------------------------------------------
    # Setup: Create shallow-clone test environment for specified pipelines
    # -------------------------------------------------------------------------
    if not pipeline_names:
        dbutils.notebook.exit(
            "ERROR: pipeline_names parameter is required for setup action"
        )

    print(f"Creating test environment in {test_catalog}")
    print(f"Pipelines: {pipeline_names}")
    print(f"Timestamp: {run_timestamp}")
    print("=" * 70)

    # Ensure the test catalog exists
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {test_catalog}")

    # Safety: verify ZeroOps has no write access to prod
    revoke_prod_write_access(prod_catalog, zeroops_sp)

    created_schemas = []

    for pipeline_name in pipeline_names:
        print(f"\nProcessing pipeline: {pipeline_name}")
        test_schema = get_test_schema_name(pipeline_name, run_timestamp)

        # Create test schema
        create_test_schema(test_catalog, test_schema)

        # Discover and clone tables
        tables = get_pipeline_tables(prod_catalog, pipeline_name)
        if not tables:
            print(f"  Warning: no tables found for pipeline {pipeline_name}")
            print(f"  Schema convention: looked for schema '{pipeline_name.replace('prod_', '', 1)}'")
            continue

        print(f"  Found {len(tables)} tables to clone")
        for source_schema, table_name in tables:
            shallow_clone_table(
                prod_catalog, source_schema, table_name,
                test_catalog, test_schema,
            )

        # Grant ZeroOps write access to test schema
        grant_test_permissions(test_catalog, test_schema, zeroops_sp)
        created_schemas.append(test_schema)

    print("\n" + "=" * 70)
    print(f"Test environment ready. Created {len(created_schemas)} test schemas:")
    for s in created_schemas:
        print(f"  - {test_catalog}.{s}")
    print(f"\nSchemas will auto-expire after {cleanup_after_hours} hours.")

    dbutils.notebook.exit(
        f"SUCCESS: Created {len(created_schemas)} test schemas in {test_catalog}"
    )

elif action == "validate":
    # -------------------------------------------------------------------------
    # Validate: Check that test environment is healthy and accessible
    # -------------------------------------------------------------------------
    print(f"Validating test environment in {test_catalog}")
    print("=" * 70)

    schemas = spark.sql(f"""
        SELECT schema_name
        FROM {test_catalog}.information_schema.schemata
        WHERE schema_name LIKE 'fix_validation_%'
        ORDER BY schema_name
    """).collect()

    if not schemas:
        print("No active test schemas found.")
        dbutils.notebook.exit("VALIDATE: No active test schemas")

    for row in schemas:
        schema_name = row.schema_name
        tables = spark.sql(f"""
            SELECT table_name
            FROM {test_catalog}.information_schema.tables
            WHERE table_schema = '{schema_name}'
        """).collect()
        print(f"  {test_catalog}.{schema_name}: {len(tables)} tables")

        # Verify tables are accessible
        for t in tables:
            try:
                count = spark.sql(
                    f"SELECT COUNT(*) AS cnt FROM {test_catalog}.{schema_name}.{t.table_name}"
                ).first().cnt
                print(f"    - {t.table_name}: {count} rows (accessible)")
            except Exception as e:
                print(f"    - {t.table_name}: ERROR - {e}")

    dbutils.notebook.exit(f"VALIDATE: {len(schemas)} active test schemas inspected")

elif action == "cleanup":
    # -------------------------------------------------------------------------
    # Cleanup: Drop test schemas for specific pipelines
    # -------------------------------------------------------------------------
    if not pipeline_names:
        dbutils.notebook.exit(
            "ERROR: pipeline_names parameter is required for cleanup action"
        )

    print(f"Cleaning up test schemas for pipelines: {pipeline_names}")
    print("=" * 70)

    # Find all test schemas matching the pipeline names (any timestamp)
    all_schemas = spark.sql(f"""
        SELECT schema_name
        FROM {test_catalog}.information_schema.schemata
        WHERE schema_name LIKE 'fix_validation_%'
    """).collect()

    dropped = 0
    for row in all_schemas:
        schema_name = row.schema_name
        for pipeline_name in pipeline_names:
            sanitized = pipeline_name.replace("-", "_").replace(".", "_").lower()
            if f"fix_validation_{sanitized}_" in schema_name:
                drop_test_schema(test_catalog, schema_name)
                dropped += 1
                break

    print(f"\nDropped {dropped} test schemas.")
    dbutils.notebook.exit(f"CLEANUP: Dropped {dropped} test schemas")

elif action == "cleanup_all_expired":
    # -------------------------------------------------------------------------
    # Cleanup All Expired: Drop all test schemas past their expiration
    # -------------------------------------------------------------------------
    print(f"Finding expired test schemas (older than {cleanup_after_hours} hours)")
    print("=" * 70)

    expired = find_expired_test_schemas(test_catalog, cleanup_after_hours)

    if not expired:
        print("No expired test schemas found.")
        dbutils.notebook.exit("CLEANUP_EXPIRED: No expired schemas")

    print(f"Found {len(expired)} expired schemas:")
    for schema_name in expired:
        drop_test_schema(test_catalog, schema_name)

    print(f"\nDropped {len(expired)} expired test schemas.")
    dbutils.notebook.exit(f"CLEANUP_EXPIRED: Dropped {len(expired)} schemas")

else:
    dbutils.notebook.exit(f"ERROR: Unknown action '{action}'. Use: setup, validate, cleanup, cleanup_all_expired")
