# Databricks notebook source

# MAGIC %md
# MAGIC # Unity Catalog Permissions Setup for Lakeflow Designer
# MAGIC
# MAGIC This notebook configures Unity Catalog permissions for business analyst teams
# MAGIC using Lakeflow Designer. It follows the principle of least privilege: analysts
# MAGIC can read from approved source schemas and write only to designated output schemas.
# MAGIC
# MAGIC **Prerequisites:**
# MAGIC - Unity Catalog enabled on the workspace
# MAGIC - Account-level admin or metastore admin privileges to run this notebook
# MAGIC - Target catalogs and schemas must already exist
# MAGIC
# MAGIC **Parameters:**
# MAGIC - `catalog`: The primary source catalog (default: `enterprise`)
# MAGIC - `analyst_group`: The UC group for analyst users (default: `designer-analysts`)
# MAGIC - `admin_group`: The UC group for platform admins (default: `data-platform-admins`)
# MAGIC - `environment`: Deployment environment (default: `production`)

# COMMAND ----------

# Widget parameters for notebook-level configuration
dbutils.widgets.text("catalog", "enterprise", "Source Catalog")
dbutils.widgets.text("analyst_group", "designer-analysts", "Analyst Group Name")
dbutils.widgets.text("admin_group", "data-platform-admins", "Admin Group Name")
dbutils.widgets.dropdown("environment", "production", ["development", "staging", "production"], "Environment")

CATALOG = dbutils.widgets.get("catalog")
ANALYST_GROUP = dbutils.widgets.get("analyst_group")
ADMIN_GROUP = dbutils.widgets.get("admin_group")
ENVIRONMENT = dbutils.widgets.get("environment")

print(f"Configuring permissions for environment: {ENVIRONMENT}")
print(f"Source catalog: {CATALOG}")
print(f"Analyst group: {ANALYST_GROUP}")
print(f"Admin group: {ADMIN_GROUP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration Constants

# COMMAND ----------

# Approved source schemas that analysts can read from
APPROVED_SOURCE_SCHEMAS = [
    "raw_crm",
    "raw_finance",
    "raw_banking",
    "raw_operations",
    "raw_events",
    "raw_marketing",
    "raw_support",
    "raw_billing",
    "raw_hris",
    "raw_payroll",
    "raw_warehouse",
    "raw_procurement",
    "raw_audit_logs",
    "raw_access_control",
    "curated_dimensions",
    "curated_product_usage",
    "curated_general_ledger",
    "curated_conversions",
    "curated_performance",
    "curated_sales_quotas",
    "curated_sales_orders",
    "curated_data_inventory",
    "curated_pipeline_metadata",
    "curated_expectation_results",
]

# Output catalogs and their schemas that analysts can write to
OUTPUT_DESTINATIONS = {
    "analytics": [
        "reporting",
        "customer",
        "product",
        "marketing",
        "sales",
        "data_governance",
    ],
    "finance": ["reconciliation"],
    "supply_chain": ["inventory"],
    "people": ["workforce_analytics"],
    "compliance": ["regulatory"],
}

# Reference catalog schemas (read-only)
REFERENCE_SCHEMAS = ["standard_codes", "calendar", "currency"]

# Secret scope for connector credentials
SECRET_SCOPE_NAME = f"designer-credentials-{ENVIRONMENT}"

# Team-to-group mapping for fine-grained access
TEAM_GROUPS = {
    "fin_analysts": {
        "description": "Finance team Designer analysts",
        "source_schemas": ["raw_finance", "raw_banking", "curated_general_ledger"],
        "output_catalogs": {"finance": ["reconciliation"], "analytics": ["reporting"]},
    },
    "mktg_analysts": {
        "description": "Marketing team Designer analysts",
        "source_schemas": ["raw_marketing", "raw_events", "curated_conversions"],
        "output_catalogs": {"analytics": ["marketing"]},
    },
    "hr_analysts": {
        "description": "HR team Designer analysts",
        "source_schemas": ["raw_hris", "raw_payroll", "curated_performance"],
        "output_catalogs": {"people": ["workforce_analytics"]},
    },
    "prod_analysts": {
        "description": "Product team Designer analysts",
        "source_schemas": ["raw_events", "curated_product_usage", "curated_dimensions"],
        "output_catalogs": {"analytics": ["product"]},
    },
    "ops_analysts": {
        "description": "Operations team Designer analysts",
        "source_schemas": [
            "raw_operations",
            "raw_warehouse",
            "raw_procurement",
            "curated_sales_orders",
        ],
        "output_catalogs": {"supply_chain": ["inventory"], "analytics": ["reporting"]},
    },
    "compliance_analysts": {
        "description": "Compliance team Designer analysts",
        "source_schemas": [
            "raw_audit_logs",
            "raw_access_control",
            "curated_data_inventory",
            "curated_general_ledger",
        ],
        "output_catalogs": {"compliance": ["regulatory"]},
    },
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Functions

# COMMAND ----------

from typing import Optional


def run_sql(statement: str, description: str = "") -> None:
    """Execute a SQL statement with logging and error handling."""
    label = f" [{description}]" if description else ""
    try:
        spark.sql(statement)
        print(f"  OK{label}: {statement[:120]}")
    except Exception as e:
        error_msg = str(e)
        if "already exists" in error_msg.lower():
            print(f"  SKIP{label} (already exists): {statement[:120]}")
        elif "RESOURCE_DOES_NOT_EXIST" in error_msg:
            print(f"  WARN{label} (resource not found): {statement[:120]}")
        else:
            print(f"  FAIL{label}: {statement[:120]}")
            print(f"       Error: {error_msg}")
            raise


def create_group_if_not_exists(group_name: str, description: str = "") -> None:
    """Create a Unity Catalog group if it does not already exist."""
    try:
        spark.sql(f"CREATE GROUP IF NOT EXISTS `{group_name}`")
        print(f"  OK: Group '{group_name}' exists or was created.")
    except Exception as e:
        if "already exists" in str(e).lower():
            print(f"  SKIP: Group '{group_name}' already exists.")
        else:
            print(f"  FAIL: Could not create group '{group_name}': {e}")
            raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create Analyst Groups

# COMMAND ----------

print("=" * 70)
print("STEP 1: Creating analyst groups")
print("=" * 70)

# Create the umbrella analyst group
create_group_if_not_exists(ANALYST_GROUP, "All Lakeflow Designer analysts")

# Create team-specific groups and nest them under the umbrella group
for team_group, config in TEAM_GROUPS.items():
    group_name = f"{ANALYST_GROUP}-{team_group}"
    create_group_if_not_exists(group_name, config["description"])

    # Add team group as a member of the umbrella analyst group
    try:
        spark.sql(f"ALTER GROUP `{ANALYST_GROUP}` ADD USER `{group_name}`")
        print(f"  OK: Added '{group_name}' to '{ANALYST_GROUP}'.")
    except Exception as e:
        if "already" in str(e).lower():
            print(f"  SKIP: '{group_name}' is already a member of '{ANALYST_GROUP}'.")
        else:
            print(f"  WARN: Could not nest '{group_name}' in '{ANALYST_GROUP}': {e}")

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Grant Source Catalog Read Permissions
# MAGIC
# MAGIC Analysts receive `USE CATALOG`, `USE SCHEMA`, and `SELECT` on approved
# MAGIC source schemas. They cannot create, modify, or delete any objects in the
# MAGIC source catalog.

# COMMAND ----------

print("=" * 70)
print("STEP 2: Granting source catalog read permissions")
print("=" * 70)

# Grant USE CATALOG on the source catalog
run_sql(
    f"GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `{ANALYST_GROUP}`",
    "source catalog access",
)

# Grant USE SCHEMA and SELECT on each approved source schema
for schema in APPROVED_SOURCE_SCHEMAS:
    run_sql(
        f"GRANT USE SCHEMA ON SCHEMA `{CATALOG}`.`{schema}` TO `{ANALYST_GROUP}`",
        f"schema access: {schema}",
    )
    run_sql(
        f"GRANT SELECT ON SCHEMA `{CATALOG}`.`{schema}` TO `{ANALYST_GROUP}`",
        f"read access: {schema}",
    )

# Grant read access to reference catalog
run_sql(
    "GRANT USE CATALOG ON CATALOG `reference` TO `{}`".format(ANALYST_GROUP),
    "reference catalog access",
)
for schema in REFERENCE_SCHEMAS:
    run_sql(
        f"GRANT USE SCHEMA ON SCHEMA `reference`.`{schema}` TO `{ANALYST_GROUP}`",
        f"reference schema access: {schema}",
    )
    run_sql(
        f"GRANT SELECT ON SCHEMA `reference`.`{schema}` TO `{ANALYST_GROUP}`",
        f"reference read access: {schema}",
    )

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Grant Output Catalog Write Permissions
# MAGIC
# MAGIC Analysts receive `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, and `MODIFY`
# MAGIC on designated output schemas. They can create and populate tables but cannot
# MAGIC alter schema structure or drop objects.

# COMMAND ----------

print("=" * 70)
print("STEP 3: Granting output catalog write permissions")
print("=" * 70)

for output_catalog, schemas in OUTPUT_DESTINATIONS.items():
    # Grant USE CATALOG on each output catalog
    run_sql(
        f"GRANT USE CATALOG ON CATALOG `{output_catalog}` TO `{ANALYST_GROUP}`",
        f"output catalog: {output_catalog}",
    )

    for schema in schemas:
        run_sql(
            f"GRANT USE SCHEMA ON SCHEMA `{output_catalog}`.`{schema}` TO `{ANALYST_GROUP}`",
            f"output schema: {output_catalog}.{schema}",
        )
        run_sql(
            f"GRANT CREATE TABLE ON SCHEMA `{output_catalog}`.`{schema}` TO `{ANALYST_GROUP}`",
            f"create table: {output_catalog}.{schema}",
        )
        run_sql(
            f"GRANT MODIFY ON SCHEMA `{output_catalog}`.`{schema}` TO `{ANALYST_GROUP}`",
            f"modify: {output_catalog}.{schema}",
        )
        run_sql(
            f"GRANT SELECT ON SCHEMA `{output_catalog}`.`{schema}` TO `{ANALYST_GROUP}`",
            f"read own output: {output_catalog}.{schema}",
        )

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Configure Team-Level Fine-Grained Permissions
# MAGIC
# MAGIC Each team group receives access only to the schemas relevant to their domain.
# MAGIC This adds an additional layer of restriction on top of the umbrella group.

# COMMAND ----------

print("=" * 70)
print("STEP 4: Configuring team-level fine-grained permissions")
print("=" * 70)

for team_group, config in TEAM_GROUPS.items():
    group_name = f"{ANALYST_GROUP}-{team_group}"
    print(f"\n  --- {group_name} ---")

    # Source schema access
    for schema in config["source_schemas"]:
        run_sql(
            f"GRANT USE SCHEMA ON SCHEMA `{CATALOG}`.`{schema}` TO `{group_name}`",
            f"team source: {schema}",
        )
        run_sql(
            f"GRANT SELECT ON SCHEMA `{CATALOG}`.`{schema}` TO `{group_name}`",
            f"team read: {schema}",
        )

    # Output catalog/schema access
    for out_catalog, out_schemas in config["output_catalogs"].items():
        run_sql(
            f"GRANT USE CATALOG ON CATALOG `{out_catalog}` TO `{group_name}`",
            f"team output catalog: {out_catalog}",
        )
        for out_schema in out_schemas:
            run_sql(
                f"GRANT USE SCHEMA ON SCHEMA `{out_catalog}`.`{out_schema}` TO `{group_name}`",
                f"team output schema: {out_catalog}.{out_schema}",
            )
            run_sql(
                f"GRANT CREATE TABLE ON SCHEMA `{out_catalog}`.`{out_schema}` TO `{group_name}`",
                f"team create: {out_catalog}.{out_schema}",
            )
            run_sql(
                f"GRANT MODIFY ON SCHEMA `{out_catalog}`.`{out_schema}` TO `{group_name}`",
                f"team modify: {out_catalog}.{out_schema}",
            )

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Configure Secret Scope for Connector Credentials
# MAGIC
# MAGIC Sets up a secret scope so analysts can use connectors (e.g., Salesforce, S3)
# MAGIC without seeing the raw credentials. Analysts get READ permission only.

# COMMAND ----------

print("=" * 70)
print("STEP 5: Configuring secret scope for connector credentials")
print("=" * 70)

try:
    dbutils.secrets.list(SECRET_SCOPE_NAME)
    print(f"  Secret scope '{SECRET_SCOPE_NAME}' already exists.")
except Exception:
    try:
        # Create a Databricks-backed secret scope
        # In production, use Azure Key Vault or AWS Secrets Manager backed scopes
        dbutils.secrets.createScope(SECRET_SCOPE_NAME)
        print(f"  OK: Created secret scope '{SECRET_SCOPE_NAME}'.")
    except Exception as e:
        if "already exists" in str(e).lower():
            print(f"  SKIP: Secret scope '{SECRET_SCOPE_NAME}' already exists.")
        else:
            print(f"  WARN: Could not create secret scope: {e}")
            print("        Secret scopes may need to be created via the Databricks CLI.")

# Grant READ access to analysts (they can reference secrets but not view them)
try:
    dbutils.secrets.putAcl(SECRET_SCOPE_NAME, ANALYST_GROUP, "READ")
    print(f"  OK: Granted READ on scope '{SECRET_SCOPE_NAME}' to '{ANALYST_GROUP}'.")
except Exception as e:
    print(f"  WARN: Could not set ACL on secret scope: {e}")
    print("        ACLs may need to be configured via the Databricks CLI.")

# Grant MANAGE access to admins
try:
    dbutils.secrets.putAcl(SECRET_SCOPE_NAME, ADMIN_GROUP, "MANAGE")
    print(f"  OK: Granted MANAGE on scope '{SECRET_SCOPE_NAME}' to '{ADMIN_GROUP}'.")
except Exception as e:
    print(f"  WARN: Could not set admin ACL on secret scope: {e}")

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Configure Lineage Access
# MAGIC
# MAGIC Analysts can view data lineage (upstream dependencies, downstream consumers)
# MAGIC but cannot modify lineage metadata or pipeline configurations they do not own.

# COMMAND ----------

print("=" * 70)
print("STEP 6: Configuring lineage access")
print("=" * 70)

# Grant BROWSE on the source catalog so analysts can explore lineage in
# Unity Catalog's lineage graph without being able to modify source data.
run_sql(
    f"GRANT BROWSE ON CATALOG `{CATALOG}` TO `{ANALYST_GROUP}`",
    "lineage browse: source catalog",
)

# Grant BROWSE on output catalogs for lineage visibility
for output_catalog in OUTPUT_DESTINATIONS.keys():
    run_sql(
        f"GRANT BROWSE ON CATALOG `{output_catalog}` TO `{ANALYST_GROUP}`",
        f"lineage browse: {output_catalog}",
    )

# Grant BROWSE on reference catalog
run_sql(
    "GRANT BROWSE ON CATALOG `reference` TO `{}`".format(ANALYST_GROUP),
    "lineage browse: reference",
)

# Deny ALTER and DROP at the catalog level to prevent modification of upstream
# objects even if a future permission change inadvertently grants broader access.
for deny_catalog in [CATALOG, "reference"]:
    for denied_priv in ["ALTER", "DROP"]:
        try:
            run_sql(
                f"DENY {denied_priv} ON CATALOG `{deny_catalog}` TO `{ANALYST_GROUP}`",
                f"deny {denied_priv}: {deny_catalog}",
            )
        except Exception:
            # DENY may not be supported on all Databricks SKUs; log and continue
            print(
                f"  INFO: DENY {denied_priv} on '{deny_catalog}' not applied. "
                "Relying on absence of GRANT for protection."
            )

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Verify Permissions
# MAGIC
# MAGIC Run a verification pass to confirm that grants were applied correctly.

# COMMAND ----------

print("=" * 70)
print("STEP 7: Verifying permissions")
print("=" * 70)


def verify_grant(object_type: str, object_name: str, principal: str, privilege: str) -> bool:
    """Check if a specific grant exists."""
    try:
        grants_df = spark.sql(f"SHOW GRANTS ON {object_type} `{object_name}`")
        matching = grants_df.filter(
            (grants_df.Principal == principal) & (grants_df.ActionType == "GRANT") & (grants_df.Privilege == privilege)
        )
        exists = matching.count() > 0
        status = "PASS" if exists else "MISSING"
        print(f"  {status}: {privilege} on {object_type} {object_name} for {principal}")
        return exists
    except Exception as e:
        print(f"  ERROR: Could not verify {privilege} on {object_type} {object_name}: {e}")
        return False


# Verify source catalog access
verification_passed = True
verification_passed &= verify_grant("CATALOG", CATALOG, ANALYST_GROUP, "USE CATALOG")

# Spot-check a few source schemas
for schema in APPROVED_SOURCE_SCHEMAS[:3]:
    verification_passed &= verify_grant("SCHEMA", f"{CATALOG}.{schema}", ANALYST_GROUP, "SELECT")

# Verify output catalog access
for output_catalog in list(OUTPUT_DESTINATIONS.keys())[:2]:
    verification_passed &= verify_grant("CATALOG", output_catalog, ANALYST_GROUP, "USE CATALOG")

if verification_passed:
    print("\n  All sampled permissions verified successfully.")
else:
    print("\n  WARNING: Some permissions could not be verified. Review the output above.")

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rollback Functions
# MAGIC
# MAGIC Use these functions to cleanly remove all permissions granted by this notebook.
# MAGIC Run the rollback cell only when decommissioning Designer access for a group.

# COMMAND ----------


def rollback_source_permissions(catalog: str, analyst_group: str) -> None:
    """Remove all source catalog read permissions for the analyst group."""
    print(f"Rolling back source permissions for '{analyst_group}' on catalog '{catalog}'...")

    for schema in APPROVED_SOURCE_SCHEMAS:
        run_sql(
            f"REVOKE SELECT ON SCHEMA `{catalog}`.`{schema}` FROM `{analyst_group}`",
            f"revoke read: {schema}",
        )
        run_sql(
            f"REVOKE USE SCHEMA ON SCHEMA `{catalog}`.`{schema}` FROM `{analyst_group}`",
            f"revoke schema access: {schema}",
        )

    run_sql(
        f"REVOKE USE CATALOG ON CATALOG `{catalog}` FROM `{analyst_group}`",
        "revoke catalog access",
    )
    run_sql(
        f"REVOKE BROWSE ON CATALOG `{catalog}` FROM `{analyst_group}`",
        "revoke browse",
    )

    # Reference catalog
    for schema in REFERENCE_SCHEMAS:
        run_sql(
            f"REVOKE SELECT ON SCHEMA `reference`.`{schema}` FROM `{analyst_group}`",
            f"revoke reference read: {schema}",
        )
        run_sql(
            f"REVOKE USE SCHEMA ON SCHEMA `reference`.`{schema}` FROM `{analyst_group}`",
            f"revoke reference schema access: {schema}",
        )
    run_sql(
        f"REVOKE USE CATALOG ON CATALOG `reference` FROM `{analyst_group}`",
        "revoke reference catalog access",
    )
    run_sql(
        f"REVOKE BROWSE ON CATALOG `reference` FROM `{analyst_group}`",
        "revoke reference browse",
    )

    print("Source permission rollback complete.\n")


def rollback_output_permissions(analyst_group: str) -> None:
    """Remove all output catalog write permissions for the analyst group."""
    print(f"Rolling back output permissions for '{analyst_group}'...")

    for output_catalog, schemas in OUTPUT_DESTINATIONS.items():
        for schema in schemas:
            run_sql(
                f"REVOKE SELECT ON SCHEMA `{output_catalog}`.`{schema}` FROM `{analyst_group}`",
                f"revoke select: {output_catalog}.{schema}",
            )
            run_sql(
                f"REVOKE MODIFY ON SCHEMA `{output_catalog}`.`{schema}` FROM `{analyst_group}`",
                f"revoke modify: {output_catalog}.{schema}",
            )
            run_sql(
                f"REVOKE CREATE TABLE ON SCHEMA `{output_catalog}`.`{schema}` FROM `{analyst_group}`",
                f"revoke create: {output_catalog}.{schema}",
            )
            run_sql(
                f"REVOKE USE SCHEMA ON SCHEMA `{output_catalog}`.`{schema}` FROM `{analyst_group}`",
                f"revoke schema: {output_catalog}.{schema}",
            )

        run_sql(
            f"REVOKE USE CATALOG ON CATALOG `{output_catalog}` FROM `{analyst_group}`",
            f"revoke catalog: {output_catalog}",
        )
        run_sql(
            f"REVOKE BROWSE ON CATALOG `{output_catalog}` FROM `{analyst_group}`",
            f"revoke browse: {output_catalog}",
        )

    print("Output permission rollback complete.\n")


def rollback_team_permissions(analyst_group: str, catalog: str) -> None:
    """Remove all team-level fine-grained permissions."""
    print(f"Rolling back team-level permissions...")

    for team_group, config in TEAM_GROUPS.items():
        group_name = f"{analyst_group}-{team_group}"
        print(f"\n  --- Rolling back {group_name} ---")

        for schema in config["source_schemas"]:
            run_sql(
                f"REVOKE SELECT ON SCHEMA `{catalog}`.`{schema}` FROM `{group_name}`",
                f"revoke team read: {schema}",
            )
            run_sql(
                f"REVOKE USE SCHEMA ON SCHEMA `{catalog}`.`{schema}` FROM `{group_name}`",
                f"revoke team schema: {schema}",
            )

        for out_catalog, out_schemas in config["output_catalogs"].items():
            for out_schema in out_schemas:
                run_sql(
                    f"REVOKE MODIFY ON SCHEMA `{out_catalog}`.`{out_schema}` FROM `{group_name}`",
                    f"revoke team modify: {out_catalog}.{out_schema}",
                )
                run_sql(
                    f"REVOKE CREATE TABLE ON SCHEMA `{out_catalog}`.`{out_schema}` FROM `{group_name}`",
                    f"revoke team create: {out_catalog}.{out_schema}",
                )
                run_sql(
                    f"REVOKE USE SCHEMA ON SCHEMA `{out_catalog}`.`{out_schema}` FROM `{group_name}`",
                    f"revoke team schema: {out_catalog}.{out_schema}",
                )
            run_sql(
                f"REVOKE USE CATALOG ON CATALOG `{out_catalog}` FROM `{group_name}`",
                f"revoke team catalog: {out_catalog}",
            )

    print("Team-level permission rollback complete.\n")


def rollback_secret_scope(scope_name: str, analyst_group: str, admin_group: str) -> None:
    """Remove secret scope ACLs. Does not delete the scope itself."""
    print(f"Rolling back secret scope ACLs for scope '{scope_name}'...")

    try:
        dbutils.secrets.deleteAcl(scope_name, analyst_group)
        print(f"  OK: Removed ACL for '{analyst_group}' on scope '{scope_name}'.")
    except Exception as e:
        print(f"  WARN: Could not remove ACL for '{analyst_group}': {e}")

    try:
        dbutils.secrets.deleteAcl(scope_name, admin_group)
        print(f"  OK: Removed ACL for '{admin_group}' on scope '{scope_name}'.")
    except Exception as e:
        print(f"  WARN: Could not remove ACL for '{admin_group}': {e}")

    print("Secret scope ACL rollback complete.\n")


def rollback_all() -> None:
    """Execute a full rollback of all permissions configured by this notebook."""
    print("=" * 70)
    print("FULL ROLLBACK: Removing all Designer permissions")
    print("=" * 70)
    print()

    rollback_team_permissions(ANALYST_GROUP, CATALOG)
    rollback_output_permissions(ANALYST_GROUP)
    rollback_source_permissions(CATALOG, ANALYST_GROUP)
    rollback_secret_scope(SECRET_SCOPE_NAME, ANALYST_GROUP, ADMIN_GROUP)

    print("=" * 70)
    print("FULL ROLLBACK COMPLETE")
    print("=" * 70)
    print()
    print("Note: UC groups were NOT deleted. Remove groups manually if needed:")
    print(f"  - {ANALYST_GROUP}")
    for team_group in TEAM_GROUPS:
        print(f"  - {ANALYST_GROUP}-{team_group}")


# To execute rollback, uncomment the line below and run this cell:
# rollback_all()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Action | Status |
# MAGIC |--------|--------|
# MAGIC | Created analyst groups | Step 1 |
# MAGIC | Granted source catalog read access | Step 2 |
# MAGIC | Granted output catalog write access | Step 3 |
# MAGIC | Configured team-level permissions | Step 4 |
# MAGIC | Set up secret scope ACLs | Step 5 |
# MAGIC | Configured lineage access | Step 6 |
# MAGIC | Verified permissions | Step 7 |
# MAGIC
# MAGIC **Next steps:**
# MAGIC 1. Add individual users to the appropriate team groups via the Databricks Account Console
# MAGIC 2. Distribute the Designer Template Gallery to analysts
# MAGIC 3. Schedule a workshop using the `analyst_workshop_agenda.md` curriculum
