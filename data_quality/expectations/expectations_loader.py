# Databricks notebook source

# MAGIC %md
# MAGIC # Expectations Loader — Unity Catalog Rule Repository
# MAGIC
# MAGIC This notebook provides a centralized DQ rule repository backed by a Unity Catalog
# MAGIC Delta table.  It supports:
# MAGIC
# MAGIC - **Dynamic rule loading** by domain and pipeline layer (bronze/silver/gold)
# MAGIC - **CRUD helpers** for managing rules programmatically
# MAGIC - **Auto-creation** of the rules table with proper Delta properties and CDF
# MAGIC - **Seeder function** that populates the table with defaults for all 12 quality dimensions
# MAGIC
# MAGIC ## Architecture
# MAGIC
# MAGIC ```
# MAGIC ┌──────────────────────────┐
# MAGIC │  Unity Catalog           │
# MAGIC │  ┌────────────────────┐  │
# MAGIC │  │ dq_rules (Delta)   │  │  <── Single source of truth
# MAGIC │  │  + CDF enabled     │  │
# MAGIC │  │  + Time travel     │  │
# MAGIC │  └────────────────────┘  │
# MAGIC └────────────┬─────────────┘
# MAGIC              │
# MAGIC    ┌─────────┴──────────┐
# MAGIC    │  load_expectations  │  <── Called at pipeline definition time
# MAGIC    └─────────┬──────────┘
# MAGIC              │
# MAGIC   ┌──────────┼───────────┐
# MAGIC   ▼          ▼           ▼
# MAGIC @expect_all  @expect_    @expect_
# MAGIC (warn)       all_or_drop all_or_fail
# MAGIC ```
# MAGIC
# MAGIC ## Usage in a Lakeflow DLT Pipeline
# MAGIC
# MAGIC ```python
# MAGIC from data_quality.expectations.expectations_loader import load_expectations
# MAGIC
# MAGIC rules = load_expectations(domain="sales", layer="silver")
# MAGIC # rules == {
# MAGIC #   "warn": {"rule_name": "expression", ...},
# MAGIC #   "drop": {"rule_name": "expression", ...},
# MAGIC #   "fail": {"rule_name": "expression", ...},
# MAGIC # }
# MAGIC
# MAGIC @dlt.table(name="silver_orders")
# MAGIC @dlt.expect_all_or_fail(rules["fail"])
# MAGIC @dlt.expect_all_or_drop(rules["drop"])
# MAGIC @dlt.expect_all(rules["warn"])
# MAGIC def silver_orders():
# MAGIC     return dlt.read_stream("bronze_orders")
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "data_quality", "Schema / database for DQ rules")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
RULES_TABLE = f"{CATALOG}.{SCHEMA}.dq_rules"

print(f"Target rules table: {RULES_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create Catalog, Schema, and Rules Table (Idempotent)
# MAGIC
# MAGIC The rules table uses:
# MAGIC - **Change Data Feed (CDF)** for downstream audit and CDC consumers
# MAGIC - **Primary key constraint** on `rule_id` for governance
# MAGIC - **ARRAY<STRING> tags** for flexible labelling (e.g. `["pii", "regulatory"]`)
# MAGIC - **Dimension column** mapping rules to the 12 quality dimensions

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {RULES_TABLE} (
    rule_id                STRING        NOT NULL   COMMENT 'UUID v4 unique rule identifier',
    rule_name              STRING        NOT NULL   COMMENT 'Machine-friendly name, unique per domain+layer',
    domain                 STRING        NOT NULL   COMMENT 'Business domain: sales, finance, healthcare, iot, hr, marketing, generic',
    layer                  STRING        NOT NULL   COMMENT 'Medallion layer: bronze, silver, gold',
    dimension              STRING        NOT NULL   COMMENT 'Quality dimension: completeness, uniqueness, referential_integrity, freshness_sla, value_range, format_compliance, business_rule, temporal_consistency, schema_conformance, volume_threshold, cross_field_consistency, statistical_distribution',
    expectation_expression STRING        NOT NULL   COMMENT 'Spark SQL predicate: TRUE means the row passes',
    enforcement_mode       STRING        NOT NULL   COMMENT 'Action on failure: warn, drop, fail',
    description            STRING                   COMMENT 'Human-readable explanation of the rule',
    is_active              BOOLEAN       NOT NULL   COMMENT 'FALSE soft-deletes the rule without removing the row',
    priority               INT           NOT NULL   DEFAULT 100 COMMENT 'Execution priority (lower = higher priority)',
    created_at             TIMESTAMP     NOT NULL   COMMENT 'Row creation timestamp (UTC)',
    updated_at             TIMESTAMP     NOT NULL   COMMENT 'Last modification timestamp (UTC)',
    created_by             STRING                   COMMENT 'Databricks user or service principal that created the row',
    tags                   ARRAY<STRING>            COMMENT 'Arbitrary labels, e.g. ["pii", "regulatory", "critical"]',
    CONSTRAINT dq_rules_pk PRIMARY KEY (rule_id)
)
USING DELTA
COMMENT 'Centralized repository of reusable Lakeflow data-quality expectation rules'
TBLPROPERTIES (
    'delta.enableChangeDataFeed'       = 'true',
    'delta.minReaderVersion'           = '1',
    'delta.minWriterVersion'           = '4',
    'delta.columnMapping.mode'         = 'name',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
)
""")

print(f"Table {RULES_TABLE} ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Internal Helpers

# COMMAND ----------

import uuid
from datetime import datetime, timezone
from typing import Optional

# ---------------------------------------------------------------------------
# Validation constants
# ---------------------------------------------------------------------------

VALID_LAYERS = {"bronze", "silver", "gold"}

VALID_DIMENSIONS = {
    "completeness",
    "uniqueness",
    "referential_integrity",
    "freshness_sla",
    "value_range",
    "format_compliance",
    "business_rule",
    "temporal_consistency",
    "schema_conformance",
    "volume_threshold",
    "cross_field_consistency",
    "statistical_distribution",
}

VALID_ENFORCEMENT_MODES = {"warn", "drop", "fail"}


def _now_utc() -> str:
    """Return current UTC timestamp as an ISO-8601 string acceptable by Spark."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _current_user() -> str:
    """Best-effort retrieval of the currently executing Databricks identity."""
    try:
        return spark.sql("SELECT current_user()").collect()[0][0] or "unknown"
    except Exception:
        return "unknown"


def _validate_layer(layer: str) -> None:
    if layer not in VALID_LAYERS:
        raise ValueError(f"layer must be one of {VALID_LAYERS}, got '{layer}'")


def _validate_dimension(dimension: str) -> None:
    if dimension not in VALID_DIMENSIONS:
        raise ValueError(
            f"dimension must be one of {sorted(VALID_DIMENSIONS)}, got '{dimension}'"
        )


def _validate_enforcement(mode: str) -> None:
    if mode not in VALID_ENFORCEMENT_MODES:
        raise ValueError(
            f"enforcement_mode must be one of {VALID_ENFORCEMENT_MODES}, got '{mode}'"
        )


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. CRUD Operations

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3a. `add_rule()` — Insert or Upsert a Rule

# COMMAND ----------

from pyspark.sql import Row


def add_rule(
    rule_name: str,
    domain: str,
    layer: str,
    dimension: str,
    expectation_expression: str,
    enforcement_mode: str = "warn",
    description: str = "",
    is_active: bool = True,
    priority: int = 100,
    tags: Optional[list] = None,
    rule_id: Optional[str] = None,
) -> str:
    """Insert a new rule or upsert an existing one by rule_id.

    Parameters
    ----------
    rule_name              : Machine-friendly name.  Should be unique per domain+layer.
    domain                 : Business domain (e.g. sales, finance, generic).
    layer                  : Medallion layer: bronze, silver, gold.
    dimension              : Quality dimension from the 12-dimension taxonomy.
    expectation_expression : Spark SQL predicate that returns TRUE for valid rows.
    enforcement_mode       : warn, drop, or fail.
    description            : Human-readable documentation string.
    is_active              : Whether the rule is currently enabled.
    priority               : Execution priority (lower = higher priority).
    tags                   : Optional list of string labels.
    rule_id                : Supply to overwrite an existing rule; auto-generated if omitted.

    Returns
    -------
    str : The rule_id of the created or updated rule.
    """
    _validate_layer(layer)
    _validate_dimension(dimension)
    _validate_enforcement(enforcement_mode)

    rid = rule_id or str(uuid.uuid4())
    now = _now_utc()
    user = _current_user()
    tags_ = tags or []

    row = Row(
        rule_id=rid,
        rule_name=rule_name,
        domain=domain,
        layer=layer,
        dimension=dimension,
        expectation_expression=expectation_expression,
        enforcement_mode=enforcement_mode,
        description=description,
        is_active=is_active,
        priority=priority,
        created_at=now,
        updated_at=now,
        created_by=user,
        tags=tags_,
    )

    df = spark.createDataFrame([row])
    df.createOrReplaceTempView("_dq_rule_upsert_tmp")

    spark.sql(f"""
        MERGE INTO {RULES_TABLE} AS target
        USING _dq_rule_upsert_tmp AS source
        ON target.rule_id = source.rule_id
        WHEN MATCHED THEN UPDATE SET
            rule_name              = source.rule_name,
            domain                 = source.domain,
            layer                  = source.layer,
            dimension              = source.dimension,
            expectation_expression = source.expectation_expression,
            enforcement_mode       = source.enforcement_mode,
            description            = source.description,
            is_active              = source.is_active,
            priority               = source.priority,
            updated_at             = source.updated_at,
            created_by             = source.created_by,
            tags                   = source.tags
        WHEN NOT MATCHED THEN INSERT *
    """)

    print(f"Rule '{rule_name}' saved with id={rid}")
    return rid


# COMMAND ----------

# MAGIC %md
# MAGIC ### 3b. `update_rule()` — Modify an Existing Rule

# COMMAND ----------


def update_rule(rule_id: str, **fields) -> None:
    """Update one or more fields on an existing rule.

    Parameters
    ----------
    rule_id : The UUID of the rule to update.
    **fields : Keyword arguments for columns to update.  Supported columns:
               rule_name, domain, layer, dimension, expectation_expression,
               enforcement_mode, description, is_active, priority, tags.

    Raises
    ------
    ValueError : If an unsupported column is passed.
    """
    allowed = {
        "rule_name", "domain", "layer", "dimension", "expectation_expression",
        "enforcement_mode", "description", "is_active", "priority", "tags",
    }
    invalid = set(fields.keys()) - allowed
    if invalid:
        raise ValueError(f"Cannot update columns: {invalid}. Allowed: {allowed}")

    if "layer" in fields:
        _validate_layer(fields["layer"])
    if "dimension" in fields:
        _validate_dimension(fields["dimension"])
    if "enforcement_mode" in fields:
        _validate_enforcement(fields["enforcement_mode"])

    set_clauses = [f"updated_at = '{_now_utc()}'"]
    for col, val in fields.items():
        if isinstance(val, bool):
            set_clauses.append(f"{col} = {str(val).upper()}")
        elif isinstance(val, (int, float)):
            set_clauses.append(f"{col} = {val}")
        elif isinstance(val, list):
            array_items = ", ".join(f"'{item}'" for item in val)
            set_clauses.append(f"{col} = ARRAY({array_items})")
        else:
            escaped = str(val).replace("'", "''")
            set_clauses.append(f"{col} = '{escaped}'")

    set_sql = ", ".join(set_clauses)
    spark.sql(f"""
        UPDATE {RULES_TABLE}
        SET    {set_sql}
        WHERE  rule_id = '{rule_id}'
    """)
    print(f"Rule {rule_id} updated: {list(fields.keys())}")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 3c. `deactivate_rule()` — Soft Delete

# COMMAND ----------


def deactivate_rule(rule_id: str) -> None:
    """Soft-delete a rule by setting is_active = FALSE.

    The row is preserved for audit and time-travel purposes.
    """
    spark.sql(f"""
        UPDATE {RULES_TABLE}
        SET    is_active  = FALSE,
               updated_at = '{_now_utc()}'
        WHERE  rule_id    = '{rule_id}'
    """)
    print(f"Rule {rule_id} deactivated.")


def activate_rule(rule_id: str) -> None:
    """Re-activate a previously deactivated rule."""
    spark.sql(f"""
        UPDATE {RULES_TABLE}
        SET    is_active  = TRUE,
               updated_at = '{_now_utc()}'
        WHERE  rule_id    = '{rule_id}'
    """)
    print(f"Rule {rule_id} activated.")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 3d. `delete_rule()` — Hard Delete

# COMMAND ----------


def delete_rule(rule_id: str) -> None:
    """Permanently remove a rule from the repository.

    Prefer ``deactivate_rule()`` for reversible removal.  Use this only for
    cleanup of test or erroneously created rules.
    """
    spark.sql(f"DELETE FROM {RULES_TABLE} WHERE rule_id = '{rule_id}'")
    print(f"Rule {rule_id} permanently deleted.")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 3e. `list_rules()` — Query Rules

# COMMAND ----------


def list_rules(
    domain: Optional[str] = None,
    layer: Optional[str] = None,
    dimension: Optional[str] = None,
    active_only: bool = True,
) -> "pyspark.sql.DataFrame":
    """Return a Spark DataFrame of rules matching the filters.

    All filters are optional.  When omitted, the filter is not applied.

    Parameters
    ----------
    domain      : Filter by business domain.
    layer       : Filter by medallion layer.
    dimension   : Filter by quality dimension.
    active_only : When True (default), only return active rules.

    Returns
    -------
    pyspark.sql.DataFrame
    """
    conditions = []
    if active_only:
        conditions.append("is_active = TRUE")
    if domain:
        conditions.append(f"domain = '{domain}'")
    if layer:
        _validate_layer(layer)
        conditions.append(f"layer = '{layer}'")
    if dimension:
        _validate_dimension(dimension)
        conditions.append(f"dimension = '{dimension}'")

    where_clause = " AND ".join(conditions) if conditions else "1 = 1"

    return spark.sql(f"""
        SELECT rule_id, rule_name, domain, layer, dimension,
               expectation_expression, enforcement_mode, description,
               is_active, priority, tags, created_at, updated_at, created_by
        FROM   {RULES_TABLE}
        WHERE  {where_clause}
        ORDER BY domain, layer, priority, rule_name
    """)


# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Rule Loading for DLT Pipelines

# COMMAND ----------


def load_expectations(
    domain: str,
    layer: str,
    include_generic: bool = True,
) -> dict[str, dict[str, str]]:
    """Load expectations from the rules table, grouped by enforcement mode.

    This is the primary integration point for DLT pipelines.  Call this at
    pipeline definition time and pass the result to ``@dlt.expect_all``,
    ``@dlt.expect_all_or_drop``, and ``@dlt.expect_all_or_fail``.

    Parameters
    ----------
    domain          : Business domain to load rules for.
    layer           : Medallion layer: bronze, silver, gold.
    include_generic : When True (default), also load rules from the ``generic``
                      domain, which apply across all pipelines.

    Returns
    -------
    dict
        Nested dict keyed by enforcement mode::

            {
                "warn": {"rule_name": "expression", ...},
                "drop": {"rule_name": "expression", ...},
                "fail": {"rule_name": "expression", ...},
            }

    Example
    -------
    >>> rules = load_expectations("sales", "silver")
    >>> rules["drop"]
    {'sales_silver_amount_positive': 'amount > 0', ...}
    """
    _validate_layer(layer)

    try:
        domain_filter = f"(domain = '{domain}'"
        if include_generic and domain != "generic":
            domain_filter += " OR domain = 'generic'"
        domain_filter += ")"

        rows = spark.sql(f"""
            SELECT rule_name, expectation_expression, enforcement_mode
            FROM   {RULES_TABLE}
            WHERE  {domain_filter}
              AND  layer     = '{layer}'
              AND  is_active = TRUE
            ORDER BY priority, rule_name
        """).collect()

        result: dict[str, dict[str, str]] = {"warn": {}, "drop": {}, "fail": {}}
        for r in rows:
            mode = r["enforcement_mode"]
            if mode in result:
                result[mode][r["rule_name"]] = r["expectation_expression"]

        total = sum(len(v) for v in result.values())
        print(
            f"[load_expectations] Loaded {total} active rules "
            f"for domain='{domain}', layer='{layer}'"
        )
        return result

    except Exception as exc:
        print(
            f"[load_expectations] WARNING: Could not read rules from "
            f"'{RULES_TABLE}': {exc}. Returning empty expectations."
        )
        return {"warn": {}, "drop": {}, "fail": {}}


def load_expectations_flat(
    domain: str,
    layer: str,
    include_generic: bool = True,
) -> dict[str, str]:
    """Convenience wrapper that returns all rules in a single flat dict.

    Useful when you want a single ``@dlt.expect_all`` call and handle failures
    uniformly.  All enforcement modes are collapsed into one dict.

    Parameters
    ----------
    domain          : Business domain.
    layer           : Medallion layer.
    include_generic : Also load generic-domain rules.

    Returns
    -------
    dict  {rule_name: expectation_expression}
    """
    nested = load_expectations(domain, layer, include_generic)
    flat: dict[str, str] = {}
    for mode_rules in nested.values():
        flat.update(mode_rules)
    return flat


def load_expectations_by_dimension(
    domain: str,
    layer: str,
    include_generic: bool = True,
) -> dict[str, dict[str, str]]:
    """Load expectations grouped by quality dimension instead of enforcement mode.

    Useful for reporting and dashboards that need to track pass/fail rates per
    dimension.

    Returns
    -------
    dict
        Keyed by dimension name, e.g.::

            {
                "completeness": {"rule_name": "expression", ...},
                "uniqueness": {"rule_name": "expression", ...},
                ...
            }
    """
    _validate_layer(layer)

    try:
        domain_filter = f"(domain = '{domain}'"
        if include_generic and domain != "generic":
            domain_filter += " OR domain = 'generic'"
        domain_filter += ")"

        rows = spark.sql(f"""
            SELECT rule_name, expectation_expression, dimension
            FROM   {RULES_TABLE}
            WHERE  {domain_filter}
              AND  layer     = '{layer}'
              AND  is_active = TRUE
            ORDER BY dimension, priority, rule_name
        """).collect()

        result: dict[str, dict[str, str]] = {}
        for r in rows:
            dim = r["dimension"]
            if dim not in result:
                result[dim] = {}
            result[dim][r["rule_name"]] = r["expectation_expression"]

        total = sum(len(v) for v in result.values())
        print(
            f"[load_expectations_by_dimension] Loaded {total} active rules "
            f"across {len(result)} dimensions for domain='{domain}', layer='{layer}'"
        )
        return result

    except Exception as exc:
        print(
            f"[load_expectations_by_dimension] WARNING: Could not read rules: {exc}. "
            "Returning empty dict."
        )
        return {}


# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Seed Data — 12-Dimension Defaults
# MAGIC
# MAGIC The seeder populates the rules table with a comprehensive set of example rules
# MAGIC covering all 12 quality dimensions across bronze, silver, and gold layers.
# MAGIC These rules use the `generic` domain and can be adapted to any pipeline.

# COMMAND ----------

SEED_RULES = [
    # =========================================================================
    # DIMENSION 1: COMPLETENESS
    # =========================================================================
    {
        "rule_name": "generic_bronze_primary_key_not_null",
        "domain": "generic",
        "layer": "bronze",
        "dimension": "completeness",
        "expectation_expression": "record_id IS NOT NULL",
        "enforcement_mode": "warn",
        "description": "Primary key must not be null at ingestion.",
        "priority": 10,
        "tags": ["critical", "completeness"],
    },
    {
        "rule_name": "generic_bronze_required_fields_present",
        "domain": "generic",
        "layer": "bronze",
        "dimension": "completeness",
        "expectation_expression": "entity_id IS NOT NULL AND event_timestamp IS NOT NULL",
        "enforcement_mode": "warn",
        "description": "Core entity and timestamp fields must be present at Bronze.",
        "priority": 10,
        "tags": ["completeness"],
    },
    {
        "rule_name": "generic_silver_no_empty_strings",
        "domain": "generic",
        "layer": "silver",
        "dimension": "completeness",
        "expectation_expression": "LENGTH(TRIM(CAST(record_id AS STRING))) > 0",
        "enforcement_mode": "drop",
        "description": "Primary key must not be empty or whitespace-only at Silver.",
        "priority": 10,
        "tags": ["completeness"],
    },

    # =========================================================================
    # DIMENSION 2: UNIQUENESS
    # =========================================================================
    {
        "rule_name": "generic_bronze_pk_not_null_for_dedup",
        "domain": "generic",
        "layer": "bronze",
        "dimension": "uniqueness",
        "expectation_expression": "record_id IS NOT NULL",
        "enforcement_mode": "warn",
        "description": "PK non-null is a prerequisite for downstream deduplication.",
        "priority": 20,
        "tags": ["uniqueness"],
    },
    {
        "rule_name": "generic_silver_composite_key_not_null",
        "domain": "generic",
        "layer": "silver",
        "dimension": "uniqueness",
        "expectation_expression": "record_id IS NOT NULL AND entity_id IS NOT NULL",
        "enforcement_mode": "drop",
        "description": "Composite key columns must all be non-null for dedup at Silver.",
        "priority": 20,
        "tags": ["uniqueness"],
    },

    # =========================================================================
    # DIMENSION 3: REFERENTIAL INTEGRITY
    # =========================================================================
    {
        "rule_name": "generic_silver_status_in_lookup",
        "domain": "generic",
        "layer": "silver",
        "dimension": "referential_integrity",
        "expectation_expression": "status IN ('PENDING', 'ACTIVE', 'COMPLETE', 'CANCELLED', 'ERROR')",
        "enforcement_mode": "drop",
        "description": "Status must be a recognized lifecycle value.",
        "priority": 30,
        "tags": ["referential_integrity", "reference-data"],
    },
    {
        "rule_name": "generic_silver_category_valid",
        "domain": "generic",
        "layer": "silver",
        "dimension": "referential_integrity",
        "expectation_expression": "category IS NULL OR category IN ('TYPE_A', 'TYPE_B', 'TYPE_C', 'TYPE_D')",
        "enforcement_mode": "warn",
        "description": "Category must be a known value when present.",
        "priority": 30,
        "tags": ["referential_integrity"],
    },

    # =========================================================================
    # DIMENSION 4: FRESHNESS SLA
    # =========================================================================
    {
        "rule_name": "generic_bronze_data_within_sla",
        "domain": "generic",
        "layer": "bronze",
        "dimension": "freshness_sla",
        "expectation_expression": "event_timestamp >= CURRENT_TIMESTAMP() - INTERVAL 4 HOURS",
        "enforcement_mode": "warn",
        "description": "Bronze data should arrive within 4 hours of event time.",
        "priority": 40,
        "tags": ["freshness", "sla"],
    },
    {
        "rule_name": "generic_bronze_not_epoch_zero",
        "domain": "generic",
        "layer": "bronze",
        "dimension": "freshness_sla",
        "expectation_expression": "event_timestamp >= TIMESTAMP '2020-01-01 00:00:00'",
        "enforcement_mode": "warn",
        "description": "Reject records with timestamps before system launch (catches epoch-zero bugs).",
        "priority": 40,
        "tags": ["freshness"],
    },

    # =========================================================================
    # DIMENSION 5: VALUE RANGE
    # =========================================================================
    {
        "rule_name": "generic_silver_metric_value_positive",
        "domain": "generic",
        "layer": "silver",
        "dimension": "value_range",
        "expectation_expression": "metric_value IS NULL OR metric_value > 0",
        "enforcement_mode": "drop",
        "description": "Metric values must be positive when present.",
        "priority": 50,
        "tags": ["value_range"],
    },
    {
        "rule_name": "generic_silver_metric_within_bounds",
        "domain": "generic",
        "layer": "silver",
        "dimension": "value_range",
        "expectation_expression": "metric_value IS NULL OR metric_value <= 1000000",
        "enforcement_mode": "drop",
        "description": "Metric values above 1M are likely data errors.",
        "priority": 50,
        "tags": ["value_range"],
    },
    {
        "rule_name": "generic_silver_quantity_non_negative",
        "domain": "generic",
        "layer": "silver",
        "dimension": "value_range",
        "expectation_expression": "quantity IS NULL OR (quantity >= 0 AND quantity <= 99999)",
        "enforcement_mode": "drop",
        "description": "Quantity must be non-negative and below 100k.",
        "priority": 50,
        "tags": ["value_range"],
    },
    {
        "rule_name": "generic_gold_aggregate_non_negative",
        "domain": "generic",
        "layer": "gold",
        "dimension": "value_range",
        "expectation_expression": "total_metric_value >= 0",
        "enforcement_mode": "fail",
        "description": "Gold aggregate totals must be non-negative.",
        "priority": 50,
        "tags": ["value_range", "critical"],
    },

    # =========================================================================
    # DIMENSION 6: FORMAT COMPLIANCE
    # =========================================================================
    {
        "rule_name": "generic_silver_email_format",
        "domain": "generic",
        "layer": "silver",
        "dimension": "format_compliance",
        "expectation_expression": "email IS NULL OR email RLIKE '^[A-Za-z0-9._%+\\\\-]+@[A-Za-z0-9.\\\\-]+\\\\.[A-Za-z]{2,}$'",
        "enforcement_mode": "warn",
        "description": "Email addresses must match a minimal RFC-5322 pattern.",
        "priority": 60,
        "tags": ["format", "pii"],
    },
    {
        "rule_name": "generic_silver_phone_e164",
        "domain": "generic",
        "layer": "silver",
        "dimension": "format_compliance",
        "expectation_expression": "phone IS NULL OR phone RLIKE '^\\\\+[1-9][0-9]{1,14}$'",
        "enforcement_mode": "warn",
        "description": "Phone numbers must match E.164 international format.",
        "priority": 60,
        "tags": ["format", "pii"],
    },
    {
        "rule_name": "generic_bronze_timestamp_parseable",
        "domain": "generic",
        "layer": "bronze",
        "dimension": "format_compliance",
        "expectation_expression": "event_timestamp IS NULL OR CAST(event_timestamp AS TIMESTAMP) IS NOT NULL",
        "enforcement_mode": "warn",
        "description": "Event timestamp string must be castable to TIMESTAMP type.",
        "priority": 60,
        "tags": ["format", "temporal"],
    },

    # =========================================================================
    # DIMENSION 7: BUSINESS RULE VALIDATION
    # =========================================================================
    {
        "rule_name": "generic_silver_end_after_start",
        "domain": "generic",
        "layer": "silver",
        "dimension": "business_rule",
        "expectation_expression": "start_date IS NULL OR end_date IS NULL OR end_date >= start_date",
        "enforcement_mode": "drop",
        "description": "End date must be on or after start date.",
        "priority": 70,
        "tags": ["business_rule", "temporal"],
    },
    {
        "rule_name": "generic_gold_event_count_positive",
        "domain": "generic",
        "layer": "gold",
        "dimension": "business_rule",
        "expectation_expression": "event_count > 0",
        "enforcement_mode": "fail",
        "description": "Every Gold summary group must contain at least one source event.",
        "priority": 70,
        "tags": ["business_rule", "critical"],
    },

    # =========================================================================
    # DIMENSION 8: TEMPORAL CONSISTENCY
    # =========================================================================
    {
        "rule_name": "generic_silver_not_future_event",
        "domain": "generic",
        "layer": "silver",
        "dimension": "temporal_consistency",
        "expectation_expression": "event_timestamp IS NULL OR event_timestamp <= CURRENT_TIMESTAMP() + INTERVAL 5 MINUTES",
        "enforcement_mode": "drop",
        "description": "Events should not be in the future (5-minute tolerance for clock skew).",
        "priority": 80,
        "tags": ["temporal"],
    },
    {
        "rule_name": "generic_silver_created_before_updated",
        "domain": "generic",
        "layer": "silver",
        "dimension": "temporal_consistency",
        "expectation_expression": "created_at IS NULL OR updated_at IS NULL OR created_at <= updated_at",
        "enforcement_mode": "warn",
        "description": "created_at should not be after updated_at.",
        "priority": 80,
        "tags": ["temporal"],
    },

    # =========================================================================
    # DIMENSION 9: SCHEMA CONFORMANCE
    # =========================================================================
    {
        "rule_name": "generic_bronze_schema_core_columns",
        "domain": "generic",
        "layer": "bronze",
        "dimension": "schema_conformance",
        "expectation_expression": "record_id IS NOT NULL AND entity_id IS NOT NULL AND event_timestamp IS NOT NULL",
        "enforcement_mode": "warn",
        "description": "Core schema columns must be present in every Bronze record.",
        "priority": 90,
        "tags": ["schema"],
    },
    {
        "rule_name": "generic_silver_metric_castable",
        "domain": "generic",
        "layer": "silver",
        "dimension": "schema_conformance",
        "expectation_expression": "metric_value IS NULL OR CAST(metric_value AS DOUBLE) IS NOT NULL",
        "enforcement_mode": "drop",
        "description": "metric_value must be castable to DOUBLE at Silver.",
        "priority": 90,
        "tags": ["schema"],
    },

    # =========================================================================
    # DIMENSION 10: VOLUME THRESHOLD
    # =========================================================================
    {
        "rule_name": "generic_gold_row_count_minimum",
        "domain": "generic",
        "layer": "gold",
        "dimension": "volume_threshold",
        "expectation_expression": "row_count >= 1",
        "enforcement_mode": "fail",
        "description": "Gold summary must contain at least one row per group.",
        "priority": 100,
        "tags": ["volume", "critical"],
    },
    {
        "rule_name": "generic_gold_row_count_maximum",
        "domain": "generic",
        "layer": "gold",
        "dimension": "volume_threshold",
        "expectation_expression": "row_count <= 10000000",
        "enforcement_mode": "fail",
        "description": "Row count exceeding 10M per group indicates a data explosion.",
        "priority": 100,
        "tags": ["volume", "critical"],
    },

    # =========================================================================
    # DIMENSION 11: CROSS-FIELD CONSISTENCY
    # =========================================================================
    {
        "rule_name": "generic_silver_complete_has_entity",
        "domain": "generic",
        "layer": "silver",
        "dimension": "cross_field_consistency",
        "expectation_expression": "NOT(status = 'COMPLETE') OR (entity_id IS NOT NULL)",
        "enforcement_mode": "drop",
        "description": "Completed records must have an entity_id.",
        "priority": 110,
        "tags": ["cross_field"],
    },
    {
        "rule_name": "generic_silver_active_has_timestamp",
        "domain": "generic",
        "layer": "silver",
        "dimension": "cross_field_consistency",
        "expectation_expression": "NOT(status = 'ACTIVE') OR (event_timestamp IS NOT NULL)",
        "enforcement_mode": "drop",
        "description": "Active records must have an event timestamp.",
        "priority": 110,
        "tags": ["cross_field"],
    },

    # =========================================================================
    # DIMENSION 12: STATISTICAL DISTRIBUTION
    # =========================================================================
    {
        "rule_name": "generic_gold_metric_z_score",
        "domain": "generic",
        "layer": "gold",
        "dimension": "statistical_distribution",
        "expectation_expression": "avg_metric_value IS NULL OR ABS(avg_metric_value - 500) / 250 <= 4.0",
        "enforcement_mode": "warn",
        "description": "Average metric value z-score check (mean=500, stddev=250, threshold=4 sigma). Adjust mean/stddev to your domain.",
        "priority": 120,
        "tags": ["statistical", "outlier"],
    },
    {
        "rule_name": "generic_silver_metric_not_nan",
        "domain": "generic",
        "layer": "silver",
        "dimension": "statistical_distribution",
        "expectation_expression": "metric_value IS NULL OR metric_value = metric_value",
        "enforcement_mode": "drop",
        "description": "NaN check: metric_value = metric_value is FALSE only for NaN in Spark SQL.",
        "priority": 120,
        "tags": ["statistical"],
    },
]


def seed_rules(overwrite: bool = False) -> None:
    """Insert seed rules into the repository.

    Parameters
    ----------
    overwrite : If True, upsert every seed rule even if it already exists.
                If False (default), skip rules that already exist (matched by
                rule_name + domain + layer).
    """
    try:
        existing = {
            (r["rule_name"], r["domain"], r["layer"])
            for r in spark.sql(
                f"SELECT rule_name, domain, layer FROM {RULES_TABLE}"
            ).collect()
        }
    except Exception:
        existing = set()

    inserted = 0
    skipped = 0
    for rule in SEED_RULES:
        key = (rule["rule_name"], rule["domain"], rule["layer"])
        if key in existing and not overwrite:
            skipped += 1
            continue
        add_rule(**rule)
        inserted += 1

    print(
        f"Seed complete: {inserted} inserted, {skipped} skipped (already existed). "
        f"Total seed rules: {len(SEED_RULES)}."
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ### Run Seeder

# COMMAND ----------

seed_rules(overwrite=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Verify Seeded Rules

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT dimension, layer, enforcement_mode, COUNT(*) AS rule_count
        FROM   {RULES_TABLE}
        WHERE  is_active = TRUE
        GROUP  BY dimension, layer, enforcement_mode
        ORDER  BY dimension, layer, enforcement_mode
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Usage in a Lakeflow DLT Pipeline
# MAGIC
# MAGIC Copy the pattern below into your DLT pipeline notebook.
# MAGIC
# MAGIC ```python
# MAGIC # DLT pipeline notebook
# MAGIC import dlt
# MAGIC from data_quality.expectations.expectations_loader import load_expectations
# MAGIC
# MAGIC # ── Load rules for your domain + layer ──────────────────────
# MAGIC DOMAIN = "sales"
# MAGIC
# MAGIC bronze_rules = load_expectations(DOMAIN, "bronze")
# MAGIC silver_rules = load_expectations(DOMAIN, "silver")
# MAGIC gold_rules   = load_expectations(DOMAIN, "gold")
# MAGIC
# MAGIC # ── Bronze ──────────────────────────────────────────────────
# MAGIC @dlt.table(name="bronze_orders")
# MAGIC @dlt.expect_all(bronze_rules["warn"])
# MAGIC def bronze_orders():
# MAGIC     return (
# MAGIC         spark.readStream.format("cloudFiles")
# MAGIC         .option("cloudFiles.format", "json")
# MAGIC         .load("/Volumes/main/sales/raw/orders")
# MAGIC     )
# MAGIC
# MAGIC # ── Silver ──────────────────────────────────────────────────
# MAGIC @dlt.table(name="silver_orders")
# MAGIC @dlt.expect_all_or_fail(silver_rules["fail"])
# MAGIC @dlt.expect_all_or_drop(silver_rules["drop"])
# MAGIC @dlt.expect_all(silver_rules["warn"])
# MAGIC def silver_orders():
# MAGIC     return dlt.read_stream("bronze_orders")
# MAGIC
# MAGIC # ── Gold ────────────────────────────────────────────────────
# MAGIC @dlt.table(name="gold_daily_summary")
# MAGIC @dlt.expect_all_or_fail(gold_rules["fail"])
# MAGIC @dlt.expect_all(gold_rules["warn"])
# MAGIC def gold_daily_summary():
# MAGIC     return (
# MAGIC         dlt.read("silver_orders")
# MAGIC         .groupBy("entity_id", "event_date")
# MAGIC         .agg(F.count("*").alias("row_count"))
# MAGIC     )
# MAGIC ```
# MAGIC
# MAGIC ### Flat-Dict Variant
# MAGIC
# MAGIC ```python
# MAGIC from data_quality.expectations.expectations_loader import load_expectations_flat
# MAGIC
# MAGIC @dlt.table(name="silver_orders")
# MAGIC @dlt.expect_all_or_drop(load_expectations_flat("sales", "silver"))
# MAGIC def silver_orders():
# MAGIC     return dlt.read_stream("bronze_orders")
# MAGIC ```
# MAGIC
# MAGIC ### Dimension-Grouped Variant (for dashboards)
# MAGIC
# MAGIC ```python
# MAGIC from data_quality.expectations.expectations_loader import load_expectations_by_dimension
# MAGIC
# MAGIC dim_rules = load_expectations_by_dimension("sales", "silver")
# MAGIC # dim_rules == {
# MAGIC #   "completeness": {...},
# MAGIC #   "value_range": {...},
# MAGIC #   ...
# MAGIC # }
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Quick CRUD Examples

# COMMAND ----------

# Add a domain-specific rule
new_id = add_rule(
    rule_name="sales_silver_order_total_positive",
    domain="sales",
    layer="silver",
    dimension="value_range",
    expectation_expression="order_total > 0",
    enforcement_mode="drop",
    description="Order totals must be positive at the Silver layer.",
    tags=["sales", "value_range"],
)
print(f"New rule id: {new_id}")

# COMMAND ----------

# List all active Silver rules for the sales domain
display(list_rules(domain="sales", layer="silver"))

# COMMAND ----------

# Load rules ready for DLT wiring
rules_dict = load_expectations("sales", "silver")
print("warn rules:", rules_dict["warn"])
print("drop rules:", rules_dict["drop"])
print("fail rules:", rules_dict["fail"])

# COMMAND ----------

# Deactivate the example rule (uncomment to run)
# deactivate_rule(new_id)
