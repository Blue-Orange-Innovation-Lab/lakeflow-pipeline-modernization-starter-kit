# Databricks notebook source

# MAGIC %md
# MAGIC # Lakeflow Pipeline Expectations Library — Unity Catalog Data Quality Framework
# MAGIC
# MAGIC **Reusable DQ expectations covering 12 enterprise quality dimensions.**
# MAGIC
# MAGIC This library provides factory functions that return DLT-compatible expectation
# MAGIC dictionaries (`{rule_name: sql_expression}`).  Each function accepts table and
# MAGIC column parameters so the same quality dimension can be applied to any pipeline
# MAGIC without copy-pasting SQL expressions.
# MAGIC
# MAGIC ## Quality Dimensions
# MAGIC
# MAGIC | # | Dimension | Function |
# MAGIC |---|-----------|----------|
# MAGIC | 1 | Completeness | `completeness_expectations` |
# MAGIC | 2 | Uniqueness | `uniqueness_expectations` |
# MAGIC | 3 | Referential integrity | `referential_integrity_expectations` |
# MAGIC | 4 | Freshness SLA | `freshness_sla_expectations` |
# MAGIC | 5 | Value range | `value_range_expectations` |
# MAGIC | 6 | Format compliance | `format_compliance_expectations` |
# MAGIC | 7 | Business rule validation | `business_rule_expectations` |
# MAGIC | 8 | Temporal consistency | `temporal_consistency_expectations` |
# MAGIC | 9 | Schema conformance | `schema_conformance_expectations` |
# MAGIC | 10 | Volume threshold | `volume_threshold_expectations` |
# MAGIC | 11 | Cross-field consistency | `cross_field_expectations` |
# MAGIC | 12 | Statistical distribution | `statistical_distribution_expectations` |
# MAGIC
# MAGIC ## Medallion Layer Strategy
# MAGIC
# MAGIC | Layer  | DLT Decorator              | On Violation                    | Recommended Dimensions               |
# MAGIC |--------|----------------------------|---------------------------------|--------------------------------------|
# MAGIC | Bronze | `@dlt.expect_all`          | WARN — retain every record      | 1, 4, 9, 10                         |
# MAGIC | Silver | `@dlt.expect_all_or_drop`  | DROP — discard bad records      | 2, 3, 5, 6, 7, 8, 11               |
# MAGIC | Gold   | `@dlt.expect_all_or_fail`  | FAIL — abort the pipeline       | 5, 10, 12                           |
# MAGIC
# MAGIC ## Usage
# MAGIC
# MAGIC ```python
# MAGIC import dlt
# MAGIC from data_quality.expectations.pipeline_expectations import (
# MAGIC     completeness_expectations,
# MAGIC     uniqueness_expectations,
# MAGIC     value_range_expectations,
# MAGIC )
# MAGIC
# MAGIC BRONZE_RULES = {
# MAGIC     **completeness_expectations(columns=["order_id", "customer_id", "order_date"]),
# MAGIC     **uniqueness_expectations(key_columns=["order_id"]),
# MAGIC }
# MAGIC
# MAGIC @dlt.table(name="bronze_orders")
# MAGIC @dlt.expect_all(BRONZE_RULES)
# MAGIC def bronze_orders():
# MAGIC     return spark.readStream.format("cloudFiles") ...
# MAGIC ```
# MAGIC
# MAGIC ## References
# MAGIC
# MAGIC - [DLT Expectations docs](https://docs.databricks.com/en/delta-live-tables/expectations.html)
# MAGIC - [Unity Catalog best practices](https://docs.databricks.com/en/data-governance/unity-catalog/best-practices.html)

# COMMAND ----------

from typing import Optional

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 1: Completeness
# MAGIC
# MAGIC Validates that required fields are not null and not empty.  Apply at **Bronze** to
# MAGIC catch missing data at ingest before it propagates downstream.

# COMMAND ----------


def completeness_expectations(
    columns: list[str],
    check_empty_strings: bool = True,
    prefix: str = "completeness",
) -> dict[str, str]:
    """Return DLT expectations that check for null and optionally empty values.

    Args:
        columns: List of column names that must be present and non-null.
        check_empty_strings: When True (default), also rejects empty or
            whitespace-only strings via ``LENGTH(TRIM(col)) > 0``.
        prefix: Rule name prefix for namespacing in multi-dimension sets.

    Returns:
        Dict of ``{rule_name: sql_expression}`` suitable for ``@dlt.expect_all``.

    Example::

        completeness_expectations(["order_id", "customer_id"])
        # => {
        #   "completeness_order_id_not_null": "order_id IS NOT NULL AND LENGTH(TRIM(order_id)) > 0",
        #   "completeness_customer_id_not_null": "customer_id IS NOT NULL AND LENGTH(TRIM(customer_id)) > 0",
        # }
    """
    expectations: dict[str, str] = {}
    for col in columns:
        rule_name = f"{prefix}_{col}_not_null"
        if check_empty_strings:
            expectations[rule_name] = (
                f"{col} IS NOT NULL AND LENGTH(TRIM(CAST({col} AS STRING))) > 0"
            )
        else:
            expectations[rule_name] = f"{col} IS NOT NULL"
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 2: Uniqueness
# MAGIC
# MAGIC Validates that primary keys and natural keys do not contain duplicates within a
# MAGIC streaming micro-batch or batch window.  Note that true global uniqueness across
# MAGIC the full table requires a `MERGE` or dedup pattern; these expectations catch
# MAGIC intra-batch duplicates and null keys.

# COMMAND ----------


def uniqueness_expectations(
    key_columns: list[str],
    prefix: str = "uniqueness",
) -> dict[str, str]:
    """Return DLT expectations that enforce non-null primary/natural keys.

    DLT expectations are evaluated per-row, so true uniqueness enforcement
    requires ``dropDuplicates()`` in the table function.  These expectations
    ensure the key columns are populated — a prerequisite for dedup to work.

    For composite keys, each column is checked individually for non-null, and a
    combined non-null rule is also generated.

    Args:
        key_columns: Column names forming the primary or natural key.
        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        uniqueness_expectations(["order_id", "line_item_id"])
        # => {
        #   "uniqueness_order_id_not_null": "order_id IS NOT NULL",
        #   "uniqueness_line_item_id_not_null": "line_item_id IS NOT NULL",
        #   "uniqueness_composite_key_not_null": "order_id IS NOT NULL AND line_item_id IS NOT NULL",
        # }
    """
    expectations: dict[str, str] = {}
    for col in key_columns:
        expectations[f"{prefix}_{col}_not_null"] = f"{col} IS NOT NULL"
    if len(key_columns) > 1:
        composite_expr = " AND ".join(f"{col} IS NOT NULL" for col in key_columns)
        expectations[f"{prefix}_composite_key_not_null"] = composite_expr
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 3: Referential Integrity
# MAGIC
# MAGIC Validates that foreign key values exist in a reference set.  Two modes:
# MAGIC
# MAGIC - **Static lookup**: FK must be in a hard-coded list of valid values.
# MAGIC - **Dynamic lookup**: FK must exist in a Unity Catalog reference table
# MAGIC   (requires a subquery or pre-materialized lookup).
# MAGIC
# MAGIC Because DLT expectations are Spark SQL expressions evaluated per row, dynamic
# MAGIC lookups use an `EXISTS (SELECT 1 FROM ...)` subquery pattern.

# COMMAND ----------


def referential_integrity_expectations(
    foreign_keys: dict[str, str],
    prefix: str = "ref_integrity",
) -> dict[str, str]:
    """Return DLT expectations that validate foreign key references.

    Args:
        foreign_keys: Mapping of ``{column_name: validation_expression}``.
            The validation expression should be a SQL boolean that returns
            TRUE when the FK is valid.  Examples:

            - Static:  ``"status IN ('ACTIVE', 'CLOSED', 'PENDING')"``
            - Dynamic: ``"customer_id IN (SELECT id FROM catalog.schema.customers)"``
            - Nullable FK: ``"region_id IS NULL OR region_id IN (SELECT ...)"``

        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        referential_integrity_expectations({
            "customer_id": "customer_id IN (SELECT id FROM main.core.customers)",
            "product_id": "product_id IN (SELECT id FROM main.core.products)",
            "status": "status IN ('ACTIVE', 'INACTIVE', 'SUSPENDED')",
        })
    """
    expectations: dict[str, str] = {}
    for col, expr in foreign_keys.items():
        expectations[f"{prefix}_{col}_valid"] = expr
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 4: Freshness SLA
# MAGIC
# MAGIC Validates that data arrived within an expected time window.  Use at **Bronze**
# MAGIC to detect stale ingestion, or at **Gold** to ensure aggregations are current.
# MAGIC
# MAGIC The `max_delay` parameter accepts Spark SQL interval syntax, e.g.
# MAGIC `"2 HOURS"`, `"30 MINUTES"`, `"1 DAY"`.

# COMMAND ----------


def freshness_sla_expectations(
    timestamp_column: str,
    max_delay: str = "2 HOURS",
    min_historical_date: Optional[str] = None,
    prefix: str = "freshness",
) -> dict[str, str]:
    """Return DLT expectations that enforce data freshness SLAs.

    Args:
        timestamp_column: Column containing the event or record timestamp.
        max_delay: Maximum allowed age of a record relative to the current
            wall-clock time, as a Spark SQL interval string (e.g. ``"2 HOURS"``,
            ``"30 MINUTES"``, ``"1 DAY"``).
        min_historical_date: Optional ISO date string (e.g. ``"2020-01-01"``)
            that rejects records older than a hard floor.  Useful for catching
            epoch-zero or year-1970 timestamps from faulty sources.
        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        freshness_sla_expectations("event_timestamp", max_delay="4 HOURS")
        # => {
        #   "freshness_event_timestamp_within_sla":
        #       "event_timestamp >= CURRENT_TIMESTAMP() - INTERVAL 4 HOURS",
        # }
    """
    expectations: dict[str, str] = {}
    expectations[f"{prefix}_{timestamp_column}_within_sla"] = (
        f"{timestamp_column} >= CURRENT_TIMESTAMP() - INTERVAL {max_delay}"
    )
    if min_historical_date:
        expectations[f"{prefix}_{timestamp_column}_after_floor"] = (
            f"{timestamp_column} >= TIMESTAMP '{min_historical_date} 00:00:00'"
        )
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 5: Value Range
# MAGIC
# MAGIC Validates that numeric columns fall within expected bounds and date columns
# MAGIC stay within reasonable ranges.  Catch physically impossible or contractually
# MAGIC invalid values before they corrupt downstream aggregations.

# COMMAND ----------


def value_range_expectations(
    ranges: dict[str, dict],
    prefix: str = "range",
) -> dict[str, str]:
    """Return DLT expectations that enforce numeric and date range bounds.

    Args:
        ranges: Mapping of ``{column_name: bounds_dict}``.  Each bounds dict
            may contain:

            - ``min`` (numeric or date string): Minimum allowed value (inclusive).
            - ``max`` (numeric or date string): Maximum allowed value (inclusive).
            - ``allow_null`` (bool): If True, NULL values pass.  Default False.
            - ``type`` (str): ``"numeric"`` (default) or ``"date"``.

        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        value_range_expectations({
            "amount": {"min": 0, "max": 1_000_000, "allow_null": False},
            "quantity": {"min": 1, "max": 99_999},
            "order_date": {"min": "2020-01-01", "max": "2030-12-31", "type": "date"},
        })
    """
    expectations: dict[str, str] = {}
    for col, bounds in ranges.items():
        allow_null = bounds.get("allow_null", False)
        col_type = bounds.get("type", "numeric")
        null_prefix = f"{col} IS NULL OR " if allow_null else ""

        conditions: list[str] = []
        if "min" in bounds:
            if col_type == "date":
                conditions.append(f"{col} >= '{bounds['min']}'")
            else:
                conditions.append(f"{col} >= {bounds['min']}")
        if "max" in bounds:
            if col_type == "date":
                conditions.append(f"{col} <= '{bounds['max']}'")
            else:
                conditions.append(f"{col} <= {bounds['max']}")

        if conditions:
            combined = " AND ".join(conditions)
            expectations[f"{prefix}_{col}_in_bounds"] = f"{null_prefix}({combined})"
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 6: Format Compliance
# MAGIC
# MAGIC Validates that string columns match expected regex patterns.  Common patterns
# MAGIC for email, phone, SSN masks, ISO dates, UUIDs, and custom identifiers are
# MAGIC provided as convenience constants.

# COMMAND ----------

# Pre-built regex patterns for common enterprise formats.
# Use these with format_compliance_expectations() or define your own.
FORMAT_PATTERNS = {
    "email": r"^[A-Za-z0-9._%+\\-]+@[A-Za-z0-9.\\-]+\\.[A-Za-z]{2,}$",
    "phone_us": r"^\\+?1?[\\-\\s.]?\\(?[2-9][0-9]{2}\\)?[\\-\\s.]?[0-9]{3}[\\-\\s.]?[0-9]{4}$",
    "phone_e164": r"^\\+[1-9][0-9]{1,14}$",
    "ssn_masked": r"^XXX-XX-[0-9]{4}$",
    "ssn_full": r"^[0-9]{3}-[0-9]{2}-[0-9]{4}$",
    "iso_date": r"^[0-9]{4}-[0-1][0-9]-[0-3][0-9]$",
    "iso_datetime": r"^[0-9]{4}-[0-1][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]",
    "uuid": r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
    "zip_us": r"^[0-9]{5}(-[0-9]{4})?$",
    "currency_iso": r"^[A-Z]{3}$",
    "ip_v4": r"^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\\.){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$",
}


def format_compliance_expectations(
    formats: dict[str, str],
    allow_null: bool = True,
    prefix: str = "format",
) -> dict[str, str]:
    """Return DLT expectations that enforce regex-based format compliance.

    Args:
        formats: Mapping of ``{column_name: regex_pattern}``.  You can
            reference keys from ``FORMAT_PATTERNS`` or provide raw regex strings.
            If a value matches a key in ``FORMAT_PATTERNS``, the corresponding
            pattern is used automatically.
        allow_null: When True (default), NULL values pass the check.  Set to
            False when the column is mandatory.
        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        format_compliance_expectations({
            "email": "email",              # uses FORMAT_PATTERNS["email"]
            "phone": "phone_us",           # uses FORMAT_PATTERNS["phone_us"]
            "tracking_code": "^TRK-[0-9]{10}$",  # custom pattern
        })
    """
    expectations: dict[str, str] = {}
    for col, pattern in formats.items():
        resolved_pattern = FORMAT_PATTERNS.get(pattern, pattern)
        null_guard = f"{col} IS NULL OR " if allow_null else ""
        expectations[f"{prefix}_{col}_valid"] = (
            f"{null_guard}{col} RLIKE '{resolved_pattern}'"
        )
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 7: Business Rule Validation
# MAGIC
# MAGIC Domain-specific rules that encode business logic — for example, that an order
# MAGIC total must equal the sum of its line items, or that a discount percentage cannot
# MAGIC exceed 100%.  These are expressed as free-form SQL predicates.

# COMMAND ----------


def business_rule_expectations(
    rules: dict[str, str],
    prefix: str = "business_rule",
) -> dict[str, str]:
    """Return DLT expectations for arbitrary business rules.

    This is the most flexible dimension — each rule is a free-form SQL boolean
    expression.  Use it for domain-specific invariants that do not fit neatly
    into the other 11 dimensions.

    Args:
        rules: Mapping of ``{descriptive_rule_name: sql_boolean_expression}``.
            The expression must evaluate to TRUE for valid rows.
        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        business_rule_expectations({
            "order_total_matches_lines": "order_total = line_item_subtotal + tax + shipping",
            "discount_within_bounds": "discount_pct >= 0 AND discount_pct <= 100",
            "end_date_after_start": "end_date >= start_date",
            "approved_amount_le_requested": "approved_amount <= requested_amount",
        })
    """
    expectations: dict[str, str] = {}
    for name, expr in rules.items():
        safe_name = name.replace(" ", "_").lower()
        expectations[f"{prefix}_{safe_name}"] = expr
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 8: Temporal Consistency
# MAGIC
# MAGIC Validates event ordering and temporal sanity — for example, no future dates
# MAGIC where the domain does not allow them, event sequences are properly ordered
# MAGIC (created_at <= updated_at), and timestamps are parseable.

# COMMAND ----------


def temporal_consistency_expectations(
    timestamp_columns: list[str],
    no_future: bool = True,
    future_tolerance: str = "5 MINUTES",
    ordered_pairs: Optional[list[tuple[str, str]]] = None,
    parseable_formats: Optional[dict[str, str]] = None,
    prefix: str = "temporal",
) -> dict[str, str]:
    """Return DLT expectations that enforce temporal consistency.

    Args:
        timestamp_columns: Columns to check for temporal validity.
        no_future: When True (default), reject records with timestamps in the
            future (beyond ``future_tolerance``).
        future_tolerance: Spark SQL interval for clock-skew tolerance when
            ``no_future`` is True (e.g. ``"5 MINUTES"``, ``"1 HOUR"``).
        ordered_pairs: List of ``(earlier_col, later_col)`` tuples that must
            satisfy ``earlier_col <= later_col``.  Example:
            ``[("created_at", "updated_at"), ("order_date", "ship_date")]``.
        parseable_formats: Dict of ``{column_name: spark_format_string}`` for
            columns that are still strings and need parsing validation.
            Example: ``{"event_ts": "yyyy-MM-dd'T'HH:mm:ssXXX"}``.
        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        temporal_consistency_expectations(
            timestamp_columns=["created_at", "updated_at"],
            ordered_pairs=[("created_at", "updated_at")],
            parseable_formats={"raw_event_ts": "yyyy-MM-dd'T'HH:mm:ssXXX"},
        )
    """
    expectations: dict[str, str] = {}

    if no_future:
        for col in timestamp_columns:
            expectations[f"{prefix}_{col}_not_future"] = (
                f"{col} IS NULL OR {col} <= CURRENT_TIMESTAMP() + INTERVAL {future_tolerance}"
            )

    if ordered_pairs:
        for earlier, later in ordered_pairs:
            expectations[f"{prefix}_{earlier}_before_{later}"] = (
                f"{earlier} IS NULL OR {later} IS NULL OR {earlier} <= {later}"
            )

    if parseable_formats:
        for col, fmt in parseable_formats.items():
            expectations[f"{prefix}_{col}_parseable"] = (
                f"{col} IS NULL OR TO_TIMESTAMP({col}, '{fmt}') IS NOT NULL"
            )

    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 9: Schema Conformance
# MAGIC
# MAGIC Validates that expected columns exist and are not null.  While DLT enforces
# MAGIC schema at table definition time, this dimension is useful for upstream data
# MAGIC arriving via Auto Loader where schema evolution may introduce unexpected nulls.

# COMMAND ----------


def schema_conformance_expectations(
    required_columns: list[str],
    typed_columns: Optional[dict[str, str]] = None,
    prefix: str = "schema",
) -> dict[str, str]:
    """Return DLT expectations that enforce schema conformance.

    Args:
        required_columns: Columns that must be present and non-null.
        typed_columns: Optional dict of ``{column_name: expected_type}`` where
            ``expected_type`` is a Spark SQL type string.  Generates a CAST-based
            check that detects type mismatches.

            Supported types: ``"INT"``, ``"BIGINT"``, ``"DOUBLE"``, ``"FLOAT"``,
            ``"DECIMAL"``, ``"TIMESTAMP"``, ``"DATE"``, ``"BOOLEAN"``.

        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        schema_conformance_expectations(
            required_columns=["order_id", "amount", "created_at"],
            typed_columns={
                "amount": "DOUBLE",
                "quantity": "INT",
                "created_at": "TIMESTAMP",
            },
        )
    """
    expectations: dict[str, str] = {}

    for col in required_columns:
        expectations[f"{prefix}_{col}_exists_not_null"] = f"{col} IS NOT NULL"

    if typed_columns:
        for col, expected_type in typed_columns.items():
            expectations[f"{prefix}_{col}_castable_to_{expected_type.lower()}"] = (
                f"{col} IS NULL OR CAST({col} AS {expected_type}) IS NOT NULL"
            )

    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 10: Volume Threshold
# MAGIC
# MAGIC Detects anomalous row counts — either empty loads (0 rows) or data explosions
# MAGIC (orders of magnitude more rows than expected).  Best applied at **Bronze** to
# MAGIC catch upstream issues early, and at **Gold** to validate aggregation output.
# MAGIC
# MAGIC **Note:** DLT expectations are row-level predicates, so volume checks cannot
# MAGIC directly count rows.  Instead, use a sentinel column approach: add a
# MAGIC `_batch_row_count` column via a window function, or use a materialized view
# MAGIC with an explicit count assertion.  The functions below return expressions
# MAGIC suitable for use in a Gold materialized view that includes a count column.

# COMMAND ----------


def volume_threshold_expectations(
    count_column: str = "row_count",
    min_rows: int = 1,
    max_rows: Optional[int] = None,
    prefix: str = "volume",
) -> dict[str, str]:
    """Return DLT expectations that enforce row count bounds.

    These are designed for Gold materialized views where a ``row_count`` column
    has been pre-computed (e.g. via ``COUNT(*).alias("row_count")``).

    Args:
        count_column: Name of the pre-computed count column.
        min_rows: Minimum expected row count (inclusive).  Default 1 (rejects
            empty results).
        max_rows: Maximum expected row count (inclusive).  None means no upper
            bound.
        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        volume_threshold_expectations(
            count_column="daily_order_count",
            min_rows=100,
            max_rows=1_000_000,
        )
    """
    expectations: dict[str, str] = {}
    expectations[f"{prefix}_{count_column}_above_minimum"] = (
        f"{count_column} >= {min_rows}"
    )
    if max_rows is not None:
        expectations[f"{prefix}_{count_column}_below_maximum"] = (
            f"{count_column} <= {max_rows}"
        )
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 11: Cross-Field Consistency
# MAGIC
# MAGIC Validates conditional field dependencies — if field A has a certain value, then
# MAGIC field B must satisfy a condition.  Common examples:
# MAGIC
# MAGIC - If `status = 'SHIPPED'` then `ship_date IS NOT NULL`
# MAGIC - If `payment_method = 'CREDIT_CARD'` then `card_last_four RLIKE '^[0-9]{4}$'`
# MAGIC - If `is_refund = TRUE` then `refund_amount > 0`

# COMMAND ----------


def cross_field_expectations(
    rules: list[dict[str, str]],
    prefix: str = "cross_field",
) -> dict[str, str]:
    """Return DLT expectations for conditional cross-field validation.

    Args:
        rules: List of rule dicts, each with:

            - ``name`` (str): Descriptive rule name.
            - ``when`` (str): SQL condition that activates the check.
            - ``then`` (str): SQL condition that must be true when ``when`` is true.

            The generated expression uses the pattern:
            ``NOT(when) OR (then)`` — which is logically equivalent to
            ``when IMPLIES then``.

        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        cross_field_expectations([
            {
                "name": "shipped_has_ship_date",
                "when": "status = 'SHIPPED'",
                "then": "ship_date IS NOT NULL",
            },
            {
                "name": "refund_has_amount",
                "when": "is_refund = TRUE",
                "then": "refund_amount > 0",
            },
            {
                "name": "credit_card_has_last_four",
                "when": "payment_method = 'CREDIT_CARD'",
                "then": "card_last_four RLIKE '^[0-9]{4}$'",
            },
        ])
    """
    expectations: dict[str, str] = {}
    for rule in rules:
        safe_name = rule["name"].replace(" ", "_").lower()
        expectations[f"{prefix}_{safe_name}"] = (
            f"NOT({rule['when']}) OR ({rule['then']})"
        )
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 12: Statistical Distribution
# MAGIC
# MAGIC Detects outliers using z-score analysis.  Because DLT expectations are row-level
# MAGIC and cannot compute aggregates, this dimension works in two modes:
# MAGIC
# MAGIC 1. **Pre-computed stats mode**: Supply known mean and stddev values (from a
# MAGIC    profiling run or historical baseline) and generate per-row z-score checks.
# MAGIC 2. **Window function mode**: Generate SQL that uses window functions to compute
# MAGIC    rolling stats inline.  This is more flexible but requires the pipeline to
# MAGIC    support window operations.

# COMMAND ----------


def statistical_distribution_expectations(
    columns: dict[str, dict],
    prefix: str = "stats",
) -> dict[str, str]:
    """Return DLT expectations for z-score-based outlier detection.

    Args:
        columns: Mapping of ``{column_name: stats_config}``.  Each config dict
            must contain:

            - ``mean`` (float): Known or baseline mean of the column.
            - ``stddev`` (float): Known or baseline standard deviation.
            - ``z_threshold`` (float, optional): Number of standard deviations
              beyond which a value is flagged as an outlier.  Default 3.0.
            - ``allow_null`` (bool, optional): If True (default), NULL values
              pass the check.

        prefix: Rule name prefix.

    Returns:
        Dict of ``{rule_name: sql_expression}``.

    Example::

        statistical_distribution_expectations({
            "order_amount": {"mean": 150.0, "stddev": 75.0, "z_threshold": 3.0},
            "quantity": {"mean": 5.0, "stddev": 3.0, "z_threshold": 4.0},
        })
        # => {
        #   "stats_order_amount_within_distribution":
        #       "order_amount IS NULL OR ABS(order_amount - 150.0) / 75.0 <= 3.0",
        #   "stats_quantity_within_distribution":
        #       "quantity IS NULL OR ABS(quantity - 5.0) / 3.0 <= 4.0",
        # }
    """
    expectations: dict[str, str] = {}
    for col, config in columns.items():
        mean = config["mean"]
        stddev = config["stddev"]
        z_threshold = config.get("z_threshold", 3.0)
        allow_null = config.get("allow_null", True)

        if stddev <= 0:
            raise ValueError(
                f"stddev for column '{col}' must be positive, got {stddev}"
            )

        null_guard = f"{col} IS NULL OR " if allow_null else ""
        expectations[f"{prefix}_{col}_within_distribution"] = (
            f"{null_guard}ABS({col} - {mean}) / {stddev} <= {z_threshold}"
        )
    return expectations


# COMMAND ----------

# MAGIC %md
# MAGIC ## Convenience: Combine All Dimensions
# MAGIC
# MAGIC Use `build_expectations()` to combine multiple dimensions into a single dict
# MAGIC for a given medallion layer.

# COMMAND ----------


def build_expectations(**dimension_dicts: dict[str, str]) -> dict[str, str]:
    """Merge multiple dimension expectation dicts into a single dict.

    Args:
        **dimension_dicts: Keyword arguments where each value is a dict returned
            by one of the 12 dimension functions.

    Returns:
        A flat dict of all expectations, suitable for ``@dlt.expect_all``.

    Raises:
        ValueError: If duplicate rule names are detected across dimensions.

    Example::

        all_rules = build_expectations(
            completeness=completeness_expectations(["order_id", "amount"]),
            uniqueness=uniqueness_expectations(["order_id"]),
            ranges=value_range_expectations({"amount": {"min": 0, "max": 1e6}}),
        )

        @dlt.table(name="silver_orders")
        @dlt.expect_all_or_drop(all_rules)
        def silver_orders():
            ...
    """
    combined: dict[str, str] = {}
    for dimension_name, rules in dimension_dicts.items():
        for rule_name, expr in rules.items():
            if rule_name in combined:
                raise ValueError(
                    f"Duplicate rule name '{rule_name}' when merging dimension "
                    f"'{dimension_name}'. Use distinct prefixes to avoid collisions."
                )
            combined[rule_name] = expr
    return combined


# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick-Start: Pre-Built Layer Templates
# MAGIC
# MAGIC These functions return a sensible default set of expectations for each medallion
# MAGIC layer.  Override parameters to customise for your domain.

# COMMAND ----------


def bronze_template(
    primary_key: str,
    required_columns: list[str],
    timestamp_column: str,
    freshness_sla: str = "4 HOURS",
    min_historical_date: str = "2020-01-01",
) -> dict[str, str]:
    """Return a default Bronze expectation set suitable for raw ingestion.

    Combines dimensions 1 (completeness), 4 (freshness), and 9 (schema) — the
    three most critical checks at the ingestion layer.

    Args:
        primary_key: Primary key column name.
        required_columns: Additional required columns (non-null checks).
        timestamp_column: Event timestamp column for freshness SLA.
        freshness_sla: Maximum acceptable data age as a Spark SQL interval.
        min_historical_date: Reject records older than this date.

    Returns:
        Dict of expectations for ``@dlt.expect_all``.
    """
    all_required = [primary_key] + [c for c in required_columns if c != primary_key]
    return build_expectations(
        completeness=completeness_expectations(all_required),
        uniqueness=uniqueness_expectations([primary_key]),
        freshness=freshness_sla_expectations(
            timestamp_column=timestamp_column,
            max_delay=freshness_sla,
            min_historical_date=min_historical_date,
        ),
        schema=schema_conformance_expectations(
            required_columns=all_required,
        ),
    )


def silver_template(
    primary_key: str,
    timestamp_column: str,
    value_ranges: Optional[dict[str, dict]] = None,
    format_checks: Optional[dict[str, str]] = None,
    business_rules: Optional[dict[str, str]] = None,
    ordered_timestamp_pairs: Optional[list[tuple[str, str]]] = None,
    cross_field_rules: Optional[list[dict[str, str]]] = None,
    foreign_keys: Optional[dict[str, str]] = None,
) -> dict[str, str]:
    """Return a default Silver expectation set for validated/conformed data.

    Combines dimensions 2, 3, 5, 6, 7, 8, 11 — the business-rule and
    data-contract checks appropriate for the Silver layer.

    Args:
        primary_key: Primary key column for uniqueness check.
        timestamp_column: Event timestamp for temporal checks.
        value_ranges: Passed to ``value_range_expectations``.
        format_checks: Passed to ``format_compliance_expectations``.
        business_rules: Passed to ``business_rule_expectations``.
        ordered_timestamp_pairs: Passed to ``temporal_consistency_expectations``.
        cross_field_rules: Passed to ``cross_field_expectations``.
        foreign_keys: Passed to ``referential_integrity_expectations``.

    Returns:
        Dict of expectations for ``@dlt.expect_all_or_drop``.
    """
    dimensions: dict[str, dict[str, str]] = {
        "uniqueness": uniqueness_expectations([primary_key]),
        "temporal": temporal_consistency_expectations(
            timestamp_columns=[timestamp_column],
            no_future=True,
            ordered_pairs=ordered_timestamp_pairs,
        ),
    }
    if value_ranges:
        dimensions["ranges"] = value_range_expectations(value_ranges)
    if format_checks:
        dimensions["format"] = format_compliance_expectations(format_checks)
    if business_rules:
        dimensions["business"] = business_rule_expectations(business_rules)
    if cross_field_rules:
        dimensions["cross_field"] = cross_field_expectations(cross_field_rules)
    if foreign_keys:
        dimensions["ref_integrity"] = referential_integrity_expectations(foreign_keys)
    return build_expectations(**dimensions)


def gold_template(
    aggregation_keys: list[str],
    count_column: str = "row_count",
    min_rows: int = 1,
    max_rows: Optional[int] = None,
    value_ranges: Optional[dict[str, dict]] = None,
    statistical_checks: Optional[dict[str, dict]] = None,
) -> dict[str, str]:
    """Return a default Gold expectation set for aggregated outputs.

    Combines dimensions 5, 9, 10, 12 — the checks appropriate for Gold-layer
    materialized views that feed dashboards and ML features.

    Args:
        aggregation_keys: Group-by columns that must be non-null.
        count_column: Pre-computed row count column name.
        min_rows: Minimum rows per group.
        max_rows: Maximum rows per group (None for no limit).
        value_ranges: Passed to ``value_range_expectations``.
        statistical_checks: Passed to ``statistical_distribution_expectations``.

    Returns:
        Dict of expectations for ``@dlt.expect_all_or_fail``.
    """
    dimensions: dict[str, dict[str, str]] = {
        "schema": schema_conformance_expectations(
            required_columns=aggregation_keys,
        ),
        "volume": volume_threshold_expectations(
            count_column=count_column,
            min_rows=min_rows,
            max_rows=max_rows,
        ),
    }
    if value_ranges:
        dimensions["ranges"] = value_range_expectations(value_ranges)
    if statistical_checks:
        dimensions["stats"] = statistical_distribution_expectations(statistical_checks)
    return build_expectations(**dimensions)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Example: Full Pipeline Wiring
# MAGIC
# MAGIC ```python
# MAGIC import dlt
# MAGIC from data_quality.expectations.pipeline_expectations import (
# MAGIC     bronze_template,
# MAGIC     silver_template,
# MAGIC     gold_template,
# MAGIC )
# MAGIC
# MAGIC # ── Bronze ──────────────────────────────────────────────────
# MAGIC BRONZE_RULES = bronze_template(
# MAGIC     primary_key="order_id",
# MAGIC     required_columns=["customer_id", "order_date", "amount"],
# MAGIC     timestamp_column="event_timestamp",
# MAGIC     freshness_sla="2 HOURS",
# MAGIC )
# MAGIC
# MAGIC @dlt.table(name="bronze_orders")
# MAGIC @dlt.expect_all(BRONZE_RULES)
# MAGIC def bronze_orders():
# MAGIC     return (
# MAGIC         spark.readStream.format("cloudFiles")
# MAGIC         .option("cloudFiles.format", "json")
# MAGIC         .load("/Volumes/main/sales/raw/orders")
# MAGIC     )
# MAGIC
# MAGIC # ── Silver ──────────────────────────────────────────────────
# MAGIC SILVER_RULES = silver_template(
# MAGIC     primary_key="order_id",
# MAGIC     timestamp_column="order_date",
# MAGIC     value_ranges={
# MAGIC         "amount": {"min": 0.01, "max": 500_000},
# MAGIC         "quantity": {"min": 1, "max": 10_000},
# MAGIC     },
# MAGIC     format_checks={"email": "email"},
# MAGIC     business_rules={
# MAGIC         "total_matches_lines": "total_amount = subtotal + tax + shipping",
# MAGIC     },
# MAGIC     cross_field_rules=[
# MAGIC         {"name": "shipped_needs_date", "when": "status = 'SHIPPED'", "then": "ship_date IS NOT NULL"},
# MAGIC     ],
# MAGIC     foreign_keys={
# MAGIC         "customer_id": "customer_id IN (SELECT id FROM main.core.customers)",
# MAGIC     },
# MAGIC )
# MAGIC
# MAGIC @dlt.table(name="silver_orders")
# MAGIC @dlt.expect_all_or_drop(SILVER_RULES)
# MAGIC def silver_orders():
# MAGIC     return dlt.read_stream("bronze_orders")
# MAGIC
# MAGIC # ── Gold ────────────────────────────────────────────────────
# MAGIC GOLD_RULES = gold_template(
# MAGIC     aggregation_keys=["customer_id", "order_date"],
# MAGIC     count_column="order_count",
# MAGIC     min_rows=1,
# MAGIC     value_ranges={
# MAGIC         "total_revenue": {"min": 0, "max": 10_000_000},
# MAGIC     },
# MAGIC     statistical_checks={
# MAGIC         "avg_order_value": {"mean": 150.0, "stddev": 75.0, "z_threshold": 3.0},
# MAGIC     },
# MAGIC )
# MAGIC
# MAGIC @dlt.table(name="gold_daily_orders")
# MAGIC @dlt.expect_all_or_fail(GOLD_RULES)
# MAGIC def gold_daily_orders():
# MAGIC     return (
# MAGIC         dlt.read("silver_orders")
# MAGIC         .groupBy("customer_id", "order_date")
# MAGIC         .agg(
# MAGIC             F.count("*").alias("order_count"),
# MAGIC             F.sum("amount").alias("total_revenue"),
# MAGIC             F.avg("amount").alias("avg_order_value"),
# MAGIC         )
# MAGIC     )
# MAGIC ```
