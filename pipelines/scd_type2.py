# Databricks notebook source

# MAGIC %md
# MAGIC # SCD Type 2 Pipeline — Slowly Changing Dimensions
# MAGIC
# MAGIC **Pattern**: Slowly Changing Dimension Type 2 using APPLY CHANGES INTO with
# MAGIC Lakeflow Spark Declarative Pipelines.
# MAGIC
# MAGIC This pipeline tracks historical changes to a customer dimension table. When a
# MAGIC customer's address, status, or other attributes change, the pipeline:
# MAGIC
# MAGIC 1. Closes the current record by setting `__END_AT` (mapped to `effective_to`)
# MAGIC 2. Inserts a new record with the updated values
# MAGIC 3. Marks only the latest record as current via `__IS_CURRENT`
# MAGIC
# MAGIC CDC events are sequenced by `updated_at` timestamp to ensure correct ordering
# MAGIC even when events arrive out of order.
# MAGIC
# MAGIC ## Usage
# MAGIC Feed CDC events (from Debezium, Fivetran, or custom CDC) into the staging table.
# MAGIC The pipeline handles insert, update, and soft-delete operations automatically.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

# CUSTOMIZE: Set default values for your environment
dbutils.widgets.text("catalog", "main", "Target Catalog")
dbutils.widgets.text("schema", "dimensions", "Target Schema")
dbutils.widgets.text(
    "cdc_source_path",
    "/Volumes/main/raw/landing/customer_cdc",
    "CDC Source Path",
)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
cdc_source_path = dbutils.widgets.get("cdc_source_path")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 1 — Ingest Raw CDC Events
# MAGIC
# MAGIC Read CDC events from the landing zone. Each event carries an operation type
# MAGIC (`INSERT`, `UPDATE`, `DELETE`) and a sequence timestamp.

# COMMAND ----------

# CUSTOMIZE: Adjust schema to match your CDC source format
CDC_EVENT_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address_line1", StringType(), True),
        StructField("address_line2", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("postal_code", StringType(), True),
        StructField("country", StringType(), True),
        StructField("customer_status", StringType(), True),
        StructField("tier", StringType(), True),
        StructField("updated_at", TimestampType(), False),
        StructField("operation", StringType(), False),
    ]
)

STAGING_EXPECTATIONS = {
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_operation": "operation IN ('INSERT', 'UPDATE', 'DELETE')",
    "valid_sequence_ts": "updated_at IS NOT NULL",
}


@dlt.table(
    name="customer_cdc_staged",
    comment="Staged CDC events for the customer dimension, ingested from landing zone.",
    table_properties={"quality": "bronze"},
)
@dlt.expect_all(STAGING_EXPECTATIONS)
def customer_cdc_staged():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(CDC_EVENT_SCHEMA)
        .load(cdc_source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 2 — SCD Type 2 Target Table
# MAGIC
# MAGIC Create the target dimension table that will hold the full history of customer
# MAGIC records. The APPLY CHANGES INTO operator manages `__START_AT`, `__END_AT`,
# MAGIC and `__IS_CURRENT` columns automatically.

# COMMAND ----------

dlt.create_streaming_table(
    name="dim_customer",
    comment=(
        "SCD Type 2 customer dimension. Tracks full history of customer attribute "
        "changes with effective date ranges and a current-record flag."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 3 — Apply Changes (SCD Type 2 Merge)
# MAGIC
# MAGIC The `apply_changes` call configures the CDC merge logic:
# MAGIC - **keys**: Business key for matching (customer_id)
# MAGIC - **sequence_by**: Ordering column to resolve out-of-order events
# MAGIC - **stored_as_scd_type**: 2 enables full history tracking
# MAGIC - **except_column_list**: Columns to exclude from the target

# COMMAND ----------

# CUSTOMIZE: Adjust keys, sequence_by, and column lists for your dimension
dlt.apply_changes(
    target="dim_customer",
    source="customer_cdc_staged",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "_ingested_at", "_source_file"],
    stored_as_scd_type=2,
    track_history_except_column_list=["updated_at"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 4 — SCD Integrity Validation View
# MAGIC
# MAGIC A gold-layer view that validates SCD2 invariants. Use this for monitoring
# MAGIC and alerting on data quality issues in the dimension table.

# COMMAND ----------

SCD_INTEGRITY_EXPECTATIONS = {
    "no_overlapping_ranges": "overlapping_count = 0",
    "exactly_one_current_per_key": "multi_current_count = 0",
    "end_after_start": "invalid_range_count = 0",
}


@dlt.table(
    name="dim_customer_integrity",
    comment="SCD Type 2 integrity checks: validates no overlapping ranges, exactly one current record per key.",
    table_properties={"quality": "gold"},
)
@dlt.expect_all_or_fail(SCD_INTEGRITY_EXPECTATIONS)
def dim_customer_integrity():
    dim = dlt.read("dim_customer")

    # Check for multiple current records per customer
    multi_current = (
        dim.filter(F.col("__IS_CURRENT") == True)  # noqa: E712
        .groupBy("customer_id")
        .agg(F.count("*").alias("current_count"))
        .filter(F.col("current_count") > 1)
        .agg(F.count("*").alias("multi_current_count"))
    )

    # Check for overlapping date ranges within the same customer_id.
    # Self-join on customer_id where one record's range overlaps another's.
    a = dim.alias("a")
    b = dim.alias("b")
    overlapping = (
        a.join(b, (F.col("a.customer_id") == F.col("b.customer_id")) & (F.col("a.__START_AT") < F.col("b.__START_AT")))
        .filter(
            (F.col("a.__END_AT").isNull()) | (F.col("a.__END_AT") > F.col("b.__START_AT"))
        )
        # Exclude the expected overlap where a's end equals b's start (normal SCD2 boundary)
        .filter(F.col("a.__END_AT") != F.col("b.__START_AT"))
        .agg(F.count("*").alias("overlapping_count"))
    )

    # Check for records where end < start
    invalid_range = (
        dim.filter(
            F.col("__END_AT").isNotNull() & (F.col("__END_AT") < F.col("__START_AT"))
        )
        .agg(F.count("*").alias("invalid_range_count"))
    )

    return multi_current.crossJoin(overlapping).crossJoin(invalid_range)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 5 — Current Customer Snapshot (Gold)
# MAGIC
# MAGIC A convenience view exposing only the current version of each customer record.

# COMMAND ----------

CURRENT_EXPECTATIONS = {
    "has_customer_id": "customer_id IS NOT NULL",
    "is_current_true": "__IS_CURRENT = true",
}


@dlt.table(
    name="gold_current_customers",
    comment="Current snapshot of the customer dimension (is_current = true only).",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all_or_fail(CURRENT_EXPECTATIONS)
def gold_current_customers():
    return dlt.read("dim_customer").filter(F.col("__IS_CURRENT") == True)  # noqa: E712


# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Summary
# MAGIC
# MAGIC | Stage  | Table                    | Purpose                                     |
# MAGIC |--------|--------------------------|---------------------------------------------|
# MAGIC | Bronze | customer_cdc_staged      | Raw CDC events from landing zone             |
# MAGIC | Silver | dim_customer             | SCD Type 2 dimension with full history       |
# MAGIC | Gold   | dim_customer_integrity   | SCD invariant validation                     |
# MAGIC | Gold   | gold_current_customers   | Current-record-only snapshot                 |
