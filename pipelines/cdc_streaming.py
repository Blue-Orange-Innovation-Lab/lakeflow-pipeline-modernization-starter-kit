# Databricks notebook source

# MAGIC %md
# MAGIC # CDC Streaming Pipeline — Continuous Change Data Capture
# MAGIC
# MAGIC **Pattern**: Streaming CDC pipeline using Auto Loader and APPLY CHANGES with
# MAGIC Lakeflow Spark Declarative Pipelines.
# MAGIC
# MAGIC This pipeline demonstrates continuous processing of CDC events from an upstream
# MAGIC source (database change log, Auto Loader, or message bus). It handles:
# MAGIC
# MAGIC - INSERT, UPDATE, and DELETE operations via merge semantics
# MAGIC - Out-of-order event handling with sequence-based ordering
# MAGIC - Watermark-based deduplication for at-least-once delivery sources
# MAGIC - Streaming quality expectations for event ordering and completeness
# MAGIC
# MAGIC ## Usage
# MAGIC Point the `cdc_source_path` parameter at a directory receiving CDC events
# MAGIC (JSON/Avro from Debezium, Fivetran, or a custom CDC producer). The pipeline
# MAGIC runs continuously and merges changes into a target Delta table.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType,
    TimestampType,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

# CUSTOMIZE: Set default values for your environment
dbutils.widgets.text("catalog", "main", "Target Catalog")
dbutils.widgets.text("schema", "orders", "Target Schema")
dbutils.widgets.text(
    "cdc_source_path",
    "/Volumes/main/raw/landing/orders_cdc",
    "CDC Event Source Path",
)
dbutils.widgets.text("cdc_format", "json", "CDC File Format (json, avro)")
dbutils.widgets.text("watermark_delay", "10 minutes", "Watermark Threshold")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
cdc_source_path = dbutils.widgets.get("cdc_source_path")
cdc_format = dbutils.widgets.get("cdc_format")
watermark_delay = dbutils.widgets.get("watermark_delay")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 1 — Ingest Raw CDC Stream
# MAGIC
# MAGIC Use Auto Loader (cloudFiles) to continuously ingest CDC events as they land.
# MAGIC Watermark-based deduplication handles duplicates from at-least-once producers.

# COMMAND ----------

# CUSTOMIZE: Adjust schema to match your CDC source (Debezium, Fivetran, custom)
CDC_ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("order_status", StringType(), True),
        StructField("shipping_address", StringType(), True),
        StructField("region", StringType(), True),
        StructField("event_timestamp", TimestampType(), False),
        StructField("sequence_number", LongType(), False),
        StructField("operation", StringType(), False),
        # CUSTOMIZE: Add fields from your CDC envelope (e.g., source_table, txn_id)
    ]
)

RAW_CDC_EXPECTATIONS = {
    "has_order_id": "order_id IS NOT NULL",
    "has_event_timestamp": "event_timestamp IS NOT NULL",
    "has_sequence_number": "sequence_number IS NOT NULL",
    "valid_operation": "operation IN ('INSERT', 'UPDATE', 'DELETE')",
}


@dlt.table(
    name="orders_cdc_raw",
    comment="Raw CDC events for orders, ingested continuously via Auto Loader.",
    table_properties={"quality": "bronze"},
)
@dlt.expect_all(RAW_CDC_EXPECTATIONS)
def orders_cdc_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", cdc_format)
        .option("cloudFiles.inferColumnTypes", "false")
        .schema(CDC_ORDER_SCHEMA)
        .load(cdc_source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 2 — Deduplicated CDC Stream
# MAGIC
# MAGIC Apply watermark-based deduplication to remove duplicate events that may arrive
# MAGIC from at-least-once delivery sources. The watermark threshold controls how long
# MAGIC the engine retains state for dedup lookups.

# COMMAND ----------

DEDUP_EXPECTATIONS = {
    "valid_quantity": "quantity > 0",
    "valid_total": "total_amount >= 0",
    "valid_order_status": (
        "order_status IN ('placed', 'confirmed', 'shipped', 'delivered', 'cancelled', 'returned')"
    ),
}


@dlt.table(
    name="orders_cdc_deduplicated",
    comment="Deduplicated CDC events with watermark-based duplicate removal.",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(DEDUP_EXPECTATIONS)
def orders_cdc_deduplicated():
    raw_stream = dlt.read_stream("orders_cdc_raw")

    # Watermark-based deduplication: drop duplicates within the watermark window
    # CUSTOMIZE: Adjust watermark delay based on your source's delivery guarantees
    deduplicated = (
        raw_stream.withWatermark("event_timestamp", watermark_delay)
        .dropDuplicates(["order_id", "sequence_number"])
    )

    return deduplicated.select(
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_amount",
        "order_status",
        "shipping_address",
        "region",
        "event_timestamp",
        "sequence_number",
        "operation",
        "_ingested_at",
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 3 — Merged Orders Table (Target)
# MAGIC
# MAGIC The final target table receiving merged CDC changes. APPLY CHANGES handles
# MAGIC insert/update/delete merge semantics using `sequence_number` for ordering.

# COMMAND ----------

dlt.create_streaming_table(
    name="orders_current",
    comment=(
        "Current state of orders, continuously updated via CDC merge. "
        "Deletes are applied as soft-deletes when operation = 'DELETE'."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)

# COMMAND ----------

# CUSTOMIZE: Adjust keys, sequence_by, and delete condition for your domain
dlt.apply_changes(
    target="orders_current",
    source="orders_cdc_deduplicated",
    keys=["order_id"],
    sequence_by=F.col("sequence_number"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_number", "_ingested_at"],
    stored_as_scd_type=1,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 4 — Streaming Quality Monitoring
# MAGIC
# MAGIC Track CDC event ordering and pipeline latency for operational monitoring.
# MAGIC This table powers dashboards and alerts for streaming health.

# COMMAND ----------

LATENCY_EXPECTATIONS = {
    "latency_under_sla": "max_latency_seconds < 300",
    "has_events": "event_count > 0",
}


@dlt.table(
    name="orders_cdc_quality_metrics",
    comment="Streaming quality metrics: event counts, latency, and ordering health.",
    table_properties={"quality": "gold"},
)
@dlt.expect_all(LATENCY_EXPECTATIONS)
def orders_cdc_quality_metrics():
    raw = dlt.read("orders_cdc_raw")

    return raw.groupBy(
        F.window("event_timestamp", "5 minutes").alias("event_window"),
        "operation",
    ).agg(
        F.count("*").alias("event_count"),
        F.max(
            F.unix_timestamp("_ingested_at") - F.unix_timestamp("event_timestamp")
        ).alias("max_latency_seconds"),
        F.avg(
            F.unix_timestamp("_ingested_at") - F.unix_timestamp("event_timestamp")
        ).alias("avg_latency_seconds"),
        F.min("sequence_number").alias("min_sequence"),
        F.max("sequence_number").alias("max_sequence"),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Summary
# MAGIC
# MAGIC | Stage  | Table                        | Processing Mode | Purpose                        |
# MAGIC |--------|------------------------------|-----------------|--------------------------------|
# MAGIC | Bronze | orders_cdc_raw               | Streaming       | Raw CDC ingestion              |
# MAGIC | Silver | orders_cdc_deduplicated      | Streaming       | Watermark-based deduplication  |
# MAGIC | Silver | orders_current               | Streaming       | Merged current state           |
# MAGIC | Gold   | orders_cdc_quality_metrics   | Batch (read)    | Latency and quality monitoring |
