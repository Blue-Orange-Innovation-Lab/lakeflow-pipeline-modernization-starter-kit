# Databricks notebook source

# MAGIC %md
# MAGIC # Streaming Zerobus Ingest Pipeline
# MAGIC
# MAGIC **Pattern**: Streaming tables with Databricks Zerobus ingest for near-real-time
# MAGIC event processing using Lakeflow Spark Declarative Pipelines.
# MAGIC
# MAGIC This pipeline demonstrates:
# MAGIC
# MAGIC - Configuring Zerobus as a streaming source (GA patterns only)
# MAGIC - Creating streaming tables with auto-compaction
# MAGIC - Event-time windowed aggregations with watermarks
# MAGIC - Quality expectations for streaming latency SLAs and event completeness
# MAGIC
# MAGIC **Note**: The Kafka-compatible API for Zerobus is Beta. This pipeline uses only
# MAGIC GA (Generally Available) Zerobus patterns via the native Databricks connector.
# MAGIC
# MAGIC ## Usage
# MAGIC Configure a Zerobus topic in your Databricks workspace, then set the widget
# MAGIC parameters to point at your topic and configure processing windows.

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
dbutils.widgets.text("schema", "events", "Target Schema")
dbutils.widgets.text("zerobus_topic", "clickstream-events", "Zerobus Topic Name")
dbutils.widgets.text(
    "zerobus_endpoint",
    "",
    "Zerobus Endpoint (leave blank for workspace default)",
)
dbutils.widgets.text("watermark_delay", "5 minutes", "Watermark Delay Threshold")
dbutils.widgets.text("window_duration", "10 minutes", "Aggregation Window Duration")
dbutils.widgets.text("latency_sla_seconds", "120", "Max Acceptable Latency (seconds)")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
zerobus_topic = dbutils.widgets.get("zerobus_topic")
zerobus_endpoint = dbutils.widgets.get("zerobus_endpoint")
watermark_delay = dbutils.widgets.get("watermark_delay")
window_duration = dbutils.widgets.get("window_duration")
latency_sla_seconds = int(dbutils.widgets.get("latency_sla_seconds"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 1 — Zerobus Raw Ingest
# MAGIC
# MAGIC Ingest events from a Zerobus topic using the native Databricks streaming
# MAGIC connector. Events arrive as structured JSON payloads.

# COMMAND ----------

# CUSTOMIZE: Adjust the event schema to match your Zerobus topic payload
EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), False),
        StructField("page_url", StringType(), True),
        StructField("referrer_url", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("browser", StringType(), True),
        StructField("os", StringType(), True),
        StructField("country", StringType(), True),
        StructField("region", StringType(), True),
        StructField("event_properties", StringType(), True),
        StructField("event_timestamp", TimestampType(), False),
    ]
)

RAW_EXPECTATIONS = {
    "has_event_id": "event_id IS NOT NULL",
    "has_event_type": "event_type IS NOT NULL",
    "has_event_timestamp": "event_timestamp IS NOT NULL",
}


@dlt.table(
    name="zerobus_events_raw",
    comment="Raw events ingested from Zerobus topic with minimal transformation.",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.autoCompact": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect_all(RAW_EXPECTATIONS)
def zerobus_events_raw():
    # CUSTOMIZE: Configure the Zerobus reader for your topic.
    # The native Databricks connector reads from Zerobus topics directly.
    reader = (
        spark.readStream.format("databricks")
        .option("host", zerobus_endpoint if zerobus_endpoint else spark.conf.get("spark.databricks.workspaceUrl"))
        .option("subscriptionId", zerobus_topic)
    )

    raw = reader.load()

    # Parse the Zerobus payload (value column contains the event JSON)
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
        F.col("timestamp").alias("_zerobus_timestamp"),
    ).select(
        "event.*",
        "_zerobus_timestamp",
    )

    return parsed.withColumn("_ingested_at", F.current_timestamp())


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 2 — Cleaned and Enriched Events
# MAGIC
# MAGIC Apply data quality rules, normalize fields, and deduplicate within the
# MAGIC watermark window.

# COMMAND ----------

CLEAN_EXPECTATIONS = {
    "valid_event_type": (
        "event_type IN ('page_view', 'click', 'form_submit', 'search', "
        "'add_to_cart', 'purchase', 'scroll', 'video_play', 'share')"
    ),
    "valid_device_type": "device_type IN ('desktop', 'mobile', 'tablet', 'other') OR device_type IS NULL",
    "event_not_in_future": "event_timestamp <= _ingested_at",
}


@dlt.table(
    name="events_cleaned",
    comment="Cleaned, validated, and deduplicated clickstream events.",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.autoCompact": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect_all_or_drop(CLEAN_EXPECTATIONS)
def events_cleaned():
    raw = dlt.read_stream("zerobus_events_raw")

    # Watermark-based dedup to handle at-least-once delivery
    # CUSTOMIZE: Adjust watermark delay for your latency vs. completeness tradeoff
    cleaned = (
        raw.withWatermark("event_timestamp", watermark_delay)
        .dropDuplicates(["event_id"])
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("device_type", F.lower(F.trim(F.col("device_type"))))
        .withColumn("country", F.upper(F.trim(F.col("country"))))
        .withColumn(
            "event_hour", F.date_trunc("hour", "event_timestamp")
        )
    )

    return cleaned


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 3 — Windowed Event Aggregations
# MAGIC
# MAGIC Near-real-time aggregations using event-time tumbling windows. These power
# MAGIC live dashboards and operational monitoring.

# COMMAND ----------

@dlt.table(
    name="events_windowed_counts",
    comment="Event counts aggregated by tumbling windows for real-time dashboards.",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
def events_windowed_counts():
    events = dlt.read_stream("events_cleaned")

    return (
        events.withWatermark("event_timestamp", watermark_delay)
        .groupBy(
            F.window("event_timestamp", window_duration).alias("event_window"),
            "event_type",
            "device_type",
            "country",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.countDistinct("session_id").alias("unique_sessions"),
        )
    )


# COMMAND ----------

@dlt.table(
    name="events_windowed_sessions",
    comment="Session-level aggregations within event-time windows.",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
def events_windowed_sessions():
    events = dlt.read_stream("events_cleaned")

    return (
        events.withWatermark("event_timestamp", watermark_delay)
        .groupBy(
            F.window("event_timestamp", window_duration).alias("event_window"),
            "session_id",
            "user_id",
            "device_type",
            "country",
        )
        .agg(
            F.count("*").alias("events_in_session"),
            F.min("event_timestamp").alias("session_start"),
            F.max("event_timestamp").alias("session_end"),
            F.collect_set("event_type").alias("event_types_seen"),
            F.countDistinct("page_url").alias("unique_pages"),
        )
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 4 — Streaming Quality Monitoring
# MAGIC
# MAGIC Track streaming health metrics: ingestion latency, event completeness, and
# MAGIC throughput. Alerts can be configured on these metrics via Databricks SQL Alerts.

# COMMAND ----------

LATENCY_SLA_EXPECTATIONS = {
    "latency_within_sla": f"max_latency_seconds < {latency_sla_seconds}",
    "has_events_in_window": "event_count > 0",
}


@dlt.table(
    name="streaming_quality_metrics",
    comment="Streaming pipeline health: latency, throughput, and completeness metrics.",
    table_properties={"quality": "gold"},
)
@dlt.expect_all(LATENCY_SLA_EXPECTATIONS)
def streaming_quality_metrics():
    raw = dlt.read_stream("zerobus_events_raw")

    return (
        raw.withWatermark("event_timestamp", watermark_delay)
        .groupBy(F.window("event_timestamp", "5 minutes").alias("monitoring_window"))
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("event_id").alias("unique_events"),
            # Latency = time between event creation and Zerobus delivery
            F.max(
                F.unix_timestamp("_zerobus_timestamp")
                - F.unix_timestamp("event_timestamp")
            ).alias("max_latency_seconds"),
            F.avg(
                F.unix_timestamp("_zerobus_timestamp")
                - F.unix_timestamp("event_timestamp")
            ).alias("avg_latency_seconds"),
            F.min("event_timestamp").alias("earliest_event"),
            F.max("event_timestamp").alias("latest_event"),
            # Completeness: ratio of unique events to total (detects duplicates)
            (
                F.countDistinct("event_id").cast("double")
                / F.count("*").cast("double")
            ).alias("dedup_ratio"),
        )
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Summary
# MAGIC
# MAGIC | Stage  | Table                       | Processing Mode | Purpose                              |
# MAGIC |--------|-----------------------------|-----------------|--------------------------------------|
# MAGIC | Bronze | zerobus_events_raw          | Streaming       | Raw ingest from Zerobus topic        |
# MAGIC | Silver | events_cleaned              | Streaming       | Cleaned, validated, deduplicated     |
# MAGIC | Gold   | events_windowed_counts      | Streaming       | Tumbling window event counts         |
# MAGIC | Gold   | events_windowed_sessions    | Streaming       | Session-level window aggregations    |
# MAGIC | Gold   | streaming_quality_metrics   | Streaming       | Latency and completeness monitoring  |
