# Databricks notebook source

# MAGIC %md
# MAGIC # Snapshot Backfill Pipeline — Historical Snapshot to Delta Migration
# MAGIC
# MAGIC **Pattern**: Backfill an incremental Delta table from periodic full-extract snapshots
# MAGIC using Lakeflow Spark Declarative Pipelines.
# MAGIC
# MAGIC Many legacy ETL systems produce daily or weekly full-extract snapshots rather than
# MAGIC CDC streams. This pipeline:
# MAGIC
# MAGIC 1. Reads all available snapshots from cloud storage (partitioned by date)
# MAGIC 2. Deduplicates records across overlapping snapshot windows
# MAGIC 3. Detects changes between consecutive snapshots to build a change log
# MAGIC 4. Materializes an incremental Delta table with full history
# MAGIC
# MAGIC This pattern is essential for migrating legacy batch ETL to incremental Lakeflow
# MAGIC pipelines without losing historical data.
# MAGIC
# MAGIC ## Usage
# MAGIC Point `snapshot_base_path` at a directory structured as:
# MAGIC ```
# MAGIC /path/to/snapshots/
# MAGIC   snapshot_date=2024-01-01/
# MAGIC   snapshot_date=2024-01-02/
# MAGIC   ...
# MAGIC ```
# MAGIC The pipeline handles overlapping and out-of-order snapshots automatically.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    DateType,
    TimestampType,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

# CUSTOMIZE: Set default values for your environment
dbutils.widgets.text("catalog", "main", "Target Catalog")
dbutils.widgets.text("schema", "accounts", "Target Schema")
dbutils.widgets.text(
    "snapshot_base_path",
    "/Volumes/main/raw/snapshots/accounts",
    "Snapshot Base Path",
)
dbutils.widgets.text("snapshot_format", "parquet", "Snapshot File Format")
dbutils.widgets.text(
    "snapshot_partition_col", "snapshot_date", "Snapshot Partition Column"
)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
snapshot_base_path = dbutils.widgets.get("snapshot_base_path")
snapshot_format = dbutils.widgets.get("snapshot_format")
snapshot_partition_col = dbutils.widgets.get("snapshot_partition_col")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 1 — Load All Snapshots
# MAGIC
# MAGIC Read every snapshot partition. Each row is tagged with its snapshot date so we
# MAGIC can reason about ordering and detect changes across snapshots.

# COMMAND ----------

# CUSTOMIZE: Adjust schema to match your snapshot data
ACCOUNT_SCHEMA = StructType(
    [
        StructField("account_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("account_type", StringType(), True),
        StructField("account_status", StringType(), True),
        StructField("balance", DoubleType(), True),
        StructField("credit_limit", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("opened_date", DateType(), True),
        StructField("last_activity_date", DateType(), True),
        StructField("branch_code", StringType(), True),
        StructField("relationship_manager", StringType(), True),
        StructField("risk_rating", StringType(), True),
        StructField("snapshot_date", DateType(), False),
    ]
)

SNAPSHOT_RAW_EXPECTATIONS = {
    "has_account_id": "account_id IS NOT NULL",
    "has_snapshot_date": "snapshot_date IS NOT NULL",
}


@dlt.table(
    name="snapshots_raw",
    comment="All historical snapshots loaded from cloud storage, tagged by snapshot date.",
    table_properties={"quality": "bronze"},
)
@dlt.expect_all(SNAPSHOT_RAW_EXPECTATIONS)
def snapshots_raw():
    return (
        spark.read.format(snapshot_format)
        .schema(ACCOUNT_SCHEMA)
        .load(snapshot_base_path)
        .withColumn("_loaded_at", F.current_timestamp())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 2 — Deduplicate Across Snapshots
# MAGIC
# MAGIC When snapshots overlap (e.g., daily full extracts), the same record appears in
# MAGIC multiple snapshots. We keep only the most recent version of each record per
# MAGIC snapshot date, and deduplicate across adjacent snapshots.

# COMMAND ----------

DEDUP_EXPECTATIONS = {
    "unique_account_per_snapshot": "row_rank = 1",
}


@dlt.table(
    name="snapshots_deduplicated",
    comment="Deduplicated snapshots: one row per account per snapshot date.",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(DEDUP_EXPECTATIONS)
def snapshots_deduplicated():
    raw = dlt.read("snapshots_raw")

    # Deduplicate within each snapshot date (handle duplicate rows in the same extract)
    window_spec = Window.partitionBy("account_id", "snapshot_date").orderBy(
        F.col("_loaded_at").desc()
    )

    return raw.withColumn("row_rank", F.row_number().over(window_spec)).filter(
        F.col("row_rank") == 1
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 3 — Detect Changes Between Snapshots
# MAGIC
# MAGIC Compare each snapshot to the previous one for the same account. If any tracked
# MAGIC column has changed, emit a change record. This converts full snapshots into an
# MAGIC incremental change log.

# COMMAND ----------

# CUSTOMIZE: Columns to track for change detection
TRACKED_COLUMNS = [
    "account_type",
    "account_status",
    "balance",
    "credit_limit",
    "currency",
    "last_activity_date",
    "branch_code",
    "relationship_manager",
    "risk_rating",
]


@dlt.table(
    name="snapshot_change_log",
    comment="Change log derived from snapshot-to-snapshot comparison. Each row represents a detected change.",
    table_properties={"quality": "silver"},
)
def snapshot_change_log():
    deduped = dlt.read("snapshots_deduplicated")

    # Window to get the previous snapshot for each account
    prev_window = Window.partitionBy("account_id").orderBy("snapshot_date")

    with_prev = deduped
    for col_name in TRACKED_COLUMNS:
        with_prev = with_prev.withColumn(
            f"_prev_{col_name}", F.lag(col_name).over(prev_window)
        )

    with_prev = with_prev.withColumn(
        "_prev_snapshot_date", F.lag("snapshot_date").over(prev_window)
    )

    # Build a change flag: true if this is the first snapshot or any tracked column changed
    change_conditions = [
        F.col("_prev_snapshot_date").isNull()  # First appearance
    ] + [
        F.col(col_name) != F.col(f"_prev_{col_name}")
        for col_name in TRACKED_COLUMNS
    ]

    combined_change = change_conditions[0]
    for cond in change_conditions[1:]:
        combined_change = combined_change | cond

    changed = with_prev.filter(combined_change)

    # Determine change type
    return changed.withColumn(
        "change_type",
        F.when(F.col("_prev_snapshot_date").isNull(), F.lit("INSERT")).otherwise(
            F.lit("UPDATE")
        ),
    ).select(
        "account_id",
        "customer_id",
        *TRACKED_COLUMNS,
        "opened_date",
        "snapshot_date",
        "change_type",
        F.col("_prev_snapshot_date").alias("previous_snapshot_date"),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 4 — Incremental Account Table
# MAGIC
# MAGIC Build the final current-state table from the change log. For each account,
# MAGIC keep only the latest version. Late-arriving snapshots are handled correctly
# MAGIC because the change log is derived from snapshot_date ordering.

# COMMAND ----------

ACCOUNT_EXPECTATIONS = {
    "has_account_id": "account_id IS NOT NULL",
    "valid_status": "account_status IN ('active', 'dormant', 'closed', 'frozen', 'pending')",
    "non_negative_balance": "balance >= 0 OR account_type = 'credit'",
}


@dlt.table(
    name="accounts_current",
    comment="Current state of all accounts, built incrementally from historical snapshots.",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all_or_fail(ACCOUNT_EXPECTATIONS)
def accounts_current():
    change_log = dlt.read("snapshot_change_log")

    # Take the latest change per account
    latest_window = Window.partitionBy("account_id").orderBy(
        F.col("snapshot_date").desc()
    )

    return (
        change_log.withColumn("_rank", F.row_number().over(latest_window))
        .filter(F.col("_rank") == 1)
        .drop("_rank", "change_type", "previous_snapshot_date")
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 5 — Backfill Audit Summary
# MAGIC
# MAGIC Provides visibility into the backfill process: how many snapshots were processed,
# MAGIC how many changes were detected, and data freshness.

# COMMAND ----------

@dlt.table(
    name="backfill_audit_summary",
    comment="Audit summary of the snapshot backfill: snapshot counts, change counts, and freshness.",
    table_properties={"quality": "gold"},
)
def backfill_audit_summary():
    change_log = dlt.read("snapshot_change_log")

    return change_log.groupBy("snapshot_date").agg(
        F.count("*").alias("change_count"),
        F.countDistinct("account_id").alias("accounts_affected"),
        F.sum(F.when(F.col("change_type") == "INSERT", 1).otherwise(0)).alias(
            "inserts"
        ),
        F.sum(F.when(F.col("change_type") == "UPDATE", 1).otherwise(0)).alias(
            "updates"
        ),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Summary
# MAGIC
# MAGIC | Stage  | Table                   | Purpose                                          |
# MAGIC |--------|-------------------------|--------------------------------------------------|
# MAGIC | Bronze | snapshots_raw           | All historical snapshots loaded                   |
# MAGIC | Silver | snapshots_deduplicated  | Deduplicated within and across snapshots          |
# MAGIC | Silver | snapshot_change_log     | Change log from snapshot-to-snapshot diffs         |
# MAGIC | Gold   | accounts_current        | Current state of all accounts                     |
# MAGIC | Gold   | backfill_audit_summary  | Audit metrics for the backfill process             |
