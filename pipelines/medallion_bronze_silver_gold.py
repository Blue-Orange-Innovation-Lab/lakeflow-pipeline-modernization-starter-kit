# Databricks notebook source

# MAGIC %md
# MAGIC # Medallion Architecture Pipeline (Bronze -> Silver -> Gold)
# MAGIC
# MAGIC **Pattern**: Full medallion lakehouse pipeline using Lakeflow Spark Declarative Pipelines.
# MAGIC
# MAGIC This pipeline demonstrates a production-grade medallion architecture for customer
# MAGIC transaction data. Each layer applies progressively stricter data quality expectations:
# MAGIC
# MAGIC - **Bronze**: Raw ingestion with completeness checks (expect_all)
# MAGIC - **Silver**: Cleaned, validated, deduplicated data (expect_all_or_drop)
# MAGIC - **Gold**: Business-level aggregations with strict integrity (expect_all_or_fail)
# MAGIC
# MAGIC ## Usage
# MAGIC Configure the pipeline in your Lakeflow pipeline settings, then set widget parameters
# MAGIC for your target catalog, schema, and source path.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    TimestampType,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC Configure these for your environment.

# COMMAND ----------

# CUSTOMIZE: Set default values for your environment
dbutils.widgets.text("catalog", "main", "Target Catalog")
dbutils.widgets.text("schema", "transactions", "Target Schema")
dbutils.widgets.text(
    "source_path",
    "/Volumes/main/raw/landing/transactions",
    "Raw Source Path",
)
dbutils.widgets.text("source_format", "json", "Source File Format")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_path = dbutils.widgets.get("source_path")
source_format = dbutils.widgets.get("source_format")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer — Raw Ingestion
# MAGIC
# MAGIC Ingest raw files with minimal transformation. We add ingestion metadata and apply
# MAGIC only completeness expectations (warn, never drop).

# COMMAND ----------

# CUSTOMIZE: Adjust the raw schema to match your source data
RAW_TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("transaction_date", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("card_type", StringType(), True),
        StructField("status", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("region", StringType(), True),
    ]
)

# Bronze-layer completeness expectations: warn but do not drop rows.
# CUSTOMIZE: Adjust thresholds for your data quality SLA
BRONZE_EXPECTATIONS = {
    "transaction_id is not null": "transaction_id IS NOT NULL",
    "customer_id is not null": "customer_id IS NOT NULL",
    "transaction_date is not null": "transaction_date IS NOT NULL",
    "amount is not null": "amount IS NOT NULL",
}


@dlt.table(
    name="bronze_transactions",
    comment="Raw customer transactions ingested from landing zone with ingestion metadata.",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(BRONZE_EXPECTATIONS)
def bronze_transactions():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", source_format)
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaHints", "amount STRING, transaction_date STRING")
        .schema(RAW_TRANSACTION_SCHEMA)
        .load(source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer — Cleaned and Validated
# MAGIC
# MAGIC Apply business-rule validation, type casting, and deduplication.
# MAGIC Rows that fail expectations are dropped to keep silver clean.

# COMMAND ----------

# Silver-layer business rules: rows that violate these are dropped.
# CUSTOMIZE: Add or modify rules for your business domain
SILVER_EXPECTATIONS = {
    "valid_amount": "amount_decimal > 0",
    "valid_currency": "currency IN ('USD', 'EUR', 'GBP', 'CAD', 'AUD', 'JPY')",
    "valid_status": "status IN ('completed', 'pending', 'refunded', 'declined')",
    "valid_transaction_date": "transaction_ts IS NOT NULL",
    "valid_channel": "channel IN ('online', 'in_store', 'mobile', 'atm')",
}


@dlt.table(
    name="silver_transactions",
    comment="Cleaned, validated, and deduplicated customer transactions.",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all_or_drop(SILVER_EXPECTATIONS)
def silver_transactions():
    bronze = dlt.read_stream("bronze_transactions")

    # Type casting and normalization
    cleaned = (
        bronze.withColumn("amount_decimal", F.col("amount").cast(DoubleType()))
        .withColumn("transaction_ts", F.to_timestamp("transaction_date"))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("channel", F.lower(F.trim(F.col("channel"))))
        .withColumn("region", F.upper(F.trim(F.col("region"))))
        .withColumn("merchant_name", F.trim(F.col("merchant_name")))
        .withColumn("merchant_category", F.lower(F.trim(F.col("merchant_category"))))
        .withColumn("_cleaned_at", F.current_timestamp())
    )

    # Deduplicate on transaction_id, keeping the latest ingested record
    deduplicated = cleaned.withWatermark("_ingested_at", "1 hour").dropDuplicates(
        ["transaction_id"]
    )

    return deduplicated.select(
        "transaction_id",
        "customer_id",
        "transaction_ts",
        "amount_decimal",
        "currency",
        "merchant_name",
        "merchant_category",
        "card_type",
        "status",
        "channel",
        "region",
        "_source_file",
        "_ingested_at",
        "_cleaned_at",
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer — Business Aggregations
# MAGIC
# MAGIC Materialized views for downstream analytics and reporting.
# MAGIC Strict expectations here: any violation fails the entire pipeline update.

# COMMAND ----------

# Gold-layer integrity constraints: pipeline fails if violated.
# CUSTOMIZE: Define your business-critical invariants
GOLD_DAILY_EXPECTATIONS = {
    "positive_total_amount": "total_amount > 0",
    "positive_transaction_count": "transaction_count > 0",
    "avg_within_bounds": "avg_amount > 0 AND avg_amount < 1000000",
}


@dlt.table(
    name="gold_daily_customer_summary",
    comment="Daily customer transaction summary for analytics and reporting.",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all_or_fail(GOLD_DAILY_EXPECTATIONS)
def gold_daily_customer_summary():
    silver = dlt.read("silver_transactions")

    return silver.groupBy(
        "customer_id",
        F.date_trunc("day", "transaction_ts").alias("transaction_date"),
        "region",
    ).agg(
        F.count("transaction_id").alias("transaction_count"),
        F.sum("amount_decimal").alias("total_amount"),
        F.avg("amount_decimal").alias("avg_amount"),
        F.min("amount_decimal").alias("min_amount"),
        F.max("amount_decimal").alias("max_amount"),
        F.countDistinct("merchant_name").alias("unique_merchants"),
        F.countDistinct("merchant_category").alias("unique_categories"),
        F.first("currency").alias("primary_currency"),
    )


# COMMAND ----------

GOLD_MERCHANT_EXPECTATIONS = {
    "positive_revenue": "total_revenue > 0",
    "positive_customer_count": "unique_customers > 0",
}


@dlt.table(
    name="gold_merchant_performance",
    comment="Merchant-level performance metrics aggregated from silver transactions.",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all_or_fail(GOLD_MERCHANT_EXPECTATIONS)
def gold_merchant_performance():
    silver = dlt.read("silver_transactions")

    return silver.groupBy(
        "merchant_name",
        "merchant_category",
        "region",
        F.date_trunc("month", "transaction_ts").alias("month"),
    ).agg(
        F.sum("amount_decimal").alias("total_revenue"),
        F.count("transaction_id").alias("transaction_count"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.avg("amount_decimal").alias("avg_transaction_value"),
        F.sum(F.when(F.col("status") == "refunded", 1).otherwise(0)).alias(
            "refund_count"
        ),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Summary
# MAGIC
# MAGIC | Layer  | Table                        | Quality Gate         | Behavior on Failure |
# MAGIC |--------|------------------------------|----------------------|---------------------|
# MAGIC | Bronze | bronze_transactions          | expect_all           | Warn (log metric)   |
# MAGIC | Silver | silver_transactions          | expect_all_or_drop   | Drop failing rows   |
# MAGIC | Gold   | gold_daily_customer_summary  | expect_all_or_fail   | Fail pipeline       |
# MAGIC | Gold   | gold_merchant_performance    | expect_all_or_fail   | Fail pipeline       |
