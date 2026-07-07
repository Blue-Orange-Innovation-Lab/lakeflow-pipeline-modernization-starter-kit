-- =============================================================================
-- LAKEFLOW PIPELINE COST ATTRIBUTION
-- =============================================================================
-- Pipeline-level cost attribution for Lakeflow (DLT) pipelines, with
-- breakdowns by pipeline, team, source system, and cost category.
--
-- Data Sources:
--   - system.billing.usage              (DBU consumption records)
--   - system.billing.list_prices        (official list prices per SKU)
--   - system.compute.clusters           (cluster metadata including custom_tags)
--   - system.lakeflow.pipeline_events   (pipeline execution metadata)
--
-- Usage:
--   Run against a Databricks workspace with System Tables enabled.
--   Requires clusters to be tagged with 'team' and/or 'source_system' in
--   custom_tags. Untagged pipelines are reported as "untagged".
--
-- Notes:
--   - Filters billing usage to Lakeflow/DLT-specific SKUs only.
--   - Dollar amounts use list prices; actual costs may differ with
--     negotiated/committed pricing.
--   - Cost-per-record efficiency metric requires pipeline_events to contain
--     row counts from the event log.
-- =============================================================================


-- ---------------------------------------------------------------------------
-- 1. Core pipeline cost attribution with team and source system dimensions
-- ---------------------------------------------------------------------------

WITH base_usage AS (
  -- Pull raw billing usage for the last 120 days so that rolling windows
  -- have sufficient warm-up data for the most recent 90 days.
  SELECT
    u.workspace_id,
    u.sku_name,
    u.usage_date,
    u.usage_quantity,
    u.usage_unit,
    u.usage_metadata.cluster_id   AS cluster_id,
    u.usage_metadata.dlt_pipeline_id AS pipeline_id
  FROM system.billing.usage u
  WHERE u.usage_date >= DATE_SUB(CURRENT_DATE(), 120)
    AND (
      u.sku_name LIKE '%DLT%'
      OR u.sku_name LIKE '%DELTA_LIVE_TABLES%'
      OR u.sku_name LIKE '%PIPELINES%'
    )
),

prices AS (
  -- Get the most recent list price per SKU.
  SELECT
    sku_name,
    pricing.default AS price_per_unit
  FROM system.billing.list_prices
  WHERE price_start_time = (
    SELECT MAX(price_start_time)
    FROM system.billing.list_prices lp2
    WHERE lp2.sku_name = list_prices.sku_name
  )
),

cluster_tags AS (
  -- Extract team, source_system, and pipeline_name tags from cluster metadata.
  SELECT
    cluster_id,
    cluster_name,
    COALESCE(custom_tags['team'], custom_tags['Team'], custom_tags['TEAM'])                          AS team_tag,
    COALESCE(custom_tags['source_system'], custom_tags['SourceSystem'], custom_tags['source-system']) AS source_system_tag,
    COALESCE(custom_tags['pipeline_name'], custom_tags['PipelineName'], custom_tags['pipeline-name']) AS pipeline_name_tag
  FROM system.compute.clusters
),

pipeline_metadata AS (
  -- Derive pipeline names from pipeline events where available.
  SELECT DISTINCT
    pipeline_id,
    FIRST_VALUE(pipeline_name) OVER (
      PARTITION BY pipeline_id
      ORDER BY timestamp DESC
    ) AS pipeline_name
  FROM system.lakeflow.pipeline_events
  WHERE pipeline_name IS NOT NULL
),

costed_usage AS (
  -- Join usage with prices and compute dollar cost per record.
  SELECT
    bu.workspace_id,
    bu.sku_name,
    bu.usage_date,
    bu.cluster_id,
    bu.pipeline_id,
    bu.usage_quantity,
    CASE
      WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
      ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
    END AS dollar_cost,
    -- Categorize Lakeflow SKUs into cost buckets.
    CASE
      WHEN bu.sku_name LIKE '%COMPUTE%' OR bu.sku_name LIKE '%ALL_PURPOSE%' THEN 'Compute'
      WHEN bu.sku_name LIKE '%STORAGE%'                                      THEN 'Storage'
      WHEN bu.sku_name LIKE '%NETWORK%' OR bu.sku_name LIKE '%EGRESS%'       THEN 'Network'
      ELSE 'Other'
    END AS cost_category
  FROM base_usage bu
  LEFT JOIN prices p ON bu.sku_name = p.sku_name
),

attributed_usage AS (
  -- Join with cluster tags and pipeline metadata for full attribution.
  SELECT
    cu.workspace_id,
    cu.pipeline_id,
    COALESCE(pm.pipeline_name, ct.pipeline_name_tag, 'unknown-' || cu.pipeline_id) AS pipeline_name,
    COALESCE(ct.team_tag, 'untagged')                                               AS team,
    COALESCE(ct.source_system_tag, 'untagged')                                      AS source_system,
    cu.sku_name,
    cu.usage_date,
    cu.usage_quantity,
    cu.dollar_cost,
    cu.cost_category
  FROM costed_usage cu
  LEFT JOIN cluster_tags ct ON cu.cluster_id = ct.cluster_id
  LEFT JOIN pipeline_metadata pm ON cu.pipeline_id = pm.pipeline_id
)

SELECT
  au.pipeline_id,
  au.pipeline_name,
  au.team,
  au.source_system,
  au.cost_category,
  au.usage_date,
  SUM(au.usage_quantity)  AS total_dbus,
  SUM(au.dollar_cost)     AS total_cost_usd,

  -- Rolling 7-day cost per pipeline.
  SUM(SUM(au.dollar_cost)) OVER (
    PARTITION BY au.pipeline_id, au.cost_category
    ORDER BY au.usage_date
    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
  ) AS rolling_7d_cost_usd,

  -- Rolling 30-day cost per pipeline.
  SUM(SUM(au.dollar_cost)) OVER (
    PARTITION BY au.pipeline_id, au.cost_category
    ORDER BY au.usage_date
    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
  ) AS rolling_30d_cost_usd,

  -- Rolling 90-day cost per pipeline.
  SUM(SUM(au.dollar_cost)) OVER (
    PARTITION BY au.pipeline_id, au.cost_category
    ORDER BY au.usage_date
    ROWS BETWEEN 89 PRECEDING AND CURRENT ROW
  ) AS rolling_90d_cost_usd

FROM attributed_usage au
GROUP BY
  au.pipeline_id,
  au.pipeline_name,
  au.team,
  au.source_system,
  au.cost_category,
  au.usage_date
ORDER BY au.usage_date DESC, total_cost_usd DESC;


-- ---------------------------------------------------------------------------
-- 2. Top 10 most expensive pipelines with cost breakdown
-- ---------------------------------------------------------------------------

WITH base_usage AS (
  SELECT
    u.sku_name,
    u.usage_date,
    u.usage_quantity,
    u.usage_unit,
    u.usage_metadata.cluster_id      AS cluster_id,
    u.usage_metadata.dlt_pipeline_id AS pipeline_id
  FROM system.billing.usage u
  WHERE u.usage_date >= DATE_SUB(CURRENT_DATE(), 30)
    AND (
      u.sku_name LIKE '%DLT%'
      OR u.sku_name LIKE '%DELTA_LIVE_TABLES%'
      OR u.sku_name LIKE '%PIPELINES%'
    )
),

prices AS (
  SELECT
    sku_name,
    pricing.default AS price_per_unit
  FROM system.billing.list_prices
  WHERE price_start_time = (
    SELECT MAX(price_start_time)
    FROM system.billing.list_prices lp2
    WHERE lp2.sku_name = list_prices.sku_name
  )
),

pipeline_metadata AS (
  SELECT DISTINCT
    pipeline_id,
    FIRST_VALUE(pipeline_name) OVER (
      PARTITION BY pipeline_id
      ORDER BY timestamp DESC
    ) AS pipeline_name
  FROM system.lakeflow.pipeline_events
  WHERE pipeline_name IS NOT NULL
),

costed AS (
  SELECT
    bu.pipeline_id,
    bu.usage_quantity,
    CASE
      WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
      ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
    END AS dollar_cost,
    CASE
      WHEN bu.sku_name LIKE '%COMPUTE%' OR bu.sku_name LIKE '%ALL_PURPOSE%' THEN 'Compute'
      WHEN bu.sku_name LIKE '%STORAGE%'                                      THEN 'Storage'
      WHEN bu.sku_name LIKE '%NETWORK%' OR bu.sku_name LIKE '%EGRESS%'       THEN 'Network'
      ELSE 'Other'
    END AS cost_category
  FROM base_usage bu
  LEFT JOIN prices p ON bu.sku_name = p.sku_name
),

pipeline_totals AS (
  SELECT
    c.pipeline_id,
    SUM(c.dollar_cost) AS total_cost_usd,
    SUM(CASE WHEN c.cost_category = 'Compute' THEN c.dollar_cost ELSE 0 END) AS compute_cost_usd,
    SUM(CASE WHEN c.cost_category = 'Storage' THEN c.dollar_cost ELSE 0 END) AS storage_cost_usd,
    SUM(CASE WHEN c.cost_category = 'Network' THEN c.dollar_cost ELSE 0 END) AS network_cost_usd,
    SUM(CASE WHEN c.cost_category = 'Other'   THEN c.dollar_cost ELSE 0 END) AS other_cost_usd,
    SUM(c.usage_quantity) AS total_dbus
  FROM costed c
  GROUP BY c.pipeline_id
)

SELECT
  pt.pipeline_id,
  COALESCE(pm.pipeline_name, 'unknown-' || pt.pipeline_id) AS pipeline_name,
  ROUND(pt.total_cost_usd, 2)   AS total_cost_usd,
  ROUND(pt.compute_cost_usd, 2) AS compute_cost_usd,
  ROUND(pt.storage_cost_usd, 2) AS storage_cost_usd,
  ROUND(pt.network_cost_usd, 2) AS network_cost_usd,
  ROUND(pt.other_cost_usd, 2)   AS other_cost_usd,
  pt.total_dbus,
  -- Percentage breakdown.
  ROUND(pt.compute_cost_usd / NULLIF(pt.total_cost_usd, 0) * 100, 1) AS compute_pct,
  ROUND(pt.storage_cost_usd / NULLIF(pt.total_cost_usd, 0) * 100, 1) AS storage_pct,
  ROUND(pt.network_cost_usd / NULLIF(pt.total_cost_usd, 0) * 100, 1) AS network_pct
FROM pipeline_totals pt
LEFT JOIN pipeline_metadata pm ON pt.pipeline_id = pm.pipeline_id
ORDER BY pt.total_cost_usd DESC
LIMIT 10;


-- ---------------------------------------------------------------------------
-- 3. Cost per record processed (efficiency metric)
-- ---------------------------------------------------------------------------

WITH base_usage AS (
  SELECT
    u.sku_name,
    u.usage_date,
    u.usage_quantity,
    u.usage_unit,
    u.usage_metadata.dlt_pipeline_id AS pipeline_id
  FROM system.billing.usage u
  WHERE u.usage_date >= DATE_SUB(CURRENT_DATE(), 90)
    AND (
      u.sku_name LIKE '%DLT%'
      OR u.sku_name LIKE '%DELTA_LIVE_TABLES%'
      OR u.sku_name LIKE '%PIPELINES%'
    )
),

prices AS (
  SELECT
    sku_name,
    pricing.default AS price_per_unit
  FROM system.billing.list_prices
  WHERE price_start_time = (
    SELECT MAX(price_start_time)
    FROM system.billing.list_prices lp2
    WHERE lp2.sku_name = list_prices.sku_name
  )
),

daily_cost AS (
  SELECT
    bu.pipeline_id,
    bu.usage_date,
    SUM(
      CASE
        WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
        ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
      END
    ) AS daily_cost_usd
  FROM base_usage bu
  LEFT JOIN prices p ON bu.sku_name = p.sku_name
  GROUP BY bu.pipeline_id, bu.usage_date
),

-- Extract records processed from pipeline event log.
-- The pipeline_events table records row counts in the details field
-- for FLOW_PROGRESS events.
daily_records AS (
  SELECT
    pipeline_id,
    DATE(timestamp) AS event_date,
    SUM(
      COALESCE(
        details:flow_progress:data_quality:output_records,
        details:flow_progress:rows_written,
        0
      )
    ) AS records_processed
  FROM system.lakeflow.pipeline_events
  WHERE event_type = 'flow_progress'
    AND DATE(timestamp) >= DATE_SUB(CURRENT_DATE(), 90)
  GROUP BY pipeline_id, DATE(timestamp)
),

pipeline_metadata AS (
  SELECT DISTINCT
    pipeline_id,
    FIRST_VALUE(pipeline_name) OVER (
      PARTITION BY pipeline_id
      ORDER BY timestamp DESC
    ) AS pipeline_name
  FROM system.lakeflow.pipeline_events
  WHERE pipeline_name IS NOT NULL
)

SELECT
  dc.pipeline_id,
  COALESCE(pm.pipeline_name, 'unknown-' || dc.pipeline_id) AS pipeline_name,
  dc.usage_date,
  ROUND(dc.daily_cost_usd, 4)                               AS daily_cost_usd,
  COALESCE(dr.records_processed, 0)                          AS records_processed,

  -- Cost per record (guard against division by zero).
  ROUND(
    dc.daily_cost_usd / NULLIF(dr.records_processed, 0),
    8
  ) AS cost_per_record_usd,

  -- Rolling 7-day average cost per record for trend smoothing.
  ROUND(
    SUM(dc.daily_cost_usd) OVER (
      PARTITION BY dc.pipeline_id
      ORDER BY dc.usage_date
      ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) / NULLIF(
      SUM(dr.records_processed) OVER (
        PARTITION BY dc.pipeline_id
        ORDER BY dc.usage_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
      ), 0
    ),
    8
  ) AS rolling_7d_cost_per_record

FROM daily_cost dc
LEFT JOIN daily_records dr
  ON dc.pipeline_id = dr.pipeline_id
  AND dc.usage_date = dr.event_date
LEFT JOIN pipeline_metadata pm
  ON dc.pipeline_id = pm.pipeline_id
ORDER BY dc.usage_date DESC, dc.daily_cost_usd DESC;


-- ---------------------------------------------------------------------------
-- 4. Actual vs. expected DBU consumption (historical baseline comparison)
-- ---------------------------------------------------------------------------

WITH base_usage AS (
  SELECT
    u.usage_date,
    u.usage_quantity,
    u.usage_unit,
    u.usage_metadata.dlt_pipeline_id AS pipeline_id
  FROM system.billing.usage u
  WHERE u.usage_date >= DATE_SUB(CURRENT_DATE(), 120)
    AND (
      u.sku_name LIKE '%DLT%'
      OR u.sku_name LIKE '%DELTA_LIVE_TABLES%'
      OR u.sku_name LIKE '%PIPELINES%'
    )
),

daily_dbus AS (
  SELECT
    pipeline_id,
    usage_date,
    SUM(usage_quantity) AS daily_dbus
  FROM base_usage
  WHERE usage_unit != 'DOLLARS'
  GROUP BY pipeline_id, usage_date
),

baseline_stats AS (
  -- Compute per-pipeline 30-day rolling mean and stddev as the "expected"
  -- baseline for DBU consumption.
  SELECT
    pipeline_id,
    usage_date,
    daily_dbus,

    AVG(daily_dbus) OVER (
      PARTITION BY pipeline_id
      ORDER BY usage_date
      ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
    ) AS expected_dbus_mean,

    STDDEV(daily_dbus) OVER (
      PARTITION BY pipeline_id
      ORDER BY usage_date
      ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
    ) AS expected_dbus_stddev

  FROM daily_dbus
),

pipeline_metadata AS (
  SELECT DISTINCT
    pipeline_id,
    FIRST_VALUE(pipeline_name) OVER (
      PARTITION BY pipeline_id
      ORDER BY timestamp DESC
    ) AS pipeline_name
  FROM system.lakeflow.pipeline_events
  WHERE pipeline_name IS NOT NULL
)

SELECT
  bs.pipeline_id,
  COALESCE(pm.pipeline_name, 'unknown-' || bs.pipeline_id) AS pipeline_name,
  bs.usage_date,
  ROUND(bs.daily_dbus, 2)                                   AS actual_dbus,
  ROUND(bs.expected_dbus_mean, 2)                            AS expected_dbus,
  ROUND(bs.expected_dbus_stddev, 2)                          AS expected_dbus_stddev,

  -- Variance: how far actual is from expected.
  ROUND(bs.daily_dbus - COALESCE(bs.expected_dbus_mean, 0), 2) AS variance_dbus,

  -- Percentage deviation from expected.
  ROUND(
    (bs.daily_dbus - COALESCE(bs.expected_dbus_mean, 0))
      / NULLIF(bs.expected_dbus_mean, 0) * 100,
    2
  ) AS variance_pct,

  -- Flag significant deviations.
  CASE
    WHEN bs.daily_dbus > bs.expected_dbus_mean + 3 * bs.expected_dbus_stddev THEN 'CRITICAL_OVER'
    WHEN bs.daily_dbus > bs.expected_dbus_mean + 2 * bs.expected_dbus_stddev THEN 'WARNING_OVER'
    WHEN bs.daily_dbus < bs.expected_dbus_mean - 2 * bs.expected_dbus_stddev THEN 'WARNING_UNDER'
    ELSE 'NORMAL'
  END AS consumption_status

FROM baseline_stats bs
LEFT JOIN pipeline_metadata pm ON bs.pipeline_id = pm.pipeline_id
WHERE bs.usage_date >= DATE_SUB(CURRENT_DATE(), 90)
  AND bs.expected_dbus_mean IS NOT NULL
ORDER BY bs.usage_date DESC, ABS(bs.daily_dbus - COALESCE(bs.expected_dbus_mean, 0)) DESC
