-- =============================================================================
-- LAKEFLOW PIPELINE COST ANOMALY DETECTION
-- =============================================================================
-- Per-pipeline statistical anomaly detection on daily spend using rolling
-- z-scores. Extends the workspace-level anomaly detection from the Acc #2
-- FinOps kit to operate at the individual pipeline grain.
--
-- Data Sources:
--   - system.billing.usage              (DBU consumption records)
--   - system.billing.list_prices        (official list prices per SKU)
--   - system.lakeflow.pipeline_events   (pipeline execution metadata)
--
-- Methodology:
--   - Computes per-pipeline rolling 30-day mean and standard deviation of
--     daily spend.
--   - Flags days exceeding mean + 2*stddev as WARNING.
--   - Flags days exceeding mean + 3*stddev as CRITICAL.
--   - Includes day-over-day and week-over-week change percentages.
--   - Classifies anomaly root cause: runaway reprocessing, schema evolution
--     cost spike, or idle pipeline waste.
--   - Drills into the pipeline stage/task that drove the anomaly.
--
-- Usage:
--   Run against a Databricks workspace with System Tables enabled.
--   Returns only anomalous days, sorted by severity (CRITICAL first).
-- =============================================================================


-- ---------------------------------------------------------------------------
-- 1. Per-pipeline cost anomaly detection with z-scores
-- ---------------------------------------------------------------------------

WITH base_usage AS (
  -- Pull 120 days of Lakeflow/DLT billing to allow 30-day rolling windows
  -- over the most recent 90 days.
  SELECT
    u.workspace_id,
    u.sku_name,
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

daily_pipeline_cost AS (
  -- Aggregate to pipeline + day grain with dollar cost.
  SELECT
    bu.pipeline_id,
    bu.usage_date,
    SUM(
      CASE
        WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
        ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
      END
    ) AS daily_cost_usd,
    SUM(bu.usage_quantity) AS daily_dbus
  FROM base_usage bu
  LEFT JOIN prices p ON bu.sku_name = p.sku_name
  GROUP BY bu.pipeline_id, bu.usage_date
),

rolling_stats AS (
  -- Compute per-pipeline 30-day rolling mean and stddev.
  SELECT
    dpc.pipeline_id,
    dpc.usage_date,
    dpc.daily_cost_usd,
    dpc.daily_dbus,

    AVG(dpc.daily_cost_usd) OVER (
      PARTITION BY dpc.pipeline_id
      ORDER BY dpc.usage_date
      ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
    ) AS rolling_30d_mean,

    STDDEV(dpc.daily_cost_usd) OVER (
      PARTITION BY dpc.pipeline_id
      ORDER BY dpc.usage_date
      ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
    ) AS rolling_30d_stddev,

    -- Day-over-day comparison.
    LAG(dpc.daily_cost_usd, 1) OVER (
      PARTITION BY dpc.pipeline_id
      ORDER BY dpc.usage_date
    ) AS prev_day_cost,

    -- Week-over-week comparison (same day last week).
    LAG(dpc.daily_cost_usd, 7) OVER (
      PARTITION BY dpc.pipeline_id
      ORDER BY dpc.usage_date
    ) AS prev_week_cost

  FROM daily_pipeline_cost dpc
),

anomalies AS (
  SELECT
    rs.pipeline_id,
    rs.usage_date,
    rs.daily_cost_usd,
    rs.daily_dbus,
    rs.rolling_30d_mean,
    rs.rolling_30d_stddev,

    -- Z-score: how many standard deviations above the mean.
    ROUND(
      (rs.daily_cost_usd - rs.rolling_30d_mean) / NULLIF(rs.rolling_30d_stddev, 0),
      2
    ) AS z_score,

    -- Severity classification.
    CASE
      WHEN rs.daily_cost_usd > rs.rolling_30d_mean + 3 * rs.rolling_30d_stddev THEN 'CRITICAL'
      WHEN rs.daily_cost_usd > rs.rolling_30d_mean + 2 * rs.rolling_30d_stddev THEN 'WARNING'
      ELSE NULL
    END AS severity,

    -- Day-over-day change percentage.
    ROUND(
      (rs.daily_cost_usd - COALESCE(rs.prev_day_cost, 0))
        / NULLIF(rs.prev_day_cost, 0) * 100,
      2
    ) AS dod_change_pct,

    -- Week-over-week change percentage.
    ROUND(
      (rs.daily_cost_usd - COALESCE(rs.prev_week_cost, 0))
        / NULLIF(rs.prev_week_cost, 0) * 100,
      2
    ) AS wow_change_pct

  FROM rolling_stats rs
  WHERE rs.usage_date >= DATE_SUB(CURRENT_DATE(), 90)
),

-- Identify the top contributing SKU for each anomalous pipeline-day.
daily_sku_breakdown AS (
  SELECT
    bu.pipeline_id,
    bu.usage_date,
    bu.sku_name,
    SUM(
      CASE
        WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
        ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
      END
    ) AS sku_cost_usd,
    ROW_NUMBER() OVER (
      PARTITION BY bu.pipeline_id, bu.usage_date
      ORDER BY SUM(
        CASE
          WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
          ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
        END
      ) DESC
    ) AS cost_rank
  FROM base_usage bu
  LEFT JOIN prices p ON bu.sku_name = p.sku_name
  GROUP BY bu.pipeline_id, bu.usage_date, bu.sku_name
),

-- Detect pipeline event patterns that explain anomalies.
pipeline_event_signals AS (
  SELECT
    pipeline_id,
    DATE(timestamp) AS event_date,
    -- Count full refreshes (reprocessing indicator).
    SUM(CASE WHEN event_type = 'update_progress' AND details:cause = 'FULL_REFRESH' THEN 1 ELSE 0 END) AS full_refresh_count,
    -- Count schema changes (schema evolution indicator).
    SUM(CASE WHEN event_type = 'schema_change' OR event_type = 'flow_definition' THEN 1 ELSE 0 END) AS schema_change_count,
    -- Total update count for the day.
    SUM(CASE WHEN event_type = 'update_progress' THEN 1 ELSE 0 END) AS update_count
  FROM system.lakeflow.pipeline_events
  WHERE DATE(timestamp) >= DATE_SUB(CURRENT_DATE(), 90)
  GROUP BY pipeline_id, DATE(timestamp)
)

SELECT
  a.pipeline_id,
  COALESCE(pm.pipeline_name, 'unknown-' || a.pipeline_id) AS pipeline_name,
  a.usage_date,
  a.severity,
  ROUND(a.daily_cost_usd, 2)       AS daily_cost_usd,
  ROUND(a.rolling_30d_mean, 2)     AS rolling_30d_mean,
  ROUND(a.rolling_30d_stddev, 2)   AS rolling_30d_stddev,
  a.z_score,
  a.dod_change_pct,
  a.wow_change_pct,
  dsb.sku_name                      AS top_contributor_sku,
  ROUND(dsb.sku_cost_usd, 2)       AS top_contributor_cost_usd,

  -- Anomaly root cause classification based on pipeline event signals.
  CASE
    WHEN pes.full_refresh_count > 0
      THEN 'RUNAWAY_REPROCESSING'
    WHEN pes.schema_change_count > 0
      THEN 'SCHEMA_EVOLUTION_SPIKE'
    WHEN a.daily_dbus < a.rolling_30d_mean * 0.1 AND a.daily_cost_usd > a.rolling_30d_mean
      THEN 'IDLE_PIPELINE_WASTE'
    ELSE 'UNCLASSIFIED'
  END AS anomaly_cause,

  COALESCE(pes.full_refresh_count, 0) AS full_refresh_count,
  COALESCE(pes.schema_change_count, 0) AS schema_change_count,
  COALESCE(pes.update_count, 0) AS update_count

FROM anomalies a
LEFT JOIN pipeline_metadata pm
  ON a.pipeline_id = pm.pipeline_id
LEFT JOIN daily_sku_breakdown dsb
  ON a.pipeline_id = dsb.pipeline_id
  AND a.usage_date = dsb.usage_date
  AND dsb.cost_rank = 1
LEFT JOIN pipeline_event_signals pes
  ON a.pipeline_id = pes.pipeline_id
  AND a.usage_date = pes.event_date

WHERE a.severity IS NOT NULL

ORDER BY
  CASE a.severity WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 END,
  a.usage_date DESC;


-- ---------------------------------------------------------------------------
-- 2. Pipeline stage/task drill-down for anomalous days
-- ---------------------------------------------------------------------------
-- For each anomalous pipeline-day, identify which stage or task contributed
-- the most to the cost spike.

WITH base_usage AS (
  SELECT
    u.sku_name,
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

daily_pipeline_cost AS (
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

rolling_stats AS (
  SELECT
    pipeline_id,
    usage_date,
    daily_cost_usd,
    AVG(daily_cost_usd) OVER (
      PARTITION BY pipeline_id
      ORDER BY usage_date
      ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
    ) AS rolling_30d_mean,
    STDDEV(daily_cost_usd) OVER (
      PARTITION BY pipeline_id
      ORDER BY usage_date
      ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
    ) AS rolling_30d_stddev
  FROM daily_pipeline_cost
),

anomalous_days AS (
  SELECT
    pipeline_id,
    usage_date
  FROM rolling_stats
  WHERE usage_date >= DATE_SUB(CURRENT_DATE(), 90)
    AND daily_cost_usd > rolling_30d_mean + 2 * rolling_30d_stddev
    AND rolling_30d_stddev IS NOT NULL
),

-- Extract per-flow (stage/task) metrics from pipeline events on anomalous days.
flow_details AS (
  SELECT
    pe.pipeline_id,
    DATE(pe.timestamp)                                                     AS event_date,
    COALESCE(pe.details:flow_progress:flow_name, pe.origin:flow_name, 'unknown') AS flow_name,
    pe.event_type,
    COALESCE(pe.details:flow_progress:rows_written, 0)                     AS rows_written,
    COALESCE(pe.details:flow_progress:data_quality:output_records, 0)      AS output_records,
    -- Duration in seconds when available.
    COALESCE(
      TIMESTAMPDIFF(
        SECOND,
        pe.details:flow_progress:start_time,
        pe.details:flow_progress:end_time
      ),
      0
    ) AS duration_seconds
  FROM system.lakeflow.pipeline_events pe
  INNER JOIN anomalous_days ad
    ON pe.pipeline_id = ad.pipeline_id
    AND DATE(pe.timestamp) = ad.usage_date
  WHERE pe.event_type IN ('flow_progress', 'update_progress')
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
  fd.pipeline_id,
  COALESCE(pm.pipeline_name, 'unknown-' || fd.pipeline_id) AS pipeline_name,
  fd.event_date,
  fd.flow_name,
  COUNT(*)                              AS event_count,
  SUM(fd.rows_written)                  AS total_rows_written,
  SUM(fd.output_records)                AS total_output_records,
  SUM(fd.duration_seconds)              AS total_duration_seconds,
  ROUND(SUM(fd.duration_seconds) / 60.0, 1) AS total_duration_minutes

FROM flow_details fd
LEFT JOIN pipeline_metadata pm ON fd.pipeline_id = pm.pipeline_id
GROUP BY fd.pipeline_id, pm.pipeline_name, fd.event_date, fd.flow_name
ORDER BY fd.event_date DESC, total_duration_seconds DESC;


-- ---------------------------------------------------------------------------
-- 3. Idle / underutilized pipeline detection
-- ---------------------------------------------------------------------------
-- Identifies pipelines that have not run recently but still incur costs,
-- or pipelines with very low throughput relative to their spend.

WITH base_usage AS (
  SELECT
    u.usage_date,
    u.usage_quantity,
    u.usage_unit,
    u.usage_metadata.dlt_pipeline_id AS pipeline_id,
    u.sku_name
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

pipeline_cost_summary AS (
  SELECT
    bu.pipeline_id,
    SUM(
      CASE
        WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
        ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
      END
    ) AS total_cost_90d_usd,
    AVG(
      CASE
        WHEN bu.usage_unit = 'DOLLARS' THEN bu.usage_quantity
        ELSE bu.usage_quantity * COALESCE(p.price_per_unit, 0)
      END
    ) AS avg_daily_cost_usd,
    COUNT(DISTINCT bu.usage_date) AS active_days
  FROM base_usage bu
  LEFT JOIN prices p ON bu.sku_name = p.sku_name
  GROUP BY bu.pipeline_id
),

last_run AS (
  SELECT
    pipeline_id,
    MAX(DATE(timestamp)) AS last_run_date
  FROM system.lakeflow.pipeline_events
  WHERE event_type = 'update_progress'
  GROUP BY pipeline_id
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
  pcs.pipeline_id,
  COALESCE(pm.pipeline_name, 'unknown-' || pcs.pipeline_id) AS pipeline_name,
  lr.last_run_date,
  DATEDIFF(CURRENT_DATE(), lr.last_run_date)                  AS days_since_last_run,
  ROUND(pcs.total_cost_90d_usd, 2)                            AS total_cost_90d_usd,
  ROUND(pcs.avg_daily_cost_usd, 2)                             AS avg_daily_cost_usd,
  pcs.active_days,

  -- Recommendation based on activity pattern.
  CASE
    WHEN lr.last_run_date IS NULL OR DATEDIFF(CURRENT_DATE(), lr.last_run_date) > 30
      THEN 'DECOMMISSION - No runs in 30+ days'
    WHEN DATEDIFF(CURRENT_DATE(), lr.last_run_date) > 14
      THEN 'REVIEW - No runs in 14+ days'
    WHEN pcs.active_days < 10 AND pcs.total_cost_90d_usd > 100
      THEN 'OPTIMIZE - Low activity, high cost'
    ELSE 'ACTIVE'
  END AS recommendation

FROM pipeline_cost_summary pcs
LEFT JOIN last_run lr ON pcs.pipeline_id = lr.pipeline_id
LEFT JOIN pipeline_metadata pm ON pcs.pipeline_id = pm.pipeline_id
ORDER BY
  CASE
    WHEN lr.last_run_date IS NULL OR DATEDIFF(CURRENT_DATE(), lr.last_run_date) > 30 THEN 1
    WHEN DATEDIFF(CURRENT_DATE(), lr.last_run_date) > 14 THEN 2
    WHEN pcs.active_days < 10 AND pcs.total_cost_90d_usd > 100 THEN 3
    ELSE 4
  END,
  pcs.total_cost_90d_usd DESC
