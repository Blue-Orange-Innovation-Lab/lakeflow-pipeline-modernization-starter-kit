-- =============================================================================
-- Pipeline Governance Audit Log Queries
-- =============================================================================
-- Blue Orange Digital — Lakeflow Pipeline Modernization Starter Kit
--
-- These queries audit Lakeflow pipeline activity using Databricks system tables.
-- Schedule them via Databricks SQL Alerts or Lakeflow Jobs for continuous
-- governance monitoring. Each query includes:
--   - What it audits
--   - When to run it
--   - How to interpret results
--
-- Prerequisites:
--   - System tables access enabled (system.access.audit)
--   - Appropriate permissions on system.information_schema
--   - Unity Catalog metastore admin or audit log reader role
--
-- Table References:
--   system.access.audit          — All workspace audit events
--   system.information_schema.*  — Unity Catalog metadata
-- =============================================================================


-- ---------------------------------------------------------------------------
-- 1. Pipeline Modification History
-- ---------------------------------------------------------------------------
-- WHAT:  Tracks who changed pipeline definitions (code, configuration,
--        clusters, libraries) and when. Essential for change management
--        audits and incident root cause analysis.
-- WHEN:  Run daily. Review after any pipeline failure to check for
--        recent modifications that may have introduced regressions.
-- ---------------------------------------------------------------------------

SELECT
  event_time,
  user_identity.email                          AS modified_by,
  request_params.pipeline_id                   AS pipeline_id,
  request_params.pipeline_name                 AS pipeline_name,
  action_name,
  CASE
    WHEN action_name = 'update'        THEN 'Pipeline definition updated'
    WHEN action_name = 'edit'          THEN 'Pipeline configuration edited'
    WHEN action_name = 'resetPipeline' THEN 'Pipeline state reset'
    ELSE action_name
  END                                          AS change_description,
  source_ip_address,
  user_agent,
  response.status_code                         AS status_code
FROM system.access.audit
WHERE service_name = 'deltaPipelines'
  AND action_name IN ('update', 'edit', 'resetPipeline')
  AND event_date >= current_date() - INTERVAL 30 DAYS
ORDER BY event_time DESC;


-- ---------------------------------------------------------------------------
-- 2. Run-As Identity Changes (Security-Critical)
-- ---------------------------------------------------------------------------
-- WHAT:  Detects changes to the "run as" identity of pipelines. This is a
--        security-critical event because changing the run-as identity can
--        escalate privileges — the pipeline executes with that identity's
--        permissions on Unity Catalog objects.
-- WHEN:  Run daily. Alert immediately on any change. Unexpected run-as
--        identity changes may indicate privilege escalation attempts.
-- ---------------------------------------------------------------------------

SELECT
  event_time,
  user_identity.email                          AS changed_by,
  request_params.pipeline_id                   AS pipeline_id,
  request_params.pipeline_name                 AS pipeline_name,
  request_params['settings.run_as']            AS new_run_as_identity,
  source_ip_address,
  user_agent,
  response.status_code                         AS status_code
FROM system.access.audit
WHERE service_name = 'deltaPipelines'
  AND action_name IN ('update', 'edit')
  AND request_params['settings.run_as'] IS NOT NULL
  AND event_date >= current_date() - INTERVAL 90 DAYS
ORDER BY event_time DESC;


-- ---------------------------------------------------------------------------
-- 3. Permission Grant/Revoke History on Pipeline Resources
-- ---------------------------------------------------------------------------
-- WHAT:  Audits all permission changes (GRANT and REVOKE) on pipeline-
--        related resources including catalogs, schemas, tables, and the
--        pipeline objects themselves. Tracks who granted access, to whom,
--        and on what resource.
-- WHEN:  Run weekly. Review during quarterly access reviews. Alert on
--        grants to overly broad principals (e.g., account users group).
-- ---------------------------------------------------------------------------

SELECT
  event_time,
  user_identity.email                          AS granted_by,
  action_name                                  AS action,
  request_params['securable_type']             AS resource_type,
  request_params['securable_full_name']        AS resource_name,
  request_params['principal']                  AS grantee,
  request_params['privilege']                  AS privilege,
  request_params['changes']                    AS permission_changes,
  source_ip_address,
  response.status_code                         AS status_code
FROM system.access.audit
WHERE service_name = 'unityCatalog'
  AND action_name IN (
    'updatePermissions',
    'grantPermission',
    'revokePermission'
  )
  AND (
    request_params['securable_type'] IN ('PIPELINE', 'CATALOG', 'SCHEMA', 'TABLE')
    OR request_params['securable_full_name'] LIKE '%pipeline%'
  )
  AND event_date >= current_date() - INTERVAL 90 DAYS
ORDER BY event_time DESC;


-- ---------------------------------------------------------------------------
-- 4. Pipeline Creation and Deletion Log
-- ---------------------------------------------------------------------------
-- WHAT:  Tracks pipeline lifecycle events — creation and deletion. Monitors
--        for unauthorized pipeline creation (shadow pipelines) and accidental
--        or malicious deletions.
-- WHEN:  Run daily. Alert immediately on deletions of production pipelines.
--        Review creations weekly for governance compliance.
-- ---------------------------------------------------------------------------

SELECT
  event_time,
  user_identity.email                          AS performed_by,
  action_name                                  AS lifecycle_event,
  request_params.pipeline_id                   AS pipeline_id,
  request_params.pipeline_name                 AS pipeline_name,
  CASE action_name
    WHEN 'create' THEN 'Pipeline created'
    WHEN 'delete' THEN 'Pipeline deleted'
    ELSE action_name
  END                                          AS event_description,
  request_params['settings.catalog']           AS target_catalog,
  request_params['settings.target']            AS target_schema,
  source_ip_address,
  response.status_code                         AS status_code
FROM system.access.audit
WHERE service_name = 'deltaPipelines'
  AND action_name IN ('create', 'delete')
  AND event_date >= current_date() - INTERVAL 90 DAYS
ORDER BY event_time DESC;


-- ---------------------------------------------------------------------------
-- 5. Schema Evolution Events Across Managed Tables
-- ---------------------------------------------------------------------------
-- WHAT:  Detects schema changes (column additions, removals, type changes)
--        on tables managed by Lakeflow pipelines. Schema evolution can break
--        downstream consumers; this query provides early warning.
-- WHEN:  Run daily. Cross-reference with downstream_consumer_count tag to
--        prioritize impact assessment for high-connectivity tables.
-- ---------------------------------------------------------------------------

SELECT
  event_time,
  user_identity.email                          AS changed_by,
  action_name,
  request_params['securable_type']             AS object_type,
  request_params['securable_full_name']        AS table_full_name,
  request_params['name']                       AS table_name,
  request_params['catalog_name']               AS catalog,
  request_params['schema_name']                AS schema_name,
  request_params['columns']                    AS column_changes,
  source_ip_address,
  response.status_code                         AS status_code
FROM system.access.audit
WHERE service_name = 'unityCatalog'
  AND action_name IN (
    'alterTable',
    'alterColumn',
    'addColumns',
    'dropColumns',
    'renameColumn',
    'updateColumnType'
  )
  AND event_date >= current_date() - INTERVAL 30 DAYS
ORDER BY event_time DESC;


-- ---------------------------------------------------------------------------
-- 6. Failed Pipeline Runs by Cause and Owner
-- ---------------------------------------------------------------------------
-- WHAT:  Aggregates failed pipeline runs grouped by failure cause and
--        pipeline owner. Identifies systemic issues (e.g., repeated auth
--        failures, resource limits) and teams with high failure rates.
-- WHEN:  Run daily for operational monitoring. Run weekly for trend analysis
--        and team performance reviews.
-- ---------------------------------------------------------------------------

SELECT
  p.name                                       AS pipeline_name,
  t_owner.tag_value                            AS owner_email,
  t_team.tag_value                             AS team,
  t_sla.tag_value                              AS sla_tier,
  COUNT(*)                                     AS total_failures,
  COUNT(DISTINCT DATE(e.timestamp))            AS days_with_failures,
  MIN(e.timestamp)                             AS first_failure,
  MAX(e.timestamp)                             AS last_failure,
  collect_set(e.error.error_type)              AS failure_causes
FROM system.information_schema.pipelines p
JOIN system.information_schema.pipeline_events e
  ON p.pipeline_id = e.pipeline_id
LEFT JOIN system.information_schema.pipeline_tags t_owner
  ON p.pipeline_id = t_owner.pipeline_id
  AND t_owner.tag_name = 'owner_email'
LEFT JOIN system.information_schema.pipeline_tags t_team
  ON p.pipeline_id = t_team.pipeline_id
  AND t_team.tag_name = 'team'
LEFT JOIN system.information_schema.pipeline_tags t_sla
  ON p.pipeline_id = t_sla.pipeline_id
  AND t_sla.tag_name = 'sla_tier'
WHERE e.event_type = 'flow_failure'
  AND e.timestamp >= current_timestamp() - INTERVAL 30 DAYS
GROUP BY p.name, t_owner.tag_value, t_team.tag_value, t_sla.tag_value
ORDER BY total_failures DESC;


-- ---------------------------------------------------------------------------
-- 7. Governance Compliance Report
-- ---------------------------------------------------------------------------
-- WHAT:  Calculates the percentage of pipelines with all required governance
--        tags applied. Breaks down compliance by team and SLA tier.
--        Target: 100% for production environments.
-- WHEN:  Run weekly. Include in governance dashboards and executive reports.
--        Track trend over time to measure governance adoption progress.
-- ---------------------------------------------------------------------------

WITH mandatory_tags AS (
  SELECT explode(array(
    'team', 'owner_email', 'cost_center', 'sla_tier',
    'refresh_frequency', 'pii_contains', 'data_classification'
  )) AS required_tag
),

pipeline_tag_coverage AS (
  SELECT
    p.pipeline_id,
    p.name                                     AS pipeline_name,
    t_team.tag_value                           AS team,
    t_sla.tag_value                            AS sla_tier,
    mt.required_tag,
    CASE WHEN t.tag_value IS NOT NULL THEN 1 ELSE 0 END AS tag_present
  FROM system.information_schema.pipelines p
  CROSS JOIN mandatory_tags mt
  LEFT JOIN system.information_schema.pipeline_tags t
    ON p.pipeline_id = t.pipeline_id
    AND mt.required_tag = t.tag_name
  LEFT JOIN system.information_schema.pipeline_tags t_team
    ON p.pipeline_id = t_team.pipeline_id
    AND t_team.tag_name = 'team'
  LEFT JOIN system.information_schema.pipeline_tags t_sla
    ON p.pipeline_id = t_sla.pipeline_id
    AND t_sla.tag_name = 'sla_tier'
  WHERE p.catalog NOT IN ('hive_metastore', 'samples', 'system')
),

pipeline_compliance AS (
  SELECT
    pipeline_id,
    pipeline_name,
    team,
    sla_tier,
    SUM(tag_present)                           AS tags_present,
    COUNT(*)                                   AS tags_required,
    CASE WHEN SUM(tag_present) = COUNT(*) THEN 1 ELSE 0 END AS is_compliant
  FROM pipeline_tag_coverage
  GROUP BY pipeline_id, pipeline_name, team, sla_tier
)

-- Overall compliance summary
SELECT
  'OVERALL'                                    AS scope,
  NULL                                         AS group_name,
  COUNT(*)                                     AS total_pipelines,
  SUM(is_compliant)                            AS compliant_pipelines,
  COUNT(*) - SUM(is_compliant)                 AS non_compliant_pipelines,
  ROUND(100.0 * SUM(is_compliant) / COUNT(*), 1) AS compliance_pct,
  current_timestamp()                          AS report_generated_at
FROM pipeline_compliance

UNION ALL

-- Compliance by team
SELECT
  'BY_TEAM'                                    AS scope,
  COALESCE(team, 'UNTAGGED')                  AS group_name,
  COUNT(*)                                     AS total_pipelines,
  SUM(is_compliant)                            AS compliant_pipelines,
  COUNT(*) - SUM(is_compliant)                 AS non_compliant_pipelines,
  ROUND(100.0 * SUM(is_compliant) / COUNT(*), 1) AS compliance_pct,
  current_timestamp()                          AS report_generated_at
FROM pipeline_compliance
GROUP BY team

UNION ALL

-- Compliance by SLA tier
SELECT
  'BY_SLA_TIER'                                AS scope,
  COALESCE(sla_tier, 'UNTAGGED')              AS group_name,
  COUNT(*)                                     AS total_pipelines,
  SUM(is_compliant)                            AS compliant_pipelines,
  COUNT(*) - SUM(is_compliant)                 AS non_compliant_pipelines,
  ROUND(100.0 * SUM(is_compliant) / COUNT(*), 1) AS compliance_pct,
  current_timestamp()                          AS report_generated_at
FROM pipeline_compliance
GROUP BY sla_tier

ORDER BY scope, compliance_pct ASC;


-- ---------------------------------------------------------------------------
-- 8. Sensitive Data Pipeline Access Audit
-- ---------------------------------------------------------------------------
-- WHAT:  Tracks all access to tables produced by pipelines tagged as
--        containing PII or classified as confidential/restricted. Required
--        for regulatory compliance (GDPR, CCPA, HIPAA).
-- WHEN:  Run daily for restricted data. Run weekly for confidential data.
--        Retain results for the duration required by your compliance policy.
-- ---------------------------------------------------------------------------

SELECT
  a.event_time,
  a.user_identity.email                        AS accessed_by,
  a.action_name                                AS access_type,
  a.request_params['securable_full_name']      AS table_accessed,
  t_pii.tag_value                              AS pii_contains,
  t_class.tag_value                            AS data_classification,
  t_owner.tag_value                            AS pipeline_owner,
  a.source_ip_address,
  a.user_agent
FROM system.access.audit a
JOIN system.information_schema.pipeline_tags t_pii
  ON a.request_params['securable_full_name'] LIKE CONCAT(t_pii.pipeline_id, '%')
  AND t_pii.tag_name = 'pii_contains'
  AND t_pii.tag_value = 'true'
LEFT JOIN system.information_schema.pipeline_tags t_class
  ON t_pii.pipeline_id = t_class.pipeline_id
  AND t_class.tag_name = 'data_classification'
LEFT JOIN system.information_schema.pipeline_tags t_owner
  ON t_pii.pipeline_id = t_owner.pipeline_id
  AND t_owner.tag_name = 'owner_email'
WHERE a.service_name = 'unityCatalog'
  AND a.action_name IN ('selectTable', 'readTable', 'queryTable')
  AND a.event_date >= current_date() - INTERVAL 30 DAYS
ORDER BY a.event_time DESC;
