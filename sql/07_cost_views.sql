--!jinja
-- =============================================================================
-- sql/07_cost_views.sql
-- Cost observability for the EV demo (schema OPS). Credits -> USD via
-- OPS.COST_PARAMS (CREDIT_PRICE_USD). Sources: SNOWFLAKE.ACCOUNT_USAGE (up to
-- ~3 h latency) and EV_DEMO.INFORMATION_SCHEMA.
-- Scope caveat: warehouse, Cortex Code and container credits are account-level
-- and cannot be split by database. On this Adaptive warehouse
-- QUERY_ATTRIBUTION_HISTORY and WAREHOUSE_METERING_HISTORY.credits_attributed_*
-- return no rows/NULL, so per-workload warehouse cost is not available.
-- Roles: ACCOUNTADMIN (USAGE_VIEWER grant, see 00_setup.sql), then EV_ENGINEER.
-- Run through deploy.sql (Jinja template: values come from its config block).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

-- -----------------------------------------------------------------------------
-- 1. Parameters
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS EV_DEMO.OPS.COST_PARAMS (
  param VARCHAR PRIMARY KEY,
  value FLOAT,
  note  VARCHAR
)
COMMENT = 'Cost parameters for OPS cost views.';

MERGE INTO EV_DEMO.OPS.COST_PARAMS t
USING (SELECT 'CREDIT_PRICE_USD' AS param, {{ credit_price_usd }} AS value, 'Price per credit used for USD estimates' AS note) s
  ON t.param = s.param
WHEN MATCHED THEN UPDATE SET value = s.value, note = s.note
WHEN NOT MATCHED THEN INSERT (param, value, note) VALUES (s.param, s.value, s.note);

-- -----------------------------------------------------------------------------
-- 2. Daily credits by service (account level, last 30 days)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_DAILY
COMMENT = 'Daily credits/USD by service type (account level, last 30 days); flags what EV_DEMO_RM covers.'
AS
SELECT
  DATE_TRUNC('day', m.start_time)::DATE AS usage_date,
  m.service_type,
  m.service_type = 'WAREHOUSE_METERING' AS under_resource_monitor,
  ROUND(SUM(m.credits_used), 4) AS credits,
  ROUND(SUM(m.credits_used) * MAX(p.value), 2) AS usd
FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY m
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p
WHERE m.start_time >= DATEADD('day', -30, CURRENT_DATE())
GROUP BY 1, 2, 3;

-- -----------------------------------------------------------------------------
-- 3. Serverless detail for EV_DEMO objects (DMFs, alerts, serverless tasks)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_SERVERLESS_DETAIL
COMMENT = 'Serverless credits/USD per EV_DEMO object: DMFs per table, alerts, serverless tasks.'
AS
WITH u AS (
  SELECT 'DATA_QUALITY_MONITORING' AS feature,
         schema_name || '.' || table_name AS object_name,
         start_time, credits_used
  FROM SNOWFLAKE.ACCOUNT_USAGE.DATA_QUALITY_MONITORING_USAGE_HISTORY
  WHERE database_name = 'EV_DEMO'
  UNION ALL
  SELECT 'SERVERLESS_ALERT', COALESCE(schema_name || '.' || alert_name, 'OPS.(alert)'),
         start_time, credits_used
  FROM SNOWFLAKE.ACCOUNT_USAGE.SERVERLESS_ALERT_HISTORY
  WHERE COALESCE(database_name, 'EV_DEMO') = 'EV_DEMO'
  UNION ALL
  SELECT 'SERVERLESS_TASK', schema_name || '.' || task_name, start_time, credits_used
  FROM SNOWFLAKE.ACCOUNT_USAGE.SERVERLESS_TASK_HISTORY
  WHERE database_name = 'EV_DEMO'
)
SELECT
  feature,
  object_name,
  MIN(start_time) AS first_usage,
  MAX(start_time) AS last_usage,
  ROUND(SUM(credits_used), 5) AS credits,
  ROUND(SUM(credits_used) * MAX(p.value), 4) AS usd
FROM u
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p
GROUP BY 1, 2;

-- -----------------------------------------------------------------------------
-- 4. Cortex Code usage (evidence for the "Cortex Code adoption" criterion)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_CORTEX_CODE
COMMENT = 'Daily Snowflake CoCo (Cortex Code) credits/USD, tokens and requests per user and interface.'
AS
SELECT
  DATE_TRUNC('day', h.usage_time)::DATE AS usage_date,
  COALESCE(h.user_name, TO_VARCHAR(h.user_id)) AS user_name,
  LOWER(h.interface) AS interface,
  COUNT(DISTINCT h.request_id) AS requests,
  SUM(h.tokens) AS tokens,
  ROUND(SUM(COALESCE(h.token_credits, 0)), 4) AS credits,
  ROUND(SUM(COALESCE(h.token_credits, 0)) * MAX(p.value), 2) AS usd
FROM SNOWFLAKE.ACCOUNT_USAGE.SNOWFLAKE_COCO_USAGE_HISTORY h
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p
WHERE h.usage_time >= DATEADD('day', -30, CURRENT_DATE())
GROUP BY 1, 2, 3;

-- -----------------------------------------------------------------------------
-- 5. Data transfer (Iceberg writes to GCS show as DATA_LAKE, cross-cloud)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_TRANSFER
COMMENT = 'Daily bytes transferred by type and route (DATA_LAKE = Iceberg writes to GCS).'
AS
SELECT
  DATE_TRUNC('day', start_time)::DATE AS usage_date,
  transfer_type,
  source_cloud || '/' || source_region || ' -> ' || target_cloud || '/' || target_region AS route,
  ROUND(SUM(bytes_transferred) / POWER(1024, 2), 2) AS mb_transferred
FROM SNOWFLAKE.ACCOUNT_USAGE.DATA_TRANSFER_HISTORY
WHERE start_time >= DATEADD('day', -30, CURRENT_DATE())
GROUP BY 1, 2, 3;

-- -----------------------------------------------------------------------------
-- 6. Storage by layer (current). Iceberg data lives in the customer's GCS
--    bucket and is billed by Google, not by Snowflake.
--    ACCOUNT_USAGE/INFORMATION_SCHEMA.TABLE_STORAGE_METRICS returned no rows
--    for EV_DEMO, so INFORMATION_SCHEMA.TABLES is used (active bytes only).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_STORAGE_BY_LAYER
COMMENT = 'Current storage per schema; Iceberg bytes flagged as external (GCS).'
AS
SELECT
  table_schema AS layer,
  is_iceberg = 'YES' AS external_iceberg,
  COUNT(*) AS tables,
  SUM(row_count) AS rows_,
  ROUND(SUM(bytes) / POWER(1024, 2), 2) AS mb
FROM EV_DEMO.INFORMATION_SCHEMA.TABLES
WHERE table_type <> 'VIEW' AND table_schema <> 'INFORMATION_SCHEMA'
GROUP BY 1, 2;

-- -----------------------------------------------------------------------------
-- 7. Summary since EV_DEMO was created
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_SUMMARY
COMMENT = 'Cost summary since EV_DEMO creation: credits/USD per category, transfer, storage.'
AS
WITH since AS (
  SELECT created::DATE AS d FROM EV_DEMO.INFORMATION_SCHEMA.DATABASES WHERE database_name = 'EV_DEMO'
)
SELECT
  'CREDITS' AS kind,
  service_type AS item,
  BOOLOR_AGG(under_resource_monitor) AS under_resource_monitor,
  SUM(credits) AS amount,
  'credits' AS unit,
  SUM(usd) AS usd
FROM EV_DEMO.OPS.V_COST_DAILY, since
WHERE usage_date >= since.d
GROUP BY 1, 2
UNION ALL
SELECT 'TRANSFER', transfer_type || ' ' || route, NULL, SUM(mb_transferred), 'MB', NULL
FROM EV_DEMO.OPS.V_COST_TRANSFER, since
WHERE usage_date >= since.d
GROUP BY 1, 2
UNION ALL
SELECT 'STORAGE', layer || IFF(external_iceberg, ' (Iceberg, GCS)', ''), NULL, SUM(mb), 'MB', NULL
FROM EV_DEMO.OPS.V_STORAGE_BY_LAYER
GROUP BY 1, 2;

-- -----------------------------------------------------------------------------
-- 8. Cortex AI detail (Part 2): agent EV_ASSISTANT and Cortex Analyst.
--    The total is already in V_COST_DAILY as AI_SERVICES; this splits it.
--    CORTEX_ANALYST_USAGE_HISTORY has no object column: account level, last 30 days.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_CORTEX_AI
COMMENT = 'Daily credits/USD for Cortex Agent (EV_DEMO agents) and Cortex Analyst (account level).'
AS
SELECT
  DATE_TRUNC('day', a.start_time)::DATE AS usage_date,
  'CORTEX_AGENT ' || a.agent_schema_name || '.' || a.agent_name AS item,
  COUNT(DISTINCT a.request_id) AS requests,
  SUM(a.tokens) AS tokens,
  ROUND(SUM(COALESCE(a.token_credits, 0)), 4) AS credits,
  ROUND(SUM(COALESCE(a.token_credits, 0)) * MAX(p.value), 2) AS usd
FROM SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AGENT_USAGE_HISTORY a
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p
WHERE a.agent_database_name = 'EV_DEMO'
GROUP BY 1, 2
UNION ALL
SELECT
  DATE_TRUNC('day', c.start_time)::DATE,
  'CORTEX_ANALYST',
  SUM(c.request_count),
  NULL,
  ROUND(SUM(c.credits), 4),
  ROUND(SUM(c.credits) * MAX(p.value), 2)
FROM SNOWFLAKE.ACCOUNT_USAGE.CORTEX_ANALYST_USAGE_HISTORY c
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p
WHERE c.start_time >= DATEADD('day', -30, CURRENT_DATE())
GROUP BY 1, 2;

-- -----------------------------------------------------------------------------
-- 9. FinOps (app tab 6): month to date + projection, cost per load, spend per user
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_MTD
COMMENT = 'Month-to-date credits/USD per FinOps category (account level) and linear projection to month end.'
AS
WITH d AS (
  SELECT
    CASE
      WHEN service_type ILIKE 'SNOWFLAKE_COCO%' THEN 'Development (CoCo)'
      WHEN service_type = 'WAREHOUSE_METERING' THEN 'Warehouse'
      WHEN service_type = 'SNOWPARK_CONTAINER_SERVICES' THEN 'App containers (Streamlit)'
      WHEN service_type ILIKE 'CORTEX%' OR service_type IN ('AI_SERVICES', 'SNOWFLAKE_COWORK', 'SNOWFLAKE_INTELLIGENCE')
        THEN 'AI (solution)'
      ELSE 'Serverless and other'
    END AS category,
    SUM(credits_billed) AS credits
  FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_DAILY_HISTORY
  WHERE usage_date >= DATE_TRUNC('month', CURRENT_DATE())
  GROUP BY 1
)
SELECT
  d.category,
  IFF(d.category = 'Warehouse', 'Resource monitor EV_DEMO_RM',
      IFF(d.category IN ('AI (solution)', 'Development (CoCo)'), 'AI quota + AI budget', 'None')) AS guardrail,
  ROUND(d.credits, 3) AS credits_mtd,
  ROUND(d.credits * p.value, 2) AS usd_mtd,
  ROUND(d.credits / DAY(CURRENT_DATE()) * DAY(LAST_DAY(CURRENT_DATE())), 2) AS credits_projected,
  ROUND(d.credits / DAY(CURRENT_DATE()) * DAY(LAST_DAY(CURRENT_DATE())) * p.value, 2) AS usd_projected
FROM d
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p;

-- Warehouse: queries of the run's tasks and their children (DT refreshes);
-- DMFs: serverless measurements in the run's hours (estimate, hourly granularity)
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_PER_LOAD
COMMENT = 'Credits/USD per Task DAG run: warehouse (task queries) + DMF measurements around the run (estimate).'
AS
WITH tq AS (
  SELECT graph_run_group_id, query_id
  FROM SNOWFLAKE.ACCOUNT_USAGE.TASK_HISTORY
  WHERE database_name = 'EV_DEMO' AND query_id IS NOT NULL
),
wh AS (
  SELECT tq.graph_run_group_id, SUM(q.credits_attributed_compute + COALESCE(q.credits_used_query_acceleration, 0)) AS credits
  FROM tq
  JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY q
    ON q.root_query_id = tq.query_id OR q.query_id = tq.query_id
  GROUP BY 1
),
dmf AS (
  SELECT r.graph_run_group_id, SUM(d.credits_used) AS credits
  FROM EV_DEMO.OPS.PIPELINE_RUNS r
  JOIN SNOWFLAKE.ACCOUNT_USAGE.DATA_QUALITY_MONITORING_USAGE_HISTORY d
    ON d.database_name = 'EV_DEMO'
   AND d.start_time >= DATE_TRUNC('hour', r.started_at)
   AND d.start_time < DATEADD('hour', 2, DATE_TRUNC('hour', r.finished_at))
  GROUP BY 1
)
SELECT
  r.started_at, r.status, r.files_loaded, r.bronze_rows,
  ROUND(COALESCE(wh.credits, 0), 4) AS warehouse_credits,
  ROUND(COALESCE(dmf.credits, 0), 4) AS dmf_credits,
  ROUND(COALESCE(wh.credits, 0) + COALESCE(dmf.credits, 0), 4) AS total_credits,
  ROUND((COALESCE(wh.credits, 0) + COALESCE(dmf.credits, 0)) * p.value, 2) AS usd
FROM EV_DEMO.OPS.PIPELINE_RUNS r
LEFT JOIN wh USING (graph_run_group_id)
LEFT JOIN dmf USING (graph_run_group_id)
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p;

-- App queries and agent calls run as Snowflake-managed STPLATSTREAMLIT* service users:
-- grouped as the app (they cannot be tagged or named in a quota)
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_COST_BY_USER
COMMENT = 'Monthly credits/USD per user and category (warehouse, AI, CoCo as development), last 3 months.'
AS
WITH u AS (
  SELECT start_time::TIMESTAMP_LTZ AS t, user_name, 'Warehouse' AS category, credits_attributed_compute AS credits
  FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
  UNION ALL
  SELECT usage_time::TIMESTAMP_LTZ, user_name, 'Development (CoCo)', token_credits
  FROM SNOWFLAKE.ACCOUNT_USAGE.SNOWFLAKE_COCO_USAGE_HISTORY
  UNION ALL
  SELECT start_time::TIMESTAMP_LTZ, user_name, 'AI - Cortex Agent', token_credits
  FROM SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AGENT_USAGE_HISTORY
  UNION ALL
  SELECT start_time::TIMESTAMP_LTZ, user_name, 'AI - CoWork', token_credits
  FROM SNOWFLAKE.ACCOUNT_USAGE.SNOWFLAKE_COWORK_USAGE_HISTORY
  UNION ALL
  -- Only USER_ID in this view (ACCOUNT_USAGE.USERS is not granted to EV_ENGINEER)
  SELECT start_time::TIMESTAMP_LTZ, 'user_id ' || user_id, 'AI - AI Functions', credits
  FROM SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AI_FUNCTIONS_USAGE_HISTORY
)
SELECT
  DATE_TRUNC('month', u.t)::DATE AS usage_month,
  CASE
    WHEN u.user_name ILIKE 'STPLATSTREAMLIT%' THEN 'EV_INSIGHTS_APP (service users)'
    WHEN u.user_name = 'SYSTEM' THEN 'Pipeline (SYSTEM: tasks, DTs)'
    ELSE COALESCE(u.user_name, '(unknown)')
  END AS user_group,
  u.category,
  ROUND(SUM(COALESCE(u.credits, 0)), 3) AS credits,
  ROUND(SUM(COALESCE(u.credits, 0)) * MAX(p.value), 2) AS usd
FROM u
CROSS JOIN (SELECT value FROM EV_DEMO.OPS.COST_PARAMS WHERE param = 'CREDIT_PRICE_USD') p
WHERE u.t >= DATEADD('month', -2, DATE_TRUNC('month', CURRENT_DATE()))
GROUP BY 1, 2, 3;

SELECT * FROM EV_DEMO.OPS.V_COST_SUMMARY ORDER BY kind, usd DESC NULLS LAST, amount DESC;
SELECT item, SUM(requests) AS requests, SUM(credits) AS credits, SUM(usd) AS usd
FROM EV_DEMO.OPS.V_COST_CORTEX_AI GROUP BY 1 ORDER BY usd DESC;
