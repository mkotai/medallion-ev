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

SELECT * FROM EV_DEMO.OPS.V_COST_SUMMARY ORDER BY kind, usd DESC NULLS LAST, amount DESC;
SELECT item, SUM(requests) AS requests, SUM(credits) AS credits, SUM(usd) AS usd
FROM EV_DEMO.OPS.V_COST_CORTEX_AI GROUP BY 1 ORDER BY usd DESC;
