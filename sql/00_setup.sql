-- =============================================================================
-- 00_setup.sql — EV_DEMO foundation: roles, database, schemas, cost guardrails
-- Idempotent: safe to re-run.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Roles (ACCOUNTADMIN only for account-level objects)
--    EV_ENGINEER: owns and runs the pipeline
--    EV_ANALYST : read-only consumer of GOLD / SEMANTIC / SHARE_VIEWS
-- -----------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;

CREATE ROLE IF NOT EXISTS EV_ENGINEER COMMENT = 'EV demo: pipeline owner (build/run)';
CREATE ROLE IF NOT EXISTS EV_ANALYST COMMENT = 'EV demo: read-only business consumer';

GRANT ROLE EV_ANALYST TO ROLE EV_ENGINEER;  -- engineer inherits analyst view
GRANT ROLE EV_ENGINEER TO ROLE SYSADMIN;    -- keep hierarchy under SYSADMIN

GRANT ROLE EV_ENGINEER TO USER "marlon.kotai";
GRANT ROLE EV_ANALYST TO USER "marlon.kotai";

-- -----------------------------------------------------------------------------
-- 2. Compute: COMPUTE_WH is an ADAPTIVE warehouse (no size / auto_suspend to
--    tune; per-query billing). Cost control = resource monitor + metering views.
-- -----------------------------------------------------------------------------
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE EV_ENGINEER;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE EV_ANALYST;

-- Quota raised from 10 to 20 on 2026-12-13 (10 was reached during development
-- and suspended COMPUTE_WH, as designed). IF NOT EXISTS keeps an existing monitor:
-- on an existing account apply ALTER RESOURCE MONITOR EV_DEMO_RM SET CREDIT_QUOTA = 20.
CREATE RESOURCE MONITOR IF NOT EXISTS EV_DEMO_RM
  WITH CREDIT_QUOTA = 20
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS
    ON 75 PERCENT DO NOTIFY
    ON 100 PERCENT DO SUSPEND;

ALTER WAREHOUSE COMPUTE_WH SET RESOURCE_MONITOR = EV_DEMO_RM;

-- -----------------------------------------------------------------------------
-- 3. Database owned by EV_ENGINEER
-- -----------------------------------------------------------------------------
GRANT CREATE DATABASE ON ACCOUNT TO ROLE EV_ENGINEER;
GRANT EXECUTE TASK ON ACCOUNT TO ROLE EV_ENGINEER;
GRANT EXECUTE MANAGED TASK ON ACCOUNT TO ROLE EV_ENGINEER;
GRANT EXECUTE ALERT ON ACCOUNT TO ROLE EV_ENGINEER;
GRANT EXECUTE MANAGED ALERT ON ACCOUNT TO ROLE EV_ENGINEER;
GRANT DATABASE ROLE SNOWFLAKE.DATA_METRIC_USER TO ROLE EV_ENGINEER;
GRANT EXECUTE DATA METRIC FUNCTION ON ACCOUNT TO ROLE EV_ENGINEER;
-- Read DMF results/expectation status (SNOWFLAKE.LOCAL.DATA_QUALITY_MONITORING_*)
GRANT APPLICATION ROLE SNOWFLAKE.DATA_QUALITY_MONITORING_VIEWER TO ROLE EV_ENGINEER;
-- Cost views (OPS.V_COST_*): read SNOWFLAKE.ACCOUNT_USAGE usage/metering views.
-- GOVERNANCE_VIEWER (QUERY_HISTORY) deliberately not granted: it exposes every
-- user's query text, beyond what the cost views need.
GRANT DATABASE ROLE SNOWFLAKE.USAGE_VIEWER TO ROLE EV_ENGINEER;
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_USER TO ROLE EV_ENGINEER;
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_USER TO ROLE EV_ANALYST;

USE ROLE EV_ENGINEER;
USE WAREHOUSE COMPUTE_WH;

CREATE DATABASE IF NOT EXISTS EV_DEMO
  DATA_RETENTION_TIME_IN_DAYS = 1
  COMMENT = 'EV Population medallion demo (Snowflake PSE panel)';

-- -----------------------------------------------------------------------------
-- 4. Schemas (separation of concerns)
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS EV_DEMO.RAW          COMMENT = 'Landing: stages, file formats, Openflow targets';
CREATE SCHEMA IF NOT EXISTS EV_DEMO.BRONZE       COMMENT = 'Raw records by fieldName + file registry (append-only, Snowpark ingestion)';
CREATE SCHEMA IF NOT EXISTS EV_DEMO.SILVER       COMMENT = 'Typed, cleansed, deduplicated (Iceberg on GCS for external engines) + quarantine';
CREATE SCHEMA IF NOT EXISTS EV_DEMO.GOLD         COMMENT = 'Star schema + business aggregates (dbt / DT)';
CREATE SCHEMA IF NOT EXISTS EV_DEMO.SEMANTIC     COMMENT = 'Semantic views, Cortex Agent, Streamlit apps';
CREATE SCHEMA IF NOT EXISTS EV_DEMO.GOVERNANCE   COMMENT = 'Tags, masking / row access policies, custom DMFs';
CREATE SCHEMA IF NOT EXISTS EV_DEMO.OPS          COMMENT = 'Tasks, DQ results, reconciliation, alerts, cost views';
CREATE SCHEMA IF NOT EXISTS EV_DEMO.SHARE_VIEWS  COMMENT = 'Secure views = contract exposed via shares/listings';

-- Time Travel per layer (Enterprise edition; DB default = 1 day)
--   BRONZE 35: reprocessing source; monthly arrivals -> covers a full cycle to
--              recover a bad load and protects incremental consumers (DT/streams).
--   SILVER  7: Iceberg on GCS keeps older snapshots/files (billed by GCP);
--              rebuildable from Bronze, so one week is enough.
--   GOLD    1: rebuildable from Silver.
--   OPS/GOVERNANCE 7: audit logs, DQ history, policies.
ALTER SCHEMA EV_DEMO.RAW        SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER SCHEMA EV_DEMO.BRONZE     SET DATA_RETENTION_TIME_IN_DAYS = 35;
ALTER SCHEMA EV_DEMO.SILVER     SET DATA_RETENTION_TIME_IN_DAYS = 7;
ALTER SCHEMA EV_DEMO.GOLD       SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER SCHEMA EV_DEMO.OPS        SET DATA_RETENTION_TIME_IN_DAYS = 7;
ALTER SCHEMA EV_DEMO.GOVERNANCE SET DATA_RETENTION_TIME_IN_DAYS = 7;

-- -----------------------------------------------------------------------------
-- 5. Analyst access (current + future objects, consumption layers only)
-- -----------------------------------------------------------------------------
GRANT USAGE ON DATABASE EV_DEMO TO ROLE EV_ANALYST;

GRANT USAGE ON SCHEMA EV_DEMO.GOLD        TO ROLE EV_ANALYST;
GRANT USAGE ON SCHEMA EV_DEMO.SEMANTIC    TO ROLE EV_ANALYST;
GRANT USAGE ON SCHEMA EV_DEMO.SHARE_VIEWS TO ROLE EV_ANALYST;

-- Future grants require MANAGE GRANTS (non-managed-access schemas)
USE ROLE ACCOUNTADMIN;
GRANT SELECT ON FUTURE TABLES         IN SCHEMA EV_DEMO.GOLD        TO ROLE EV_ANALYST;
GRANT SELECT ON FUTURE DYNAMIC TABLES IN SCHEMA EV_DEMO.GOLD        TO ROLE EV_ANALYST;
GRANT SELECT ON FUTURE VIEWS          IN SCHEMA EV_DEMO.GOLD        TO ROLE EV_ANALYST;
GRANT SELECT ON FUTURE VIEWS          IN SCHEMA EV_DEMO.SHARE_VIEWS TO ROLE EV_ANALYST;
GRANT SELECT ON FUTURE SEMANTIC VIEWS IN SCHEMA EV_DEMO.SEMANTIC    TO ROLE EV_ANALYST;
GRANT USAGE  ON FUTURE STREAMLITS     IN SCHEMA EV_DEMO.SEMANTIC    TO ROLE EV_ANALYST;

-- -----------------------------------------------------------------------------
-- 6. Governance tags (cost allocation + classification)
-- -----------------------------------------------------------------------------
USE ROLE EV_ENGINEER;
CREATE TAG IF NOT EXISTS EV_DEMO.GOVERNANCE.LAYER
  ALLOWED_VALUES 'landing', 'bronze', 'silver', 'gold', 'semantic', 'platform'
  COMMENT = 'Medallion layer';
CREATE TAG IF NOT EXISTS EV_DEMO.GOVERNANCE.PII
  ALLOWED_VALUES 'none', 'quasi_identifier', 'identifier'
  COMMENT = 'PII classification for masking';

ALTER SCHEMA EV_DEMO.RAW          SET TAG EV_DEMO.GOVERNANCE.LAYER = 'landing';
ALTER SCHEMA EV_DEMO.BRONZE       SET TAG EV_DEMO.GOVERNANCE.LAYER = 'bronze';
ALTER SCHEMA EV_DEMO.SILVER       SET TAG EV_DEMO.GOVERNANCE.LAYER = 'silver';
ALTER SCHEMA EV_DEMO.GOLD         SET TAG EV_DEMO.GOVERNANCE.LAYER = 'gold';
ALTER SCHEMA EV_DEMO.SHARE_VIEWS  SET TAG EV_DEMO.GOVERNANCE.LAYER = 'gold';
ALTER SCHEMA EV_DEMO.SEMANTIC     SET TAG EV_DEMO.GOVERNANCE.LAYER = 'semantic';
ALTER SCHEMA EV_DEMO.GOVERNANCE   SET TAG EV_DEMO.GOVERNANCE.LAYER = 'platform';
ALTER SCHEMA EV_DEMO.OPS          SET TAG EV_DEMO.GOVERNANCE.LAYER = 'platform';

-- -----------------------------------------------------------------------------
-- 7. Validation
-- -----------------------------------------------------------------------------
-- Secondary roles must be off, otherwise ACCOUNTADMIN leaks into the session
-- and the analyst appears to see every schema.
USE ROLE EV_ANALYST;
USE SECONDARY ROLES NONE;
SELECT SCHEMA_NAME FROM EV_DEMO.INFORMATION_SCHEMA.SCHEMATA
WHERE SCHEMA_NAME <> 'INFORMATION_SCHEMA';  -- expect GOLD, SEMANTIC, SHARE_VIEWS
USE SECONDARY ROLES ALL;
