--!jinja
-- =============================================================================
-- sql/05_dq_monitoring.sql
-- Continuous data quality with Data Metric Functions (DMFs) + expectations.
-- Complements: quarantine (row-level, before Silver) and dbt tests (build-time).
-- Schedule TRIGGER_ON_CHANGES: metrics run after each change (monthly load),
-- no fixed-interval cost. DMF compute is serverless (outside EV_DEMO_RM).
-- Results: SNOWFLAKE.LOCAL.DATA_QUALITY_MONITORING_RESULTS -> OPS.V_DQ_RESULTS.
-- Role: EV_ENGINEER. Re-runnable (drops existing associations before adding).
-- Run through deploy.sql (Jinja template: values come from its config block).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

-- -----------------------------------------------------------------------------
-- 1. Custom DMFs (GOVERNANCE)
-- -----------------------------------------------------------------------------
CREATE DATA METRIC FUNCTION IF NOT EXISTS EV_DEMO.GOVERNANCE.DMF_DUPLICATE_KEY_2(
  arg_t TABLE(arg_k1 NUMBER, arg_k2 DATE)
)
RETURNS NUMBER
COMMENT = 'Rows minus distinct (k1, k2): duplicates on a composite key.'
AS
$$
  SELECT COUNT(*) - COUNT(DISTINCT arg_k1, arg_k2) FROM arg_t
$$;

CREATE DATA METRIC FUNCTION IF NOT EXISTS EV_DEMO.GOVERNANCE.DMF_CRITICAL_COUNT(
  arg_t TABLE(arg_severity VARCHAR)
)
RETURNS NUMBER
COMMENT = 'Quarantine violations with severity CRITICAL.'
AS
$$
  SELECT COUNT_IF(arg_severity = 'CRITICAL') FROM arg_t
$$;

CREATE DATA METRIC FUNCTION IF NOT EXISTS EV_DEMO.GOVERNANCE.DMF_AGG_MINUS_FACT(
  arg_agg TABLE(arg_vehicles NUMBER),
  arg_fact TABLE(arg_key VARCHAR)
)
RETURNS NUMBER
COMMENT = 'SUM(aggregate vehicles) minus fact rows; 0 when the aggregate reconciles.'
AS
$$
  SELECT COALESCE((SELECT SUM(arg_vehicles) FROM arg_agg), 0) - (SELECT COUNT(*) FROM arg_fact)
$$;

-- -----------------------------------------------------------------------------
-- 2. Schedules (per object; applies to every DMF on it)
--    TRIGGER_ON_CHANGES on pipeline outputs: measured after each monthly load.
--    Bronze files uses a daily CRON: FRESHNESS must keep evaluating when loads
--    STOP, which TRIGGER_ON_CHANGES would never do.
-- -----------------------------------------------------------------------------
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE SET DATA_METRIC_SCHEDULE = 'TRIGGER_ON_CHANGES';
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_QUARANTINE SET DATA_METRIC_SCHEDULE = 'TRIGGER_ON_CHANGES';
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION SET DATA_METRIC_SCHEDULE = 'TRIGGER_ON_CHANGES';
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY SET DATA_METRIC_SCHEDULE = 'TRIGGER_ON_CHANGES';
ALTER TABLE EV_DEMO.BRONZE.EV_SOURCE_FILES SET DATA_METRIC_SCHEDULE = 'USING CRON 0 6 * * * America/Los_Angeles';

-- -----------------------------------------------------------------------------
-- 3. Associations + expectations
--    Re-running ADD for an existing association is a no-op (verified), so this
--    section is idempotent and keeps each association's history.
-- -----------------------------------------------------------------------------
-- Silver (Dynamic Iceberg Table)
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE
  ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.NULL_COUNT ON (dol_vehicle_id) EXPECTATION no_null_vehicle_id (VALUE = 0);
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE
  ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.NULL_COUNT ON (snapshot_date) EXPECTATION no_null_snapshot (VALUE = 0);
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE
  ADD DATA METRIC FUNCTION EV_DEMO.GOVERNANCE.DMF_DUPLICATE_KEY_2 ON (dol_vehicle_id, snapshot_date) EXPECTATION unique_key (VALUE = 0);
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE
  ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.ROW_COUNT ON () EXPECTATION not_empty (VALUE > 0);

-- Silver quarantine
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_QUARANTINE
  ADD DATA METRIC FUNCTION EV_DEMO.GOVERNANCE.DMF_CRITICAL_COUNT ON (severity) EXPECTATION no_critical (VALUE = 0);

-- Gold
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION
  ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.NULL_COUNT ON (model_key) EXPECTATION no_null_model_key (VALUE = 0);
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION
  ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.NULL_COUNT ON (geo_key) EXPECTATION no_null_geo_key (VALUE = 0);
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION
  ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.ROW_COUNT ON () EXPECTATION not_empty (VALUE > 0);
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY
  ADD DATA METRIC FUNCTION EV_DEMO.GOVERNANCE.DMF_AGG_MINUS_FACT
  ON (vehicles, TABLE(EV_DEMO.GOLD.FACT_EV_REGISTRATION(model_key))) EXPECTATION agg_reconciles (VALUE = 0);

-- Bronze freshness: seconds since last file load; monthly cadence -> 35 days
ALTER TABLE EV_DEMO.BRONZE.EV_SOURCE_FILES
  ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.FRESHNESS ON (loaded_at) EXPECTATION monthly_load (VALUE <= 3024000);

-- -----------------------------------------------------------------------------
-- 4. Latest measurement per expectation (source for the DQ alert, item 4)
--    Needs APPLICATION ROLE SNOWFLAKE.DATA_QUALITY_MONITORING_VIEWER (00_setup.sql).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_DQ_RESULTS
COMMENT = 'Latest DMF measurement per expectation on EV_DEMO objects, PASS/FAIL.'
AS
SELECT
  table_schema || '.' || table_name AS table_name,
  metric_database || '.' || metric_schema || '.' || metric_name AS metric,
  ARRAY_TO_STRING(argument_names, ', ') AS arguments,
  expectation_name,
  expectation_expression,
  value,
  IFF(expectation_violated, 'FAIL', 'PASS') AS status,
  measurement_time,
  change_commit_time
FROM SNOWFLAKE.LOCAL.DATA_QUALITY_MONITORING_EXPECTATION_STATUS
WHERE table_database = 'EV_DEMO'
QUALIFY ROW_NUMBER() OVER (PARTITION BY reference_id, expectation_id ORDER BY measurement_time DESC) = 1;

SELECT * FROM EV_DEMO.OPS.V_DQ_RESULTS ORDER BY status, table_name;
