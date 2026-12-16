--!jinja
-- =============================================================================
-- sql/04_orchestration.sql
-- Event-driven orchestration: landing-stage upload -> Task DAG
--   (ingest -> refresh Silver/Gold leaves -> finalizer).
-- Role: EV_ENGINEER. Re-runnable.
-- Run through deploy.sql (Jinja template: values come from its config block).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

-- -----------------------------------------------------------------------------
-- 1. Upload event: directory table AUTO_REFRESH + stream on the stage
--    Internal-stage AUTO_REFRESH is Open Preview and AWS-only: enabled only when
--    the account runs on AWS. Observed latency upload -> stream: ~1-2.5 min.
--    On GCP/Azure the event comes from an explicit ALTER STAGE ... REFRESH (the
--    demo load procedure in 09 and 13_demo_baseline already do it).
-- -----------------------------------------------------------------------------
-- No RETURN in top-level blocks: under EXECUTE IMMEDIATE FROM it ends the whole file.
BEGIN
  IF (CONTAINS(CURRENT_REGION(), 'AWS_')) THEN
    ALTER STAGE EV_DEMO.RAW.EV_LANDING SET DIRECTORY = (AUTO_REFRESH = TRUE);
  END IF;
END;

CREATE STREAM IF NOT EXISTS EV_DEMO.RAW.EV_LANDING_FILES_STREAM
  ON STAGE EV_DEMO.RAW.EV_LANDING
  COMMENT = 'New/changed files in the landing stage (directory table, AUTO_REFRESH). Triggers OPS.T_INGEST.';

-- Check
DESC STAGE EV_DEMO.RAW.EV_LANDING;
SELECT SYSTEM$STREAM_HAS_DATA('EV_DEMO.RAW.EV_LANDING_FILES_STREAM') AS has_data;

-- -----------------------------------------------------------------------------
-- 2. Task DAG
--    T_INGEST (root, stream-triggered or EXECUTE TASK)
--      -> T_REFRESH_SILVER (quarantine leaf) | T_REFRESH_GOLD (7 Gold leaves)
--      finalizer T_FINALIZE (reconciliation + run log; fails on mismatch)
--    Children run only when the root loaded >= 1 file (predecessor return value).
--    Warehouse tasks (not serverless) so compute stays under EV_DEMO_RM.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS EV_DEMO.OPS.LANDING_EVENTS (
  relative_path      VARCHAR,
  size               NUMBER,
  md5                VARCHAR,
  action             VARCHAR,
  last_modified      TIMESTAMP_TZ,
  graph_run_group_id VARCHAR,
  consumed_at        TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Landing-stage file events consumed from RAW.EV_LANDING_FILES_STREAM by OPS.T_INGEST.';

CREATE TABLE IF NOT EXISTS EV_DEMO.OPS.PIPELINE_RUNS (
  graph_run_group_id VARCHAR,
  started_at         TIMESTAMP_LTZ,
  finished_at        TIMESTAMP_LTZ,
  files_loaded       NUMBER,
  failed_tasks       ARRAY,
  bronze_rows        NUMBER,
  silver_rows        NUMBER,
  excluded_rows      NUMBER,
  critical_violations NUMBER,
  gold_fact_rows     NUMBER,
  gold_agg_vehicles  NUMBER,
  reconciliation_ok  BOOLEAN,
  status             VARCHAR
)
COMMENT = 'One row per Task DAG run, written by OPS.T_FINALIZE.';

-- Suspend the root before (re)defining the graph
ALTER TASK IF EXISTS EV_DEMO.OPS.T_INGEST SUSPEND;

CREATE OR ALTER TASK EV_DEMO.OPS.T_INGEST
  WAREHOUSE = {{ warehouse }}
  OVERLAP_POLICY = NO_OVERLAP
  SUSPEND_TASK_AFTER_NUM_FAILURES = 3
  TASK_AUTO_RETRY_ATTEMPTS = 1
  USER_TASK_TIMEOUT_MS = 1800000
  COMMENT = 'Root: consume landing events and ingest new Socrata files into Bronze. Returns #files loaded.'
  WHEN SYSTEM$STREAM_HAS_DATA('EV_DEMO.RAW.EV_LANDING_FILES_STREAM')
AS
BEGIN
  -- Ingest first, consume the stream last: if ingestion fails the events stay in the
  -- stream and the task re-triggers (until SUSPEND_TASK_AFTER_NUM_FAILURES).
  -- Trade-off: a file landing during the run is consumed without being listed; the
  -- idempotent procedure loads it on the next event or manual run.
  LET result VARIANT;
  CALL EV_DEMO.BRONZE.SP_INGEST_SOCRATA('ev_population/') INTO :result;
  INSERT INTO EV_DEMO.OPS.LANDING_EVENTS (relative_path, size, md5, action, last_modified, graph_run_group_id)
    SELECT relative_path, size, md5, metadata$action, last_modified,
           SYSTEM$TASK_RUNTIME_INFO('CURRENT_TASK_GRAPH_RUN_GROUP_ID')
    FROM EV_DEMO.RAW.EV_LANDING_FILES_STREAM;
  LET n VARCHAR := ARRAY_SIZE(GET(result, 'loaded'))::VARCHAR;
  -- SYSTEM$SET_RETURN_VALUE accepts a constant or plain bind variable, not an expression
  CALL SYSTEM$SET_RETURN_VALUE(:n);
END;

CREATE OR ALTER TASK EV_DEMO.OPS.T_REFRESH_SILVER
  WAREHOUSE = {{ warehouse }}
  USER_TASK_TIMEOUT_MS = 1800000
  COMMENT = 'Refresh Silver leaf (quarantine); EV_VEHICLE refreshes upstream as needed.'
  AFTER EV_DEMO.OPS.T_INGEST
  WHEN SYSTEM$GET_PREDECESSOR_RETURN_VALUE('T_INGEST')::NUMBER > 0
AS
  ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_QUARANTINE REFRESH;

CREATE OR ALTER TASK EV_DEMO.OPS.T_REFRESH_GOLD
  WAREHOUSE = {{ warehouse }}
  USER_TASK_TIMEOUT_MS = 1800000
  COMMENT = 'Refresh the 7 Gold leaves (dbt Dynamic Tables); Silver refreshes upstream as needed.'
  AFTER EV_DEMO.OPS.T_INGEST
  WHEN SYSTEM$GET_PREDECESSOR_RETURN_VALUE('T_INGEST')::NUMBER > 0
AS
BEGIN
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_MODEL REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_GEOGRAPHY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_UTILITY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_SNAPSHOT REFRESH;
END;

CREATE OR ALTER TASK EV_DEMO.OPS.T_FINALIZE
  WAREHOUSE = {{ warehouse }}
  USER_TASK_TIMEOUT_MS = 600000
  COMMENT = 'Finalizer: reconcile Bronze/Silver/Gold, log the run, fail on mismatch.'
  FINALIZE = EV_DEMO.OPS.T_INGEST
AS
DECLARE
  reconciliation_failed EXCEPTION (-20001, 'EV pipeline reconciliation failed; see EV_DEMO.OPS.PIPELINE_RUNS');
BEGIN
  LET run_id VARCHAR := SYSTEM$TASK_RUNTIME_INFO('CURRENT_TASK_GRAPH_RUN_GROUP_ID');
  -- Idempotent: an automatic retry of the graph re-runs the finalizer for the same run id
  DELETE FROM EV_DEMO.OPS.PIPELINE_RUNS WHERE graph_run_group_id = :run_id;
  INSERT INTO EV_DEMO.OPS.PIPELINE_RUNS
  WITH hist AS (
    SELECT name, state, return_value, scheduled_time
    FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.TASK_HISTORY(RESULT_LIMIT => 1000))
    WHERE graph_run_group_id = :run_id AND database_name = 'EV_DEMO'
  ),
  c AS (
    SELECT
      (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS) AS bronze_rows,
      (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE) AS silver_rows,
      (SELECT COUNT(DISTINCT load_id, row_num) FROM EV_DEMO.SILVER.EV_QUARANTINE WHERE excluded_from_silver) AS excluded_rows,
      (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_QUARANTINE WHERE severity = 'CRITICAL') AS critical_violations,
      (SELECT COUNT(*) FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION) AS gold_fact_rows,
      (SELECT COALESCE(SUM(vehicles), 0) FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY) AS gold_agg_vehicles
  )
  SELECT
    :run_id,
    (SELECT MIN(scheduled_time) FROM hist),
    CURRENT_TIMESTAMP(),
    (SELECT TRY_TO_NUMBER(MAX(return_value)) FROM hist WHERE name = 'T_INGEST'),
    (SELECT ARRAY_AGG(name) FROM hist WHERE state = 'FAILED'),
    bronze_rows, silver_rows, excluded_rows, critical_violations, gold_fact_rows, gold_agg_vehicles,
    bronze_rows = silver_rows + excluded_rows AND silver_rows = gold_fact_rows AND gold_fact_rows = gold_agg_vehicles,
    IFF(bronze_rows = silver_rows + excluded_rows AND silver_rows = gold_fact_rows AND gold_fact_rows = gold_agg_vehicles
        AND (SELECT COUNT(*) FROM hist WHERE state = 'FAILED') = 0, 'OK', 'FAILED')
  FROM c;
  LET ok BOOLEAN := (SELECT BOOLAND_AGG(status = 'OK') FROM EV_DEMO.OPS.PIPELINE_RUNS WHERE graph_run_group_id = :run_id);
  IF (NOT ok) THEN
    RAISE reconciliation_failed;
  END IF;
END;

-- Resume children and finalizer first, root last
ALTER TASK EV_DEMO.OPS.T_REFRESH_SILVER RESUME;
ALTER TASK EV_DEMO.OPS.T_REFRESH_GOLD RESUME;
ALTER TASK EV_DEMO.OPS.T_FINALIZE RESUME;
ALTER TASK EV_DEMO.OPS.T_INGEST RESUME;

-- Manual run (demo): EXECUTE TASK EV_DEMO.OPS.T_INGEST AWAIT;
--   EXECUTE TASK honours the WHEN clause: with an empty stream the root is SKIPPED
--   (no-op, no cost). It cannot be forced: task conditions only accept
--   SYSTEM$STREAM_HAS_DATA / GET_PREDECESSOR_RETURN_VALUE / PREDECESSORS_STATE /
--   TASK_COMPLETION_STATE (tested GET_TASK_GRAPH_CONFIG: rejected). The manual run
--   therefore means "process pending files now" instead of waiting for the trigger.
SHOW TASKS IN SCHEMA EV_DEMO.OPS;
