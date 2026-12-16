--!jinja
-- =============================================================================
-- sql/09_demo_controls.sql
-- Demo controls for the Streamlit app (tab 1): live load of March/2023 and reset.
--   OPS.SP_DEMO_LOAD_MARCH()  : copy the staged March file into the landing stage
--                               and start the production Task DAG right away.
--   OPS.SP_DEMO_RESET_MARCH() : (after REMOVE of the landing file by the caller)
--                               remove March from Bronze and refresh the
--                               Silver/Gold leaves (incremental) back to Jan + Feb.
-- Both are owner's rights (EV_ENGINEER) and only touch snapshot 2023-03-31.
-- Role: EV_ENGINEER. Re-runnable.
-- Run through deploy.sql (Jinja template: values come from its config block).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

-- -----------------------------------------------------------------------------
-- 1. Staging stage (outside EV_LANDING: the landing stream watches the whole stage)
--    and the action log
-- -----------------------------------------------------------------------------
CREATE STAGE IF NOT EXISTS EV_DEMO.RAW.EV_DEMO_STAGING
  ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')
  COMMENT = 'Demo only: files staged for the live-load button (outside EV_LANDING so they do not trigger the DAG).';

-- One-time: put the March file in staging (from the Workspace repo)
COPY FILES INTO @EV_DEMO.RAW.EV_DEMO_STAGING/ev_population/
  FROM 'snow://workspace/USER$.PUBLIC."medallion-ev"/versions/live/Source/'
  FILES = ('ElectricVehiclePopulationData_2023-03.json');

CREATE TABLE IF NOT EXISTS EV_DEMO.OPS.DEMO_ACTIONS (
  action_id      VARCHAR DEFAULT UUID_STRING(),
  action         VARCHAR,
  requested_by   VARCHAR DEFAULT CURRENT_USER(),
  started_at     TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  finished_at    TIMESTAMP_LTZ,
  status         VARCHAR,
  detail         VARIANT
) COMMENT = 'Demo controls log: live March load / reset (OPS.SP_DEMO_*).';

-- -----------------------------------------------------------------------------
-- 2. Live load: copy + accelerated trigger (directory refresh + EXECUTE TASK)
--    The DAG is the production one (ingest -> refresh -> finalizer reconciliation).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_DEMO_LOAD_MARCH()
RETURNS VARIANT
LANGUAGE SQL
COMMENT = 'Demo: copy March/2023 into the landing stage and start the Task DAG now.'
EXECUTE AS OWNER
AS
$$
DECLARE
  aid VARCHAR DEFAULT UUID_STRING();
  in_bronze NUMBER;
  running NUMBER;
BEGIN
  SELECT COUNT(*) INTO :in_bronze FROM EV_DEMO.BRONZE.EV_SOURCE_FILES WHERE snapshot_date = '2023-03-31';
  SELECT COUNT(*) INTO :running
    FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.CURRENT_TASK_GRAPHS(ROOT_TASK_NAME => 'T_INGEST'))
    WHERE database_name = 'EV_DEMO' AND state = 'EXECUTING';
  IF (in_bronze > 0 OR running > 0) THEN
    INSERT INTO EV_DEMO.OPS.DEMO_ACTIONS (action_id, action, finished_at, status, detail)
      SELECT :aid, 'LOAD_MARCH', CURRENT_TIMESTAMP(), 'REFUSED',
             OBJECT_CONSTRUCT('march_in_bronze', :in_bronze, 'dag_running', :running);
    RETURN OBJECT_CONSTRUCT('status', 'REFUSED', 'action_id', aid,
                            'reason', IFF(in_bronze > 0, 'March already loaded', 'DAG running'));
  END IF;

  INSERT INTO EV_DEMO.OPS.DEMO_ACTIONS (action_id, action, status) VALUES (:aid, 'LOAD_MARCH', 'STARTED');

  COPY FILES INTO @EV_DEMO.RAW.EV_LANDING/ev_population/
    FROM @EV_DEMO.RAW.EV_DEMO_STAGING/ev_population/
    FILES = ('ElectricVehiclePopulationData_2023-03.json');
  -- Accelerated trigger: sync the directory table now (no AUTO_REFRESH wait) and run
  -- the root task; its WHEN (stream has data) is then already true.
  ALTER STAGE EV_DEMO.RAW.EV_LANDING REFRESH;
  EXECUTE TASK EV_DEMO.OPS.T_INGEST;

  UPDATE EV_DEMO.OPS.DEMO_ACTIONS SET finished_at = CURRENT_TIMESTAMP(), status = 'TRIGGERED'
    WHERE action_id = :aid;
  RETURN OBJECT_CONSTRUCT('status', 'TRIGGERED', 'action_id', aid);
END;
$$;

-- -----------------------------------------------------------------------------
-- 3. Reset: back to Jan + Feb without firing the DAG
--    Order matters: consume the landing DELETE event here, so the stream does not
--    start a DAG run against a Bronze that changes under it.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_DEMO_RESET_MARCH()
RETURNS VARIANT
LANGUAGE SQL
COMMENT = 'Demo: remove snapshot 2023-03-31 from landing/Bronze and refresh Silver/Gold incrementally.'
EXECUTE AS OWNER
AS
$$
DECLARE
  aid VARCHAR DEFAULT UUID_STRING();
  t0 TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP();
  running NUMBER;
  in_landing NUMBER;
  detail VARIANT;
  ok BOOLEAN;
BEGIN
  SELECT COUNT(*) INTO :running
    FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.CURRENT_TASK_GRAPHS(ROOT_TASK_NAME => 'T_INGEST'))
    WHERE database_name = 'EV_DEMO' AND state = 'EXECUTING';
  IF (running > 0) THEN
    INSERT INTO EV_DEMO.OPS.DEMO_ACTIONS (action_id, action, finished_at, status, detail)
      SELECT :aid, 'RESET_MARCH', CURRENT_TIMESTAMP(), 'REFUSED', OBJECT_CONSTRUCT('dag_running', :running);
    RETURN OBJECT_CONSTRUCT('status', 'REFUSED', 'action_id', aid, 'reason', 'DAG running');
  END IF;

  -- Pause the trigger: the stream-triggered root reacts within ~1 s to the DELETE event
  -- of the directory refresh below, and would reconcile a Bronze that is being changed
  -- (observed in cycle 1: DAG run FAILED). Resumed below, also on error.
  ALTER TASK EV_DEMO.OPS.T_INGEST SUSPEND;

  -- Landing: REMOVE is not supported inside stored procedures, so the caller removes
  -- the file first (see Usage); here we sync the directory and consume its event.
  ALTER STAGE EV_DEMO.RAW.EV_LANDING REFRESH;
  SELECT COUNT(*) INTO :in_landing FROM DIRECTORY(@EV_DEMO.RAW.EV_LANDING)
    WHERE relative_path = 'ev_population/ElectricVehiclePopulationData_2023-03.json';
  IF (in_landing > 0) THEN
    ALTER TASK EV_DEMO.OPS.T_INGEST RESUME;
    INSERT INTO EV_DEMO.OPS.DEMO_ACTIONS (action_id, action, finished_at, status, detail)
      SELECT :aid, 'RESET_MARCH', CURRENT_TIMESTAMP(), 'REFUSED', OBJECT_CONSTRUCT('march_in_landing', TRUE);
    RETURN OBJECT_CONSTRUCT('status', 'REFUSED', 'action_id', aid,
                            'reason', 'Remove the March file from EV_LANDING first');
  END IF;

  INSERT INTO EV_DEMO.OPS.DEMO_ACTIONS (action_id, action, status) VALUES (:aid, 'RESET_MARCH', 'STARTED');
  INSERT INTO EV_DEMO.OPS.LANDING_EVENTS (relative_path, size, md5, action, last_modified, graph_run_group_id)
    SELECT relative_path, size, md5, metadata$action, last_modified, 'DEMO_RESET:' || :aid
    FROM EV_DEMO.RAW.EV_LANDING_FILES_STREAM;

  -- Bronze: rows first, file row (commit marker) last
  DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS
    WHERE load_id IN (SELECT load_id FROM EV_DEMO.BRONZE.EV_SOURCE_FILES WHERE snapshot_date = '2023-03-31');
  DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_FILES WHERE snapshot_date = '2023-03-31';

  -- Silver/Gold leaves, same statements as T_REFRESH_SILVER / T_REFRESH_GOLD
  ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_QUARANTINE REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_MODEL REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_GEOGRAPHY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_UTILITY REFRESH;
  ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_SNAPSHOT REFRESH;

  ALTER TASK EV_DEMO.OPS.T_INGEST RESUME;

  -- Same reconciliation as T_FINALIZE + no March left + no FULL refresh since t0
  SELECT OBJECT_CONSTRUCT(
           'bronze_rows', b, 'silver_rows', s, 'excluded_rows', x, 'gold_fact_rows', f,
           'gold_agg_vehicles', a, 'snapshots', n, 'march_rows_left', m, 'full_refreshes', fr),
         b = s + x AND s = f AND f = a AND m = 0 AND fr = 0
    INTO :detail, :ok
    FROM (
      SELECT
        (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS) AS b,
        (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE) AS s,
        (SELECT COUNT(DISTINCT load_id, row_num) FROM EV_DEMO.SILVER.EV_QUARANTINE WHERE excluded_from_silver) AS x,
        (SELECT COUNT(*) FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION) AS f,
        (SELECT COALESCE(SUM(vehicles), 0) FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY) AS a,
        (SELECT COUNT(*) FROM EV_DEMO.GOLD.DIM_SNAPSHOT) AS n,
        (SELECT COUNT(*) FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION WHERE snapshot_date = '2023-03-31') AS m,
        (SELECT COUNT(*) FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
                  DATA_TIMESTAMP_START => :t0, RESULT_LIMIT => 1000))
          WHERE refresh_action = 'FULL') AS fr
    );

  UPDATE EV_DEMO.OPS.DEMO_ACTIONS
    SET finished_at = CURRENT_TIMESTAMP(), status = IFF(:ok, 'OK', 'FAILED'), detail = :detail
    WHERE action_id = :aid;
  RETURN OBJECT_INSERT(OBJECT_INSERT(detail, 'status', IFF(ok, 'OK', 'FAILED')), 'action_id', aid);
EXCEPTION
  WHEN OTHER THEN
    ALTER TASK EV_DEMO.OPS.T_INGEST RESUME;
    UPDATE EV_DEMO.OPS.DEMO_ACTIONS
      SET finished_at = CURRENT_TIMESTAMP(), status = 'FAILED',
          detail = OBJECT_CONSTRUCT('sqlcode', :sqlcode, 'sqlerrm', :sqlerrm)
      WHERE action_id = :aid;
    RAISE;
END;
$$;

-- -----------------------------------------------------------------------------
-- 4. Demo state for the app (one row)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW EV_DEMO.OPS.V_DEMO_STATE
  COMMENT = 'Demo controls state: is March in landing / Bronze / Gold, is the DAG running.'
AS
SELECT
  (SELECT COUNT(*) FROM DIRECTORY(@EV_DEMO.RAW.EV_LANDING)
    WHERE relative_path = 'ev_population/ElectricVehiclePopulationData_2023-03.json') > 0 AS march_in_landing,
  (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_FILES WHERE snapshot_date = '2023-03-31') > 0 AS march_in_bronze,
  (SELECT COUNT(*) FROM EV_DEMO.GOLD.DIM_SNAPSHOT WHERE snapshot_date = '2023-03-31') > 0 AS march_in_gold,
  (SELECT MAX(started_at) FROM EV_DEMO.OPS.DEMO_ACTIONS WHERE action = 'LOAD_MARCH' AND status = 'TRIGGERED') AS last_load_at,
  (SELECT MAX(started_at) FROM EV_DEMO.OPS.DEMO_ACTIONS WHERE action = 'RESET_MARCH' AND status = 'OK') AS last_reset_at;

-- Usage:
--   CALL EV_DEMO.OPS.SP_DEMO_LOAD_MARCH();   -- then watch OPS.PIPELINE_RUNS
--   REMOVE @EV_DEMO.RAW.EV_LANDING/ev_population/ElectricVehiclePopulationData_2023-03.json;
--   CALL EV_DEMO.OPS.SP_DEMO_RESET_MARCH();   -- REMOVE is not allowed inside procedures
--   SELECT * FROM EV_DEMO.OPS.V_DEMO_STATE;
