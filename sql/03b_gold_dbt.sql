--!jinja
-- =============================================================================
-- sql/03b_gold_dbt.sql — Gold layer (dbt) as a dbt project object
--   EV_DEMO.GOLD.DBT_EV: created from the Workspace on the first run, redeployed
--   (live version replaced) on later runs, then `dbt build` (models + 23 tests).
--   Gold models are incremental Dynamic Tables: an unchanged definition is a
--   no-op (on_configuration_change: apply), so re-runs do not rebuild data.
-- Role: EV_ENGINEER. Re-runnable.
-- Run through deploy.sql (Jinja template: warehouse, workspace, dbt_version).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

SHOW DBT PROJECTS LIKE 'DBT_EV' IN SCHEMA EV_DEMO.GOLD;
-- No RETURN in top-level blocks: under EXECUTE IMMEDIATE FROM it ends the whole file.
BEGIN
  LET n NUMBER := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (n = 0) THEN
    CREATE DBT PROJECT EV_DEMO.GOLD.DBT_EV
      FROM 'snow://workspace/{{ workspace }}/versions/live/dbt_ev'
      DBT_VERSION = '{{ dbt_version }}'
      DEFAULT_TARGET = 'dev'
      COMMENT = 'EV demo Gold layer (dbt_ev from the medallion-ev Workspace)';
  ELSE
    ALTER DBT PROJECT EV_DEMO.GOLD.DBT_EV
      DEPLOY FROM 'snow://workspace/{{ workspace }}/versions/live/dbt_ev';
  END IF;
END;

-- DBT_WAREHOUSE resolves to this session's warehouse (dbt_ev/env.yml)
EXECUTE DBT PROJECT EV_DEMO.GOLD.DBT_EV ARGS = 'build';

-- Stop the deploy when a model or test failed (the run status is read from the
-- execution history instead of relying on EXECUTE DBT PROJECT raising an error)
DECLARE
  dbt_failed EXCEPTION (-20041, 'dbt build of EV_DEMO.GOLD.DBT_EV did not succeed: see TABLE(EV_DEMO.INFORMATION_SCHEMA.DBT_PROJECT_EXECUTION_HISTORY()) for the run log.');
BEGIN
  LET st VARCHAR := (
    SELECT MAX_BY(state, query_start_time)
    FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DBT_PROJECT_EXECUTION_HISTORY())
    WHERE object_name = 'DBT_EV' AND schema_name = 'GOLD'
  );
  IF (COALESCE(st, '') <> 'SUCCESS') THEN
    RAISE dbt_failed;
  END IF;
END;
