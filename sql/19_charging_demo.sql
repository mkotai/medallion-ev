--!jinja
-- =============================================================================
-- sql/19_charging_demo.sql — Live-demo controls for the charging stations CDC (app tab 8)
--   OPS.SP_OPENFLOW_STATUS()        read-only wrapper of SP_OPENFLOW_SET_STATE('STATUS') for the app
--                                   (the app runs as EV_ENGINEER; SET_STATE can also suspend/resume)
--   OPS.SP_DEMO_AFDC_CHANGE(mode)   'SIMULATE': AFDC load with a fictitious future date -> another
--                                   random 97-99% sample -> inserts and deletes reach Postgres, then
--                                   Openflow -> Bronze (~1 min) -> Silver/Gold (<= 15 min).
--                                   'RESTORE': load with today's date (back to the day's sample).
--                                   Refused outside the Openflow window (runtime suspended).
-- Role: ACCOUNTADMIN (status wrapper), then EV_ENGINEER. Requires steps 15-16.
-- Run through deploy.sql (Jinja: warehouse, openflow_enabled, charging_enabled).
-- =============================================================================
{% set enabled = (openflow_enabled | default('true')) | lower == 'true'
                 and (charging_enabled | default('true')) | lower == 'true' %}
{% if enabled %}
USE ROLE ACCOUNTADMIN;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_OPENFLOW_STATUS()
RETURNS VARCHAR
LANGUAGE SQL
COMMENT = 'Read-only: runtime, connector and Postgres state of the charging CDC (for the app). [EV_DEMO]'
EXECUTE AS OWNER
AS
$$
BEGIN
  CALL EV_DEMO.OPS.SP_OPENFLOW_SET_STATE('STATUS');
  RETURN (SELECT MAX($1) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
END;
$$;
GRANT USAGE ON PROCEDURE EV_DEMO.OPS.SP_OPENFLOW_STATUS() TO ROLE EV_ENGINEER;

USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_DEMO_AFDC_CHANGE(P_MODE VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
COMMENT = 'Demo: SIMULATE = AFDC load with a fictitious future date (new random sample -> CDC inserts/deletes); RESTORE = load with today''s date. Refused outside the Openflow window.'
EXECUTE AS OWNER
AS
$$
DECLARE
  aid VARCHAR DEFAULT UUID_STRING();
  mode VARCHAR DEFAULT UPPER(P_MODE);
  win_on VARCHAR;
  w_start NUMBER;
  w_end NUMBER;
  w_tz VARCHAR;
  hr NUMBER;
  load_date DATE;
  res VARIANT;
  st VARCHAR;
BEGIN
  IF (mode NOT IN ('SIMULATE', 'RESTORE')) THEN
    RETURN OBJECT_CONSTRUCT('status', 'REFUSED', 'reason', 'mode must be SIMULATE or RESTORE');
  END IF;
  SELECT MAX(IFF(key = 'openflow_window_enabled', value, NULL)),
         MAX(IFF(key = 'openflow_window_start', value, NULL))::NUMBER,
         MAX(IFF(key = 'openflow_window_end', value, NULL))::NUMBER,
         MAX(IFF(key = 'openflow_window_tz', value, NULL))
    INTO :win_on, :w_start, :w_end, :w_tz FROM EV_DEMO.OPS.DEPLOY_CONFIG;
  hr := HOUR(CONVERT_TIMEZONE(COALESCE(w_tz, 'America/Sao_Paulo'), CURRENT_TIMESTAMP()));
  IF (COALESCE(win_on, 'false') = 'true' AND NOT (hr >= w_start AND hr < w_end)) THEN
    INSERT INTO EV_DEMO.OPS.DEMO_ACTIONS (action_id, action, finished_at, status, detail)
      SELECT :aid, 'AFDC_' || :mode, CURRENT_TIMESTAMP(), 'REFUSED', OBJECT_CONSTRUCT('hour', :hr, 'tz', :w_tz);
    RETURN OBJECT_CONSTRUCT('status', 'REFUSED', 'action_id', aid,
             'reason', 'Outside the Openflow window ' || w_start || 'h-' || w_end || 'h ' || w_tz || ' (runtime suspended)');
  END IF;
  -- Simulated date far in the future: never equals a real daily load, so the next day is not affected
  load_date := IFF(mode = 'SIMULATE', DATEADD('day', UNIFORM(3650, 7300, RANDOM()), CURRENT_DATE()), CURRENT_DATE());
  INSERT INTO EV_DEMO.OPS.DEMO_ACTIONS (action_id, action, status, detail)
    SELECT :aid, 'AFDC_' || :mode, 'STARTED', OBJECT_CONSTRUCT('load_date', :load_date);
  CALL EV_DEMO.BRONZE.SP_LOAD_AFDC_TO_PG(:load_date);
  SELECT MAX($1) INTO :res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  st := res:status::VARCHAR;
  UPDATE EV_DEMO.OPS.DEMO_ACTIONS SET finished_at = CURRENT_TIMESTAMP(), status = :st, detail = :res
    WHERE action_id = :aid;
  RETURN OBJECT_INSERT(res, 'action_id', aid);
END;
$$;

SHOW PROCEDURES LIKE 'SP_%' IN SCHEMA EV_DEMO.OPS;
{% else %}
SELECT 'Step 19 skipped: openflow_enabled or charging_enabled is false' AS status;
{% endif %}
