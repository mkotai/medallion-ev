--!jinja
-- =============================================================================
-- sql/13_demo_baseline.sql — Demo baseline (Jan + Feb 2023) and readiness check
--   1. February/2023 arrives like any monthly file: landing stage -> Task DAG
--      (ingest -> Silver/Gold refresh -> finalizer reconciliation). Skipped when
--      already in Bronze. March stays staged for the live "Load March" button.
--   2. OPS.SP_DEMO_READINESS(): one row per check (PASS / WARN / FAIL); the last
--      statement of deploy.sql. Run it again before every demo.
-- Role: EV_ENGINEER (ACCOUNTADMIN for the final check, to also see listings).
-- Run through deploy.sql (Jinja template: warehouse, workspace).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

-- -----------------------------------------------------------------------------
-- 1. February baseline
-- -----------------------------------------------------------------------------
-- No RETURN in top-level blocks: under EXECUTE IMMEDIATE FROM it ends the whole file.
BEGIN
  LET feb NUMBER := (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_FILES WHERE snapshot_date = '2023-02-28');
  IF (feb = 0) THEN
    COPY FILES INTO @EV_DEMO.RAW.EV_LANDING/ev_population/
      FROM 'snow://workspace/{{ workspace }}/versions/live/Source/'
      FILES = ('ElectricVehiclePopulationData_2023-02.json');
    -- Same accelerated trigger as the demo button: sync the directory now, run the DAG
    ALTER STAGE EV_DEMO.RAW.EV_LANDING REFRESH;
    EXECUTE TASK EV_DEMO.OPS.T_INGEST AWAIT;
  END IF;
END;

-- -----------------------------------------------------------------------------
-- 2. Readiness check (caller's rights: SHOW sees what the calling role sees)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_DEMO_READINESS()
RETURNS TABLE (check_name VARCHAR, status VARCHAR, detail VARCHAR)
LANGUAGE SQL
COMMENT = 'Demo readiness: data baseline, reconciliation, pipeline objects, AI, app, sharing. One row per check.'
EXECUTE AS CALLER
AS
$$
DECLARE
  res ARRAY DEFAULT ARRAY_CONSTRUCT();
  n NUMBER;
  m NUMBER;
  txt VARCHAR;
  ts VARCHAR;
  consumer VARCHAR;
  rs RESULTSET;
BEGIN
  -- Data baseline: Jan + Feb in Gold, March not loaded yet
  SELECT LISTAGG(TO_VARCHAR(snapshot_date), ', ') WITHIN GROUP (ORDER BY snapshot_date),
         COUNT_IF(snapshot_date IN ('2023-01-31', '2023-02-28')),
         COUNT_IF(snapshot_date = '2023-03-31')
    INTO :txt, :n, :m
    FROM EV_DEMO.GOLD.DIM_SNAPSHOT;
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'SNAPSHOTS',
           's', IFF(n = 2 AND m = 0, 'PASS', IFF(n = 2, 'WARN', 'FAIL')),
           'd', COALESCE(txt, 'none') || IFF(m > 0, ' (March loaded: use Reset in the app before the demo)', '')));

  -- Reconciliation now: Bronze = Silver + excluded = Gold fact = Gold aggregate
  LET bronze NUMBER := (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS);
  LET silver NUMBER := (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE);
  LET excluded NUMBER := (SELECT COUNT(DISTINCT load_id, row_num) FROM EV_DEMO.SILVER.EV_QUARANTINE WHERE excluded_from_silver);
  LET gold_fact NUMBER := (SELECT COUNT(*) FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION);
  LET gold_agg NUMBER := (SELECT COALESCE(SUM(vehicles), 0) FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY);
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'RECONCILIATION',
           's', IFF(bronze = silver + excluded AND silver = gold_fact AND gold_fact = gold_agg, 'PASS', 'FAIL'),
           'd', 'bronze ' || bronze || ' = silver ' || silver || ' + excluded ' || excluded
                || ' | gold fact ' || gold_fact || ' | gold agg ' || gold_agg));

  SELECT MAX_BY(status, finished_at), MAX(finished_at)::VARCHAR INTO :txt, :ts FROM EV_DEMO.OPS.PIPELINE_RUNS;
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'LAST_DAG_RUN', 's', IFF(txt = 'OK', 'PASS', 'FAIL'),
           'd', COALESCE(txt, 'no run') || ' at ' || COALESCE(ts, '-')));

  -- March file staged for the live load button
  LIST @EV_DEMO.RAW.EV_DEMO_STAGING/ev_population/;
  SELECT COUNT(*) INTO :n FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    WHERE "name" ILIKE '%ElectricVehiclePopulationData_2023-03.json';
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'MARCH_STAGED', 's', IFF(n = 1, 'PASS', 'FAIL'),
           'd', 'RAW.EV_DEMO_STAGING/ev_population/ElectricVehiclePopulationData_2023-03.json'));

  -- Pipeline objects
  SHOW TASKS IN SCHEMA EV_DEMO.OPS;
  SELECT COUNT_IF("state" = 'started'), COUNT(*) INTO :n, :m FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    WHERE "name" IN ('T_INGEST', 'T_REFRESH_SILVER', 'T_REFRESH_GOLD', 'T_FINALIZE');
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'TASK_DAG', 's', IFF(n = 4 AND m = 4, 'PASS', 'FAIL'),
           'd', n || ' of ' || m || ' tasks started (expected 4)'));

  SHOW DYNAMIC TABLES IN DATABASE EV_DEMO;
  SELECT COUNT_IF("scheduling_state" = 'ACTIVE'), COUNT(*) INTO :n, :m FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'DYNAMIC_TABLES', 's', IFF(n = m AND m >= 10, 'PASS', 'FAIL'),
           'd', n || ' of ' || m || ' active'));

  SHOW ALERTS LIKE 'ALERT_EV_PIPELINE' IN SCHEMA EV_DEMO.OPS;
  SELECT COUNT_IF("state" = 'started') INTO :n FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'ALERT', 's', IFF(n = 1, 'PASS', 'FAIL'), 'd', 'OPS.ALERT_EV_PIPELINE started'));

  n := (SELECT PARSE_JSON(SYSTEM$VERIFY_EXTERNAL_VOLUME('EV_GCS_ICEBERG_VOL')):success::BOOLEAN::NUMBER);
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'ICEBERG_VOLUME', 's', IFF(n = 1, 'PASS', 'FAIL'), 'd', 'EV_GCS_ICEBERG_VOL read/write/list/delete'));

  -- Conversational analytics and app
  SHOW SEMANTIC VIEWS LIKE 'EV_REGISTRATIONS_SV' IN SCHEMA EV_DEMO.SEMANTIC;
  SELECT COUNT(*) INTO :n FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  SHOW AGENTS LIKE 'EV_ASSISTANT' IN SCHEMA EV_DEMO.SEMANTIC;
  SELECT COUNT(*) INTO :m FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'SEMANTIC_VIEW_AGENT', 's', IFF(n = 1 AND m = 1, 'PASS', 'FAIL'),
           'd', 'SEMANTIC.EV_REGISTRATIONS_SV + SEMANTIC.EV_ASSISTANT'));

  SHOW STREAMLITS LIKE 'EV_INSIGHTS_APP' IN SCHEMA EV_DEMO.SEMANTIC;
  SELECT COUNT(*) INTO :n FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'STREAMLIT_APP', 's', IFF(n = 1, 'PASS', 'FAIL'), 'd', 'SEMANTIC.EV_INSIGHTS_APP'));

  -- Cost guardrails (sql/14): resource monitor, AI quota/budget, agent budget, app idle shutdown
  BEGIN
    CALL EV_DEMO.OPS.SP_FINOPS_GUARDRAILS();
    SELECT COUNT(*), COUNT_IF("STATUS" = 'MISSING'), NULLIF(LISTAGG(IFF("STATUS" <> 'OK', "GUARDRAIL", NULL), ', '), '')
      INTO :n, :m, :txt FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'COST_GUARDRAILS', 's', IFF(m > 0, 'FAIL', IFF(txt IS NULL, 'PASS', 'WARN')),
             'd', n || ' guardrails' || COALESCE('; not OK: ' || txt, '')));
  EXCEPTION
    WHEN OTHER THEN
      res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'COST_GUARDRAILS', 's', 'FAIL', 'd', 'OPS.SP_FINOPS_GUARDRAILS missing: run step 14'));
  END;

  -- EV charging stations in Snowflake Postgres (sql/15, optional)
  SELECT MAX(IFF(key = 'charging_enabled', value, NULL)), MAX(IFF(key = 'pg_instance', value, NULL))
    INTO :txt, :consumer FROM EV_DEMO.OPS.DEPLOY_CONFIG;
  IF (COALESCE(txt, 'false') <> 'true') THEN
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_PG', 's', 'WARN', 'd', 'Disabled (charging_enabled = false or step 15 not run)'));
  ELSE
    BEGIN
      LET st VARCHAR := NULL;
      IF (CURRENT_ROLE() = 'ACCOUNTADMIN') THEN
        CALL EV_DEMO.OPS.SP_PG_SET_STATE('STATUS');
        SELECT MAX($1) INTO :st FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
      END IF;
      SELECT MAX_BY(status, run_at), MAX(run_at)::VARCHAR, MAX_BY(pg_rows, run_at),
             DATEDIFF('hour', MAX_BY(run_at, run_at), CURRENT_TIMESTAMP())
        INTO :txt, :ts, :n, :m FROM EV_DEMO.OPS.AFDC_LOAD_RUNS;
      LET ip_days NUMBER := (SELECT DATEDIFF('day', CURRENT_TIMESTAMP(), MIN(value:expires::TIMESTAMP_TZ))
                             FROM TABLE(FLATTEN(PARSE_JSON(SYSTEM$GET_SNOWFLAKE_EGRESS_IP_RANGES()))));
      res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_PG',
               's', IFF(txt IS NULL OR txt <> 'OK' OR m > 26 OR ip_days < 30 OR st = 'MISSING', 'FAIL',
                        IFF(st IS NULL OR st ILIKE 'SUSPEND%', 'WARN', 'PASS')),
               'd', consumer || ' ' || COALESCE(st, 'state visible to ACCOUNTADMIN only') || '; last load '
                    || COALESCE(txt, 'none') || ' at ' || COALESCE(ts, '-') || ' (' || COALESCE(n::VARCHAR, '0')
                    || ' stations); egress IPs expire in ' || ip_days || ' days'));
    EXCEPTION
      WHEN OTHER THEN
        res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_PG', 's', 'FAIL', 'd', 'Step 15 objects missing: ' || SQLERRM));
    END;
  END IF;

  -- Openflow CDC Postgres -> BRONZE_AFDC (sql/16, optional). Inside the operating window the
  -- runtime must be ACTIVE and the connector RUNNING; any load older than 2 h must be in Bronze.
  SELECT MAX(IFF(key = 'openflow_enabled', value, NULL)), MAX(IFF(key = 'openflow_window_enabled', value, NULL)),
         MAX(IFF(key = 'openflow_window_start', value, NULL)), MAX(IFF(key = 'openflow_window_end', value, NULL)),
         MAX(IFF(key = 'openflow_window_tz', value, NULL))
    INTO :txt, :consumer, :n, :m, :ts FROM EV_DEMO.OPS.DEPLOY_CONFIG;
  IF (COALESCE(txt, 'false') <> 'true') THEN
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'OPENFLOW_CDC', 's', 'WARN', 'd', 'Disabled (openflow_enabled = false or step 16 not run)'));
  ELSE
    BEGIN
      LET hr NUMBER := HOUR(CONVERT_TIMEZONE(COALESCE(ts, 'America/Sao_Paulo'), CURRENT_TIMESTAMP()));
      LET in_window BOOLEAN := (COALESCE(consumer, 'false') <> 'true' OR (hr >= n AND hr < m));
      LET st VARCHAR := NULL;
      IF (CURRENT_ROLE() = 'ACCOUNTADMIN') THEN
        CALL EV_DEMO.OPS.SP_OPENFLOW_SET_STATE('STATUS');
        SELECT MAX($1) INTO :st FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
      END IF;
      LET pg_last TIMESTAMP_LTZ := (SELECT MAX(run_at) FROM EV_DEMO.OPS.AFDC_LOAD_RUNS WHERE status = 'OK');
      LET br_last TIMESTAMP_LTZ := (SELECT MAX(run_at) FROM EV_DEMO.BRONZE_AFDC.LOAD_LOG WHERE NOT _SNOWFLAKE_DELETED);
      LET active NUMBER := (SELECT COUNT_IF(NOT _SNOWFLAKE_DELETED) FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION);
      -- 1 min tolerance: LOAD_LOG.run_at is set by Postgres and AFDC_LOAD_RUNS.run_at by Snowflake for the
      -- same load (they differ by milliseconds); a load missing in Bronze is minutes or hours behind.
      LET lagging BOOLEAN := (br_last IS NULL OR (br_last < DATEADD('minute', -1, pg_last)
                                                  AND DATEDIFF('minute', pg_last, CURRENT_TIMESTAMP()) > 120));
      LET running BOOLEAN := (st ILIKE 'runtime=ACTIVE; connector=RUNNING%');
      res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'OPENFLOW_CDC',
               's', IFF(in_window AND (lagging OR (st IS NOT NULL AND NOT running)), 'FAIL',
                        IFF(st IS NULL OR NOT in_window, 'WARN', 'PASS')),
               'd', COALESCE(st, 'state visible to ACCOUNTADMIN only') || IFF(in_window, '', ' (outside window ' || n || 'h-' || m || 'h ' || ts || ')')
                    || '; BRONZE_AFDC ' || active || ' active stations, last load replicated '
                    || COALESCE(br_last::VARCHAR, 'never') || IFF(lagging, ' (behind Postgres ' || pg_last::VARCHAR || ')', '')));
    EXCEPTION
      WHEN OTHER THEN
        res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'OPENFLOW_CDC', 's', 'FAIL', 'd', 'Step 16 objects missing: ' || SQLERRM));
    END;
  END IF;

  -- Charging stations Silver (sql/17, optional, needs Openflow): both DTs ACTIVE + INCREMENTAL,
  -- change tracking still on the Openflow-owned Bronze, Bronze = Silver + CRITICAL quarantine.
  SELECT MAX(IFF(key = 'openflow_enabled', value, NULL)) INTO :txt FROM EV_DEMO.OPS.DEPLOY_CONFIG;
  IF (COALESCE(txt, 'false') <> 'true') THEN
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_SILVER', 's', 'WARN', 'd', 'Disabled (openflow_enabled = false or step 17 not run)'));
  ELSE
    BEGIN
      SHOW DYNAMIC TABLES LIKE 'EV_%STATION%' IN SCHEMA EV_DEMO.SILVER;
      LET dts NUMBER := (SELECT COUNT_IF("scheduling_state" = 'ACTIVE' AND "refresh_mode" = 'INCREMENTAL')
                           FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
      SHOW TABLES LIKE 'EV_CHARGING_STATION' IN SCHEMA EV_DEMO.BRONZE_AFDC;
      LET ct VARCHAR := (SELECT MAX("change_tracking") FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
      LET b NUMBER := (SELECT COUNT(*) FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION);
      LET sv NUMBER := (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_CHARGING_STATION);
      LET act NUMBER := (SELECT COUNT_IF(is_active) FROM EV_DEMO.SILVER.EV_CHARGING_STATION);
      LET crit NUMBER := (SELECT COUNT(DISTINCT station_id) FROM EV_DEMO.SILVER.EV_STATION_QUARANTINE WHERE excluded_from_silver);
      LET ok BOOLEAN := (dts = 2 AND ct = 'ON' AND b = sv + crit);
      res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_SILVER', 's', IFF(ok, 'PASS', 'FAIL'),
               'd', dts || '/2 DTs active+incremental; Bronze change tracking ' || COALESCE(ct, '?')
                    || '; bronze ' || b || ' = silver ' || sv || ' + critical ' || crit || ' (' || act || ' active)'
                    || IFF(ok, '', ' -> re-run deploy.sql USING (only_step => ''17'')')));
    EXCEPTION
      WHEN OTHER THEN
        res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_SILVER', 's', 'FAIL', 'd', 'Step 17 objects missing: ' || SQLERRM));
    END;
  END IF;

  -- Charging stations Gold (sql/18, dbt tag:charging): both DTs ACTIVE + INCREMENTAL,
  -- dimension = active Silver = SUM(fact stations); NEAREST = county by closest outline.
  SELECT MAX(IFF(key = 'openflow_enabled', value, NULL)) INTO :txt FROM EV_DEMO.OPS.DEPLOY_CONFIG;
  IF (COALESCE(txt, 'false') <> 'true') THEN
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_GOLD', 's', 'WARN', 'd', 'Disabled (openflow_enabled = false)'));
  ELSEIF ((SELECT COUNT(*) FROM EV_DEMO.GOLD.DIM_COUNTY_SHAPE) = 0) THEN
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_GOLD', 's', 'WARN', 'd', 'Skipped: GOLD.DIM_COUNTY_SHAPE is empty (census listing missing, step 03c)'));
  ELSE
    BEGIN
      SHOW DYNAMIC TABLES LIKE '%CHARGING%' IN SCHEMA EV_DEMO.GOLD;
      LET dts NUMBER := (SELECT COUNT_IF("scheduling_state" = 'ACTIVE' AND "refresh_mode" = 'INCREMENTAL')
                           FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
      LET sv NUMBER := (SELECT COUNT_IF(is_active) FROM EV_DEMO.SILVER.EV_CHARGING_STATION);
      LET dm NUMBER := (SELECT COUNT(*) FROM EV_DEMO.GOLD.DIM_CHARGING_STATION);
      LET nr NUMBER := (SELECT COUNT_IF(county_match = 'NEAREST') FROM EV_DEMO.GOLD.DIM_CHARGING_STATION);
      LET fs NUMBER := (SELECT SUM(stations) FROM EV_DEMO.GOLD.FACT_CHARGING_COUNTY);
      LET ok BOOLEAN := (dts = 2 AND dm = sv AND fs = sv);
      res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_GOLD', 's', IFF(ok, 'PASS', 'FAIL'),
               'd', dts || '/2 DTs active+incremental; silver active ' || sv || ' = dim ' || dm || ' = fact ' || fs
                    || ' (' || nr || ' county by nearest outline)'
                    || IFF(ok, '', ' -> re-run deploy.sql USING (only_step => ''18'')')));
    EXCEPTION
      WHEN OTHER THEN
        res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'CHARGING_GOLD', 's', 'FAIL', 'd', 'Step 18 objects missing: ' || SQLERRM));
    END;
  END IF;

  -- Sharing (listings are visible to ACCOUNTADMIN only)
  SELECT MAX(value) INTO :consumer FROM EV_DEMO.OPS.DEPLOY_CONFIG WHERE key = 'listing_consumer';
  IF (COALESCE(consumer, '') = '') THEN
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'LISTINGS', 's', 'PASS', 'd', 'No listing_consumer configured: shares only'));
  ELSEIF (CURRENT_ROLE() <> 'ACCOUNTADMIN') THEN
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'LISTINGS', 's', 'WARN', 'd', 'Run as ACCOUNTADMIN to check the listings'));
  ELSE
    SHOW LISTINGS LIKE 'EV_DEMO_GOLD_LISTING%';
    SELECT COUNT(*), LISTAGG("name" || '=' || "state", ', ') INTO :n, :txt FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('c', 'LISTINGS', 's', IFF(n = 2, 'PASS', 'FAIL'),
             'd', COALESCE(txt, 'none') || ' (consumer ' || consumer || ')'));
  END IF;

  rs := (SELECT f.value:c::VARCHAR AS check_name, f.value:s::VARCHAR AS status, f.value:d::VARCHAR AS detail
         FROM TABLE(FLATTEN(INPUT => :res)) AS f ORDER BY f.index);
  RETURN TABLE(rs);
END;
$$;

-- Final result of deploy.sql
USE ROLE ACCOUNTADMIN;
CALL EV_DEMO.OPS.SP_DEMO_READINESS();
