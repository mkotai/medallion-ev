--!jinja
-- =============================================================================
-- sql/18_charging_gold.sql — Gold for the AFDC charging stations (dbt, tag charging)
--   dbt_ev models/gold/charging + views/v_charging_county_snapshot, disabled in the main build
--   (sql/03b runs before the stations of steps 15-17 and the county shapes of 03c exist) and
--   built here with --vars "{charging_gold: true}":
--     GOLD.DIM_CHARGING_STATION   1 row per active station, county by geometry (DIM_COUNTY_SHAPE)
--     GOLD.FACT_CHARGING_COUNTY   stations and ports per county (current AFDC data)
--     GOLD.V_CHARGING_COUNTY_SNAPSHOT  EVs per snapshot x county vs today's stations
--   Demo simplification: 2023 registration snapshots are compared with 2026 stations.
--   Skipped when openflow_enabled = false or when DIM_COUNTY_SHAPE is empty (no census listing).
-- Role: EV_ENGINEER. Requires 03b (dbt project object), 03c (county shapes) and 17 (Silver).
-- Run through deploy.sql (Jinja: warehouse, workspace, openflow_enabled, charging_enabled).
-- =============================================================================
{% set enabled = (openflow_enabled | default('true')) | lower == 'true'
                 and (charging_enabled | default('true')) | lower == 'true' %}
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

{% if enabled %}
SET county_shapes = (SELECT COUNT(*) FROM EV_DEMO.GOLD.DIM_COUNTY_SHAPE);

-- Same live version as 03b (picks up the charging models from the Workspace)
ALTER DBT PROJECT EV_DEMO.GOLD.DBT_EV
  DEPLOY FROM 'snow://workspace/{{ workspace }}/versions/live/dbt_ev';

-- No RETURN in top-level blocks: under EXECUTE IMMEDIATE FROM it ends the whole file.
DECLARE
  dbt_failed EXCEPTION (-20181, 'dbt build of the charging Gold (tag:charging) did not succeed: see TABLE(EV_DEMO.INFORMATION_SCHEMA.DBT_PROJECT_EXECUTION_HISTORY()) for the run log.');
BEGIN
  IF ($county_shapes > 0) THEN
    EXECUTE DBT PROJECT EV_DEMO.GOLD.DBT_EV
      ARGS = 'build --select tag:charging --vars "{charging_gold: true}"';
    LET st VARCHAR := (
      SELECT MAX_BY(state, query_start_time)
      FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DBT_PROJECT_EXECUTION_HISTORY())
      WHERE object_name = 'DBT_EV' AND schema_name = 'GOLD'
    );
    IF (COALESCE(st, '') <> 'SUCCESS') THEN
      RAISE dbt_failed;
    END IF;
  END IF;
END;

-- Validation lives in the readiness check CHARGING_GOLD (sql/13): the tables do not exist when
-- the county shapes are missing, so a plain SELECT here would fail the deploy.
SHOW DYNAMIC TABLES LIKE '%CHARGING%' IN SCHEMA EV_DEMO.GOLD;
{% else %}
SELECT 'Step 18 skipped: openflow_enabled or charging_enabled is false' AS status;
{% endif %}
