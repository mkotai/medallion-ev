--!jinja
-- =============================================================================
-- sql/12_streamlit_app.sql — Streamlit app EV_DEMO.SEMANTIC.EV_INSIGHTS_APP
--   Container runtime on the configured compute pool, code from the Workspace
--   folder ev_insights_app/. Same object as the deploy target in
--   ev_insights_app/snowflake.yml, so Workspace "Deploy" and deploy.sql update
--   the same app. Re-runs replace the app code (name and URL stay the same);
--   EV_ANALYST keeps USAGE through the future grant of sql/00_setup.sql.
-- Roles: ACCOUNTADMIN (compute pool grant), then EV_ENGINEER (owner).
-- Run through deploy.sql (Jinja template: warehouse, workspace, compute_pool).
-- =============================================================================
USE ROLE ACCOUNTADMIN;
GRANT USAGE ON COMPUTE POOL {{ compute_pool }} TO ROLE EV_ENGINEER;

USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

CREATE OR REPLACE STREAMLIT EV_DEMO.SEMANTIC.EV_INSIGHTS_APP
  FROM 'snow://workspace/{{ workspace }}/versions/live/ev_insights_app'
  MAIN_FILE = 'streamlit_app.py'
  QUERY_WAREHOUSE = {{ warehouse }}
  RUNTIME_NAME = 'SYSTEM$ST_CONTAINER_RUNTIME_PY3_11'
  COMPUTE_POOL = {{ compute_pool }}
  TITLE = 'EV Insights'
  COMMENT = 'EV demo app: Ask (AI) chat + dashboards + live load/reset (deployed by deploy.sql)';

SHOW STREAMLITS LIKE 'EV_INSIGHTS_APP' IN SCHEMA EV_DEMO.SEMANTIC;
