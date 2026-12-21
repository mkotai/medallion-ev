-- =============================================================================
-- sql/teardown_account_objects.sql — remove the ACCOUNT-level objects of EV_DEMO
--   DROP DATABASE EV_DEMO does not remove these, and some keep billing:
--   the Snowflake Postgres instance (24 h) and, from step 16, the Openflow deployment.
--   Order: tasks -> procedures -> instance (its replication slots go with it)
--   -> network policy -> integration -> network rules -> credential secret.
--   The NREL API key secret (EV_DEMO.OPS.AFDC_API_KEY) is kept: it is a manual
--   prerequisite and is dropped with the database.
-- Run MANUALLY as ACCOUNTADMIN, never from deploy.sql. Set the prefix of the
-- environment to remove (deploy.sql env_prefix), review, then run all.
-- =============================================================================
USE ROLE ACCOUNTADMIN;
USE SECONDARY ROLES ALL;  -- DEPLOY_CONFIG is owned by EV_ENGINEER
SET prefix = 'EV';

-- Inventory first (what will be removed)
SHOW POSTGRES INSTANCES LIKE 'EV%';
SHOW NETWORK POLICIES LIKE 'EV%';
SHOW EXTERNAL ACCESS INTEGRATIONS LIKE 'EV%';

BEGIN
  LET p STRING := $prefix;
  ALTER TASK IF EXISTS EV_DEMO.OPS.T_LOAD_AFDC_PG SUSPEND;
  ALTER TASK IF EXISTS EV_DEMO.OPS.T_PG_REFRESH_INGRESS SUSPEND;
  DROP TASK IF EXISTS EV_DEMO.OPS.T_LOAD_AFDC_PG;
  DROP TASK IF EXISTS EV_DEMO.OPS.T_PG_REFRESH_INGRESS;
  DROP PROCEDURE IF EXISTS EV_DEMO.BRONZE.SP_LOAD_AFDC_TO_PG(DATE);
  DROP PROCEDURE IF EXISTS EV_DEMO.OPS.SP_PG_SET_STATE(STRING);
  DROP PROCEDURE IF EXISTS EV_DEMO.OPS.SP_PG_REFRESH_INGRESS();
  EXECUTE IMMEDIATE 'DROP POSTGRES INSTANCE IF EXISTS ' || p || '_PG';
  EXECUTE IMMEDIATE 'DROP NETWORK POLICY IF EXISTS ' || p || '_PG_INGRESS_POLICY';
  EXECUTE IMMEDIATE 'DROP EXTERNAL ACCESS INTEGRATION IF EXISTS ' || p || '_AFDC_PG_EAI';
  EXECUTE IMMEDIATE 'DROP NETWORK RULE IF EXISTS EV_DEMO.OPS.' || p || '_AFDC_PG_EGRESS';
  EXECUTE IMMEDIATE 'DROP NETWORK RULE IF EXISTS EV_DEMO.OPS.' || p || '_PG_INGRESS';
  DROP SECRET IF EXISTS EV_DEMO.OPS.EV_PG_APP_CRED;
  DROP SECRET IF EXISTS EV_DEMO.OPS.EV_PG_ROOT_CA;
  UPDATE EV_DEMO.OPS.DEPLOY_CONFIG SET value = 'false', updated_at = CURRENT_TIMESTAMP() WHERE key = 'charging_enabled';
  RETURN 'Removed account-level objects of prefix ' || p;
END;
