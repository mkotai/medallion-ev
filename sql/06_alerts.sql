--!jinja
-- =============================================================================
-- sql/06_alerts.sql
-- Email alerting for the EV pipeline: one consolidated, serverless alert over
-- OPS.V_PIPELINE_ISSUES (failed DAG runs/tasks, failed DQ expectations, failed
-- Dynamic Table refreshes). Sends only issues detected since the last check.
-- Task ERROR_INTEGRATION is not used: it supports only SNS / Pub/Sub / Event
-- Grid, not email (docs); DAG failures reach the alert via PIPELINE_RUNS and
-- TASK_HISTORY instead.
-- Roles: ACCOUNTADMIN (integration + account grant), then EV_ENGINEER.
-- Run through deploy.sql (Jinja template: warehouse). Recipient = alert_email in
-- OPS.DEPLOY_CONFIG (default: email of the deploying user).
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Email notification integration (account level)
--    The recipient must be a verified email of a user in this account
--    (Snowsight: user menu > Settings > Email > Verify), otherwise Snowflake
--    rejects the integration. The ALTER keeps the recipient in sync on re-runs.
-- -----------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;

-- No RETURN in top-level blocks: under EXECUTE IMMEDIATE FROM it ends the whole file.
DECLARE
  no_email EXCEPTION (-20021, 'No alert email: set alert_email in deploy.sql or an email on the deploying user, verify it, then re-run deploy.sql USING (start_step => ''06'').');
BEGIN
  LET email VARCHAR := (SELECT MAX(value) FROM EV_DEMO.OPS.DEPLOY_CONFIG WHERE key = 'alert_email');
  IF (COALESCE(email, '') = '') THEN
    RAISE no_email;
  END IF;
  LET recipients VARCHAR := '(''' || REPLACE(email, '''', '''''') || ''')';
  EXECUTE IMMEDIATE 'CREATE NOTIFICATION INTEGRATION IF NOT EXISTS EV_EMAIL_INT TYPE = EMAIL ENABLED = TRUE '
    || 'ALLOWED_RECIPIENTS = ' || recipients || ' COMMENT = ''EV_DEMO pipeline alerts (OPS.ALERT_EV_PIPELINE).''';
  EXECUTE IMMEDIATE 'ALTER NOTIFICATION INTEGRATION EV_EMAIL_INT SET ALLOWED_RECIPIENTS = ' || recipients;
END;

GRANT USAGE ON INTEGRATION EV_EMAIL_INT TO ROLE EV_ENGINEER;
-- Serverless alerts (no warehouse wake-up per check)
GRANT EXECUTE MANAGED ALERT ON ACCOUNT TO ROLE EV_ENGINEER;

-- -----------------------------------------------------------------------------
-- 2. Consolidated issues view
-- -----------------------------------------------------------------------------
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

CREATE OR REPLACE VIEW EV_DEMO.OPS.V_PIPELINE_ISSUES
COMMENT = 'Pipeline issues for alerting: failed runs/tasks, failed DQ expectations, failed DT refreshes.'
AS
SELECT
  'PIPELINE_RUN' AS source,
  'OPS.PIPELINE_RUNS' AS object_name,
  'run ' || graph_run_group_id || ' FAILED; failed_tasks=' || COALESCE(ARRAY_TO_STRING(failed_tasks, ','), '')
    || '; reconciliation_ok=' || reconciliation_ok::VARCHAR AS detail,
  finished_at AS detected_at
FROM EV_DEMO.OPS.PIPELINE_RUNS
WHERE status = 'FAILED'
UNION ALL
-- Task failures not already covered by the finalizer's own reconciliation error
SELECT
  'TASK',
  schema_name || '.' || name,
  LEFT(error_message, 500),
  completed_time
FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.TASK_HISTORY(
       SCHEDULED_TIME_RANGE_START => DATEADD('day', -7, CURRENT_TIMESTAMP()),
       ERROR_ONLY => TRUE, RESULT_LIMIT => 10000))
WHERE database_name = 'EV_DEMO'
  AND NOT (name = 'T_FINALIZE' AND error_message ILIKE '%reconciliation failed%')
UNION ALL
SELECT
  'DATA_QUALITY',
  table_name,
  expectation_name || ': ' || metric || ' = ' || value::VARCHAR || ' (expected ' || expectation_expression || ')',
  measurement_time
FROM EV_DEMO.OPS.V_DQ_RESULTS
WHERE status = 'FAIL'
UNION ALL
SELECT
  'DT_REFRESH',
  qualified_name,
  state || ': ' || LEFT(state_message, 500),
  refresh_end_time
FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(ERROR_ONLY => TRUE))
WHERE qualified_name LIKE 'EV_DEMO.%';

-- -----------------------------------------------------------------------------
-- 3. Serverless alert, hourly; only issues newer than the last successful check
-- -----------------------------------------------------------------------------
CREATE OR REPLACE ALERT EV_DEMO.OPS.ALERT_EV_PIPELINE
  SCHEDULE = '60 MINUTE'
  COMMENT = 'Emails new EV pipeline issues (OPS.V_PIPELINE_ISSUES).'
  IF (EXISTS (
    SELECT source, object_name, detail, detected_at
    FROM EV_DEMO.OPS.V_PIPELINE_ISSUES
    WHERE detected_at > COALESCE(SNOWFLAKE.ALERT.LAST_SUCCESSFUL_SCHEDULED_TIME(),
                                 DATEADD('hour', -1, SNOWFLAKE.ALERT.SCHEDULED_TIME()))
      AND detected_at <= SNOWFLAKE.ALERT.SCHEDULED_TIME()
  ))
  THEN
    BEGIN
      LET recipient VARCHAR := (SELECT MAX(value) FROM EV_DEMO.OPS.DEPLOY_CONFIG WHERE key = 'alert_email');
      LET body VARCHAR := (
        SELECT 'New EV_DEMO pipeline issues:\n\n'
               || LISTAGG('- [' || source || '] ' || object_name || ' | ' || detail
                          || ' | ' || detected_at::VARCHAR, '\n') WITHIN GROUP (ORDER BY detected_at)
               || '\n\nDetails: SELECT * FROM EV_DEMO.OPS.V_PIPELINE_ISSUES;'
        FROM TABLE(RESULT_SCAN(SNOWFLAKE.ALERT.GET_CONDITION_QUERY_UUID()))
      );
      CALL SYSTEM$SEND_EMAIL(
        'EV_EMAIL_INT',
        :recipient,
        '[EV_DEMO] Pipeline alert',
        :body
      );
    END;

-- Alerts are created suspended
ALTER ALERT EV_DEMO.OPS.ALERT_EV_PIPELINE RESUME;

-- On-demand check (demo): EXECUTE ALERT EV_DEMO.OPS.ALERT_EV_PIPELINE;
SHOW ALERTS IN SCHEMA EV_DEMO.OPS;
