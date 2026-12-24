--!jinja
-- =============================================================================
-- sql/14_finops_guardrails.sql — AI spending guardrails
--   1. Tag EV_DEMO.OPS.FINOPS_GROUP = 'EV_DEMO' on every user granted (directly)
--      one of the roles in ai_quota_roles: the "group" of the budget.
--   2. Per-user quota EV_DEMO.OPS.EV_AI_QUOTA: users holding those roles,
--      ai_quota_monthly_credits per user per month over AI Functions, Cortex
--      Agents, Snowflake Intelligence and Cortex Code (CoCo included on purpose);
--      e-mail at 80% and 100%, users BLOCKED at 100% until the month resets or
--      the limit is raised (CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_PER_USER_LIMIT(n, 'MONTHLY')).
--   3. Budget EV_DEMO.OPS.EV_AI_BUDGET: AI spend of the whole group (sum of the
--      tagged users), ai_budget_monthly_credits per month, e-mail notification.
--      A budget only notifies; blocking comes from the quota.
--   Idempotent: objects are created once; every run re-applies the configured
--   values. Re-adding an existing resource/threshold is ignored.
-- Role: ACCOUNTADMIN. Manual prerequisite: the notification e-mail is verified.
-- Run through deploy.sql (Jinja: warehouse, compute_pool, ai_quota_roles, ai_quota_monthly_credits,
--   ai_budget_monthly_credits, ai_budget_email, alert_email).
-- =============================================================================
{% set roles = ai_quota_roles.split(',') | map('trim') | list %}
{% set email = ai_budget_email if ai_budget_email else alert_email %}
USE ROLE ACCOUNTADMIN;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

CREATE TAG IF NOT EXISTS EV_DEMO.OPS.FINOPS_GROUP ALLOWED_VALUES 'EV_DEMO'
  COMMENT = 'FinOps group of EV_DEMO users (set by sql/14): AI spend summed by EV_DEMO.OPS.EV_AI_BUDGET';

-- 1. Tag the users of the configured roles (direct grants, as the quota resolves them)
BEGIN
  {% for r in roles %}
  SHOW GRANTS OF ROLE {{ r }};
  LET c{{ loop.index }} CURSOR FOR
    SELECT "grantee_name" AS u FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) WHERE "granted_to" = 'USER';
  FOR rec IN c{{ loop.index }} DO
    LET stmt STRING := 'ALTER USER "' || REPLACE(rec.u, '"', '""') || '" SET TAG EV_DEMO.OPS.FINOPS_GROUP = ''EV_DEMO''';
    EXECUTE IMMEDIATE :stmt;
  END FOR;
  {% endfor %}
END;

-- 2. Per-user AI quota with blocking
BEGIN
  SHOW SNOWFLAKE.CORE.QUOTA INSTANCES LIKE 'EV_AI_QUOTA' IN SCHEMA EV_DEMO.OPS;
  LET n INTEGER := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (n = 0) THEN
    CREATE SNOWFLAKE.CORE.QUOTA EV_DEMO.OPS.EV_AI_QUOTA();
  END IF;
END;

CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_QUOTA_USER_SCOPE(PARSE_JSON('{
  "applies_to": {"type": "GROUP_OF_USERS", "operator": "UNION",
                 "roles": [{% for r in roles %}"{{ r }}"{{ ", " if not loop.last }}{% endfor %}]}
}'));
CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_PER_USER_LIMIT({{ ai_quota_monthly_credits }}, 'MONTHLY');

BEGIN
  {% for d in ['AI FUNCTION', 'CORTEX AGENT', 'SNOWFLAKE INTELLIGENCE', 'CORTEX_CODE'] %}
  BEGIN
    CALL EV_DEMO.OPS.EV_AI_QUOTA!ADD_SHARED_RESOURCE('{{ d }}');
  EXCEPTION
    WHEN OTHER THEN NULL;  -- already in the quota
  END;
  {% endfor %}
  {% for t in [80, 100] %}
  BEGIN
    CALL EV_DEMO.OPS.EV_AI_QUOTA!ADD_NOTIFICATION_THRESHOLD({{ t }}, 'ACTUAL', TRUE, 'MONTHLY');
  EXCEPTION
    WHEN OTHER THEN NULL;  -- threshold already defined
  END;
  {% endfor %}
END;

CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_ADMIN_EMAILS('{{ email }}');
CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_BLOCK_ENFORCEMENT_ENABLED(TRUE, TRUE);

-- 3. Group budget (sum of the tagged users' AI spend)
BEGIN
  SHOW SNOWFLAKE.CORE.BUDGET INSTANCES LIKE 'EV_AI_BUDGET' IN SCHEMA EV_DEMO.OPS;
  LET n INTEGER := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (n = 0) THEN
    CREATE SNOWFLAKE.CORE.BUDGET EV_DEMO.OPS.EV_AI_BUDGET();
  END IF;
END;

GRANT APPLYBUDGET ON TAG EV_DEMO.OPS.FINOPS_GROUP TO ROLE ACCOUNTADMIN;
CALL EV_DEMO.OPS.EV_AI_BUDGET!SET_SPENDING_LIMIT({{ ai_budget_monthly_credits }});
CALL EV_DEMO.OPS.EV_AI_BUDGET!SET_EMAIL_NOTIFICATIONS('{{ email }}');
CALL EV_DEMO.OPS.EV_AI_BUDGET!SET_USER_TAGS(
  [[(SELECT SYSTEM$REFERENCE('TAG', 'EV_DEMO.OPS.FINOPS_GROUP', 'SESSION', 'APPLYBUDGET')), 'EV_DEMO']],
  'UNION');

BEGIN
  {% for d in ['AI FUNCTION', 'CORTEX AGENT', 'SNOWFLAKE INTELLIGENCE', 'CORTEX CODE'] %}
  BEGIN
    CALL EV_DEMO.OPS.EV_AI_BUDGET!ADD_SHARED_RESOURCE('{{ d }}');
  EXCEPTION
    WHEN OTHER THEN NULL;  -- already in the budget
  END;
  {% endfor %}
END;

-- 4. Guardrail status for the app (FinOps tab): owner's rights (ACCOUNTADMIN) so the
--    app owner role reads quota/budget/monitor configuration without admin rights
CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_FINOPS_GUARDRAILS()
RETURNS TABLE (guardrail STRING, scope STRING, configured STRING, current_value STRING, status STRING, how_to_change STRING)
LANGUAGE SQL
COMMENT = 'One row per cost guardrail of EV_DEMO (resource monitor, AI quota, AI budget, agent budget, app idle shutdown).'
EXECUTE AS OWNER
AS
$$
DECLARE
  res ARRAY DEFAULT [];
  q VARIANT;
  b VARIANT;
  quota_n INTEGER;
  used FLOAT;
  lim FLOAT;
  txt STRING;
BEGIN
  SHOW RESOURCE MONITORS LIKE 'EV_DEMO_RM';
  SELECT MAX("credit_quota")::FLOAT, MAX("used_credits")::FLOAT INTO :lim, :used FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('g', 'Resource monitor EV_DEMO_RM', 's', 'Warehouse {{ warehouse }} (suspends at 100%)',
    'c', COALESCE(lim::STRING || ' credits/month', 'missing'), 'v', COALESCE(ROUND(used, 2)::STRING || ' credits used', '-'),
    'st', IFF(lim IS NULL, 'MISSING', IFF(used >= lim * 0.8, 'WARNING', 'OK')), 'h', 'deploy.sql credit_quota (step 00)'));

  SHOW SNOWFLAKE.CORE.QUOTA INSTANCES LIKE 'EV_AI_QUOTA' IN SCHEMA EV_DEMO.OPS;
  quota_n := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (quota_n = 1) THEN
    CALL EV_DEMO.OPS.EV_AI_QUOTA!GET_CONFIG();
    SELECT OBJECT_CONSTRUCT(*) INTO :q FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('g', 'AI quota EV_AI_QUOTA (per user)', 's', 'Users with roles {{ ai_quota_roles }}; AI Functions, Agents, CoWork, CoCo',
      'c', q:PER_USER_LIMIT::STRING || ' credits/user/month; block ' || IFF(q:BLOCK_ENFORCEMENT_ENABLED::BOOLEAN, 'ON', 'OFF') || '; e-mail 80% and 100%',
      'v', 'see spend per user', 'st', IFF(q:BLOCK_ENFORCEMENT_ENABLED::BOOLEAN, 'OK', 'WARNING'),
      'h', 'CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_PER_USER_LIMIT(n, ''MONTHLY'') releases a blocked user'));
    CALL EV_DEMO.OPS.EV_AI_BUDGET!GET_CONFIG();
    SELECT OBJECT_CONSTRUCT(*) INTO :b FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('g', 'AI budget EV_AI_BUDGET (group)', 's', 'Sum of users tagged FINOPS_GROUP = EV_DEMO (notify only)',
      'c', b:SPEND_LIMIT::STRING || ' credits/month; e-mail ' || b:NOTIFICATION_EMAIL::STRING,
      'v', 'see spend per user', 'st', 'OK', 'h', 'deploy.sql ai_budget_monthly_credits (step 14)'));
  ELSE
    res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('g', 'AI quota / AI budget', 's', '-', 'c', 'missing', 'v', '-', 'st', 'MISSING',
      'h', 'Run deploy.sql step 14'));
  END IF;

  -- The agent (step 11) runs after this step in a first deploy: missing agent = MISSING, not an error
  txt := NULL;
  BEGIN
    DESCRIBE AGENT EV_DEMO.SEMANTIC.EV_ASSISTANT;
    SELECT PARSE_JSON(MAX("agent_spec")):orchestration:budget::STRING INTO :txt FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  EXCEPTION
    WHEN OTHER THEN
      txt := NULL;
  END;
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('g', 'Agent budget EV_ASSISTANT', 's', 'Each answer of the Ask (AI) chat',
    'c', COALESCE(txt, 'none'), 'v', '-', 'st', IFF(txt IS NULL, 'MISSING', 'OK'), 'h', 'sql/11_agent.sql orchestration.budget'));

  SHOW STREAMLITS LIKE 'EV_INSIGHTS_APP' IN SCHEMA EV_DEMO.SEMANTIC;
  SELECT MAX("idle_auto_shutdown_time_seconds")::STRING INTO :txt FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  res := ARRAY_APPEND(res, OBJECT_CONSTRUCT('g', 'App idle shutdown', 's', 'EV_INSIGHTS_APP container (compute pool {{ compute_pool }})',
    'c', COALESCE(ROUND(txt::INTEGER / 3600, 1)::STRING || ' h without use (Snowflake minimum: 24 h)', 'not set'), 'v', '-',
    'st', IFF(txt IS NULL, 'MISSING', 'OK'), 'h', 'deploy.sql app_idle_seconds (step 12)'));

  LET rs RESULTSET := (SELECT f.value:g::STRING AS guardrail, f.value:s::STRING AS scope, f.value:c::STRING AS configured,
                              f.value:v::STRING AS current_value, f.value:st::STRING AS status, f.value:h::STRING AS how_to_change
                       FROM TABLE(FLATTEN(INPUT => :res)) f ORDER BY f.index);
  RETURN TABLE(rs);
END;
$$;
GRANT USAGE ON PROCEDURE EV_DEMO.OPS.SP_FINOPS_GUARDRAILS() TO ROLE EV_ENGINEER;

CALL EV_DEMO.OPS.SP_FINOPS_GUARDRAILS();
