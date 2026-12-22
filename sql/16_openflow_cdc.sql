--!jinja
-- =============================================================================
-- sql/16_openflow_cdc.sql — Openflow PostgreSQL CDC: Postgres <prefix>_PG -> EV_DEMO.BRONZE_AFDC
--   Bonus requirement 2.5 (second half): the daily AFDC load of step 15 lands in Postgres,
--   the Openflow gen 2 connector OPENFLOW_POSTGRES_CDC replicates it (snapshot + logical
--   replication) into Bronze. Deletes are soft: _SNOWFLAKE_DELETED = TRUE.
--   1. Source: replication role openflow_cdc, SELECT grants and publication ev_afdc_pub
--      (OPS.SP_PG_PREPARE_CDC, idempotent). Passwords go straight into secrets, never printed.
--   2. Infrastructure (smallest possible): roles <prefix>_OPENFLOW_ADMIN / _RUNTIME,
--      deployment <prefix>_OPENFLOW (its control pool bills 24 h), runtime
--      <prefix>_PG_CDC_RUNTIME (SMALL, tier S1, 1 node), egress EAI, warehouse
--      <prefix>_OPENFLOW_WH (XSMALL, 60 s auto-suspend, merges only), event table.
--   3. Connector EV_DEMO.OPENFLOW.<prefix>_AFDC_CDC: config.json built here, JDBC driver
--      copied from the Workspace (openflow/postgresql-42.7.10.jar), COMMIT, START.
--      Created once: an existing connector is left as is (config changes: Openflow UI or
--      the gen 2 edit workflow).
--   4. Operating window: OPS.SP_OPENFLOW_SET_STATE + tasks T_OPENFLOW_WINDOW_ON / _OFF
--      resume/suspend runtime and Postgres (openflow_window_start..end, openflow_window_tz).
--      The replication slot keeps the night's changes; they merge when the runtime resumes.
--   Account-level objects are NOT dropped with EV_DEMO: see sql/teardown_account_objects.sql.
-- Role: ACCOUNTADMIN and <prefix>_OPENFLOW_ADMIN, then EV_ENGINEER (config).
-- Requires step 15 (instance, pg_host, secrets EV_PG_APP_CRED / EV_PG_ROOT_CA, EAI).
-- Run through deploy.sql (Jinja: warehouse, workspace, env_prefix, charging_enabled,
--   openflow_enabled, openflow_window_*).
-- =============================================================================
{% set p = env_prefix | default('EV') %}
{% set enabled = (openflow_enabled | default('true')) | lower == 'true'
                 and (charging_enabled | default('true')) | lower == 'true' %}
{% set win = (openflow_window_enabled | default('true')) | lower == 'true' %}
{% set w_start = openflow_window_start | default('8') %}
{% set w_end = openflow_window_end | default('20') %}
{% set w_tz = openflow_window_tz | default('America/Sao_Paulo') %}
USE ROLE ACCOUNTADMIN;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

{% if enabled %}
SET pg_host = (SELECT COALESCE(MAX(value), '') FROM EV_DEMO.OPS.DEPLOY_CONFIG WHERE key = 'pg_host');

DECLARE
  no_pg EXCEPTION (-20161, 'Step 16 needs the Postgres instance of step 15 (DEPLOY_CONFIG pg_host is empty): run step 15 or set openflow_enabled = false.');
BEGIN
  IF ($pg_host = '') THEN
    RAISE no_pg;
  END IF;
END;

-- -----------------------------------------------------------------------------
-- 1. Roles, infrastructure schema, merge warehouse
-- -----------------------------------------------------------------------------
CREATE ROLE IF NOT EXISTS {{ p }}_OPENFLOW_ADMIN COMMENT = 'Owns the Openflow deployment, runtime and connector of EV_DEMO. [openflow] [EV_DEMO]';
CREATE ROLE IF NOT EXISTS {{ p }}_OPENFLOW_RUNTIME COMMENT = 'Execute-as role of runtime {{ p }}_PG_CDC_RUNTIME. [openflow] [EV_DEMO]';
GRANT CREATE ROLE, CREATE EXTERNAL ACCESS INTEGRATION, CREATE OPENFLOW DEPLOYMENT, CREATE COMPUTE POOL
  ON ACCOUNT TO ROLE {{ p }}_OPENFLOW_ADMIN;
GRANT ROLE {{ p }}_OPENFLOW_RUNTIME TO ROLE {{ p }}_OPENFLOW_ADMIN;
GRANT ROLE {{ p }}_OPENFLOW_ADMIN TO ROLE ACCOUNTADMIN;
GRANT USAGE ON WAREHOUSE {{ warehouse }} TO ROLE {{ p }}_OPENFLOW_ADMIN;  -- RESULT_SCAN / waits in this file

CREATE SCHEMA IF NOT EXISTS EV_DEMO.OPENFLOW COMMENT = 'Openflow runtime, connector, event table of EV_DEMO. [openflow]';
BEGIN
  SHOW SCHEMAS LIKE 'OPENFLOW' IN DATABASE EV_DEMO;
  IF ((SELECT MAX("owner") FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) <> '{{ p }}_OPENFLOW_ADMIN') THEN
    GRANT OWNERSHIP ON SCHEMA EV_DEMO.OPENFLOW TO ROLE {{ p }}_OPENFLOW_ADMIN COPY CURRENT GRANTS;
  END IF;
END;
GRANT USAGE ON DATABASE EV_DEMO TO ROLE {{ p }}_OPENFLOW_ADMIN;
GRANT USAGE ON DATABASE EV_DEMO TO ROLE {{ p }}_OPENFLOW_RUNTIME;
GRANT CREATE SCHEMA ON DATABASE EV_DEMO TO ROLE {{ p }}_OPENFLOW_RUNTIME;  -- connector creates BRONZE_AFDC
GRANT USAGE ON SCHEMA EV_DEMO.OPENFLOW TO ROLE {{ p }}_OPENFLOW_RUNTIME;
GRANT USAGE ON SCHEMA EV_DEMO.OPENFLOW TO ROLE EV_ENGINEER;
GRANT USAGE ON SCHEMA EV_DEMO.OPS TO ROLE {{ p }}_OPENFLOW_RUNTIME;

CREATE WAREHOUSE IF NOT EXISTS {{ p }}_OPENFLOW_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Openflow CDC merges (journal -> BRONZE_AFDC). [openflow] [EV_DEMO]';
ALTER WAREHOUSE {{ p }}_OPENFLOW_WH SET RESOURCE_MONITOR = EV_DEMO_RM;
GRANT USAGE, OPERATE ON WAREHOUSE {{ p }}_OPENFLOW_WH TO ROLE {{ p }}_OPENFLOW_RUNTIME;
GRANT MONITOR ON WAREHOUSE {{ p }}_OPENFLOW_WH TO ROLE EV_ENGINEER;

-- -----------------------------------------------------------------------------
-- 2. Source: admin and CDC credentials (never printed), then role + publication
-- -----------------------------------------------------------------------------
BEGIN
  SHOW SECRETS LIKE 'EV_PG_ADMIN_CRED' IN SCHEMA EV_DEMO.OPS;
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    ALTER POSTGRES INSTANCE {{ p }}_PG RESET ACCESS FOR 'snowflake_admin';
    LET pw STRING := (SELECT MAX("password") FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
    EXECUTE IMMEDIATE 'CREATE SECRET EV_DEMO.OPS.EV_PG_ADMIN_CRED TYPE = PASSWORD USERNAME = ''snowflake_admin'' PASSWORD = '''
      || REPLACE(pw, '''', '''''') || ''' COMMENT = ''Postgres {{ p }}_PG snowflake_admin, CDC setup (written by sql/16). [openflow] [EV_DEMO]''';
    SELECT SYSTEM$WAIT(60);  -- a just-reset password is rejected for a few seconds
  END IF;
  SHOW SECRETS LIKE 'EV_PG_CDC_PASSWORD' IN SCHEMA EV_DEMO.OPS;
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    -- GENERIC_STRING: the type the Openflow connector accepts for the source password
    EXECUTE IMMEDIATE 'CREATE SECRET EV_DEMO.OPS.EV_PG_CDC_PASSWORD TYPE = GENERIC_STRING SECRET_STRING = '''
      || RANDSTR(32, RANDOM()) || ''' COMMENT = ''Postgres {{ p }}_PG openflow_cdc password (written by sql/16). [openflow] [EV_DEMO]''';
  END IF;
END;
GRANT READ ON SECRET EV_DEMO.OPS.EV_PG_CDC_PASSWORD TO ROLE {{ p }}_OPENFLOW_RUNTIME;

-- Same integration as step 15 plus the two CDC secrets (step 15 re-sets its own three)
ALTER EXTERNAL ACCESS INTEGRATION {{ p }}_AFDC_PG_EAI SET ALLOWED_AUTHENTICATION_SECRETS = (
  EV_DEMO.OPS.AFDC_API_KEY, EV_DEMO.OPS.EV_PG_APP_CRED, EV_DEMO.OPS.EV_PG_ROOT_CA,
  EV_DEMO.OPS.EV_PG_ADMIN_CRED, EV_DEMO.OPS.EV_PG_CDC_PASSWORD);

CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_PG_PREPARE_CDC()
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'pg8000')
HANDLER = 'main'
EXTERNAL_ACCESS_INTEGRATIONS = ({{ p }}_AFDC_PG_EAI)
SECRETS = ('admin' = EV_DEMO.OPS.EV_PG_ADMIN_CRED, 'app' = EV_DEMO.OPS.EV_PG_APP_CRED,
           'cdcpw' = EV_DEMO.OPS.EV_PG_CDC_PASSWORD, 'ca' = EV_DEMO.OPS.EV_PG_ROOT_CA)
COMMENT = 'Idempotent CDC source setup on {{ p }}_PG: role openflow_cdc (LOGIN REPLICATION), SELECT on afdc, publication ev_afdc_pub. [openflow] [EV_DEMO]'
EXECUTE AS OWNER
AS
$$
import ssl

import _snowflake
import pg8000


def connect(host, cred, root_ca):
    ctx = ssl.create_default_context(cadata=root_ca)
    conn = pg8000.connect(host=host, port=5432, user=cred.username, password=cred.password,
                          database="postgres", ssl_context=ctx, timeout=60)
    conn.autocommit = True
    return conn


def main(session):
    host = session.sql("SELECT value FROM EV_DEMO.OPS.DEPLOY_CONFIG WHERE key = 'pg_host'").collect()[0][0]
    ca = _snowflake.get_generic_secret_string("ca")
    pw = _snowflake.get_generic_secret_string("cdcpw").replace("'", "''")
    out = {}
    # snowflake_admin holds CREATEROLE + REPLICATION; 'application' owns the afdc tables
    conn = connect(host, _snowflake.get_username_password("admin"), ca)
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'openflow_cdc'")
        verb = "ALTER" if cur.fetchone() else "CREATE"
        cur.execute(f"{verb} ROLE openflow_cdc WITH LOGIN REPLICATION PASSWORD '{pw}'")
        out["role"] = verb
    finally:
        conn.close()
    conn = connect(host, _snowflake.get_username_password("app"), ca)
    try:
        cur = conn.cursor()
        cur.execute("GRANT USAGE ON SCHEMA afdc TO openflow_cdc")
        cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA afdc TO openflow_cdc")
        cur.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA afdc GRANT SELECT ON TABLES TO openflow_cdc")
        cur.execute("SELECT 1 FROM pg_publication WHERE pubname = 'ev_afdc_pub'")
        if cur.fetchone():
            out["publication"] = "exists"
        else:
            cur.execute("CREATE PUBLICATION ev_afdc_pub FOR TABLE afdc.ev_charging_station, afdc.load_log")
            out["publication"] = "created"
        cur.execute("SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = 'ev_afdc_pub'")
        out["pub_tables"] = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT slot_name, active FROM pg_replication_slots")
        out["slots"] = [list(r) for r in cur.fetchall()]
    finally:
        conn.close()
    return out
$$;

CALL EV_DEMO.OPS.SP_PG_PREPARE_CDC();

-- -----------------------------------------------------------------------------
-- 3. Runtime egress: Postgres (this account's domain, port 5432) and Maven
-- -----------------------------------------------------------------------------
BEGIN
  LET host STRING := $pg_host;
  LET vals STRING := '''*.' || SUBSTR(host, POSITION('.' IN host) + 1) || ':5432'', ''repo1.maven.org:443''';
  SHOW NETWORK RULES LIKE '{{ p }}_OPENFLOW_PG_EGRESS' IN SCHEMA EV_DEMO.OPENFLOW;
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    EXECUTE IMMEDIATE 'CREATE NETWORK RULE EV_DEMO.OPENFLOW.{{ p }}_OPENFLOW_PG_EGRESS TYPE = HOST_PORT MODE = EGRESS VALUE_LIST = ('
      || vals || ') COMMENT = ''Openflow runtime -> {{ p }}_PG and Maven. [openflow] [EV_DEMO]''';
  ELSE
    EXECUTE IMMEDIATE 'ALTER NETWORK RULE EV_DEMO.OPENFLOW.{{ p }}_OPENFLOW_PG_EGRESS SET VALUE_LIST = (' || vals || ')';
  END IF;
END;
CREATE EXTERNAL ACCESS INTEGRATION IF NOT EXISTS {{ p }}_OPENFLOW_PG_EAI
  ALLOWED_NETWORK_RULES = (EV_DEMO.OPENFLOW.{{ p }}_OPENFLOW_PG_EGRESS) ENABLED = TRUE
  COMMENT = 'Egress of Openflow runtime {{ p }}_PG_CDC_RUNTIME. [openflow] [EV_DEMO]';
GRANT USAGE ON INTEGRATION {{ p }}_OPENFLOW_PG_EAI TO ROLE {{ p }}_OPENFLOW_ADMIN;
GRANT USAGE ON INTEGRATION {{ p }}_OPENFLOW_PG_EAI TO ROLE {{ p }}_OPENFLOW_RUNTIME;

-- -----------------------------------------------------------------------------
-- 4. Deployment, event table, runtime (each provisioning takes 5-10 min the first time)
-- -----------------------------------------------------------------------------
USE ROLE {{ p }}_OPENFLOW_ADMIN;
USE WAREHOUSE {{ warehouse }};
GRANT CREATE OPENFLOW RUNTIME, CREATE OPENFLOW CONNECTOR, CREATE STAGE, CREATE SECRET ON SCHEMA EV_DEMO.OPENFLOW TO ROLE {{ p }}_OPENFLOW_ADMIN;
CREATE EVENT TABLE IF NOT EXISTS EV_DEMO.OPENFLOW.EVENTS COMMENT = 'Openflow runtime logs and metrics. [openflow]';
GRANT SELECT ON EVENT TABLE EV_DEMO.OPENFLOW.EVENTS TO ROLE EV_ENGINEER;
CREATE STAGE IF NOT EXISTS EV_DEMO.OPENFLOW.OPENFLOW_CONFIG_STAGE_{{ p }}_OPENFLOW_ADMIN
  COMMENT = 'Config staging for gen 2 editing by {{ p }}_OPENFLOW_ADMIN. [openflow]';

CREATE OPENFLOW DEPLOYMENT IF NOT EXISTS {{ p }}_OPENFLOW
  COMMENT = 'EV_DEMO Openflow deployment (Postgres CDC). [openflow] [EV_DEMO]';
SELECT SYSTEM$WAIT_FOR_STABLE_OPENFLOW_DEPLOYMENTS(1200, '{{ p }}_OPENFLOW');
ALTER OPENFLOW DEPLOYMENT {{ p }}_OPENFLOW SET DISPLAY_NAME = '{{ p }}_OPENFLOW';
ALTER OPENFLOW DEPLOYMENT {{ p }}_OPENFLOW SET EVENT_TABLE = 'EV_DEMO.OPENFLOW.EVENTS';

USE SCHEMA EV_DEMO.OPENFLOW;
CREATE OPENFLOW RUNTIME IF NOT EXISTS {{ p }}_PG_CDC_RUNTIME IN DEPLOYMENT {{ p }}_OPENFLOW
  MIN_NODES = 1 MAX_NODES = 1  -- the Postgres CDC connector does not support multi-node
  NODE_TYPE = SMALL            -- default tier S1, the smallest
  EXECUTE_AS_ROLE = '{{ p }}_OPENFLOW_RUNTIME'
  COMMENT = 'EV_DEMO Postgres CDC runtime (SMALL S1). [openflow] [EV_DEMO]';

BEGIN
  DESCRIBE OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME;
  LET st STRING := (SELECT MAX("status") FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (st ILIKE 'SUSPEND%') THEN  -- a re-deploy outside the window: resume to finish the setup
    ALTER OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME RESUME;
  END IF;
  SELECT SYSTEM$WAIT_FOR_STABLE_OPENFLOW_RUNTIMES(1200, 'EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME');
  DESCRIBE OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME;
  LET eais STRING := (SELECT MAX("external_access_integrations") FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (COALESCE(eais, '') NOT ILIKE '%{{ p }}_OPENFLOW_PG_EAI%') THEN
    ALTER OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME ADD EXTERNAL_ACCESS_INTEGRATIONS = ({{ p }}_OPENFLOW_PG_EAI);
  END IF;
  ALTER OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME SET DISPLAY_NAME = '{{ p }}_PG_CDC_RUNTIME';
END;
GRANT USAGE ON OPENFLOW DEPLOYMENT {{ p }}_OPENFLOW TO ROLE EV_ENGINEER;
GRANT USAGE ON OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME TO ROLE EV_ENGINEER;

-- -----------------------------------------------------------------------------
-- 5. Connector (first deploy only): config.json, JDBC driver, COMMIT, START
-- -----------------------------------------------------------------------------
BEGIN
  SHOW OPENFLOW CONNECTORS LIKE '{{ p }}_AFDC_CDC' IN SCHEMA EV_DEMO.OPENFLOW;
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    CREATE OPENFLOW CONNECTOR EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC
      IN RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME
      FROM DEFINITION OPENFLOW_POSTGRES_CDC
      DISPLAY_NAME = '{{ p }}_AFDC_CDC';
    SELECT SYSTEM$WAIT_FOR_OPENFLOW_CONNECTOR_STATUS(600, 'STOPPED', 'EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC');
    -- config.json built with TO_JSON (no hand escaping); same shape as the definition's default
    LET host STRING := $pg_host;
    CREATE OR REPLACE TEMPORARY TABLE EV_DEMO.OPENFLOW.TMP_CONNECTOR_CONFIG AS
    WITH p AS (
      SELECT column1 AS section, column2 AS prop, column3 AS vtype, column4 AS val, column5 AS ord FROM VALUES
        ('Source', 'Source Database Connection URL', 'S', 'jdbc:postgresql://' || :host || ':5432/postgres?sslmode=require', 1),
        ('Source', 'Source Database Driver', 'A', 'postgresql-42.7.10.jar', 1),
        ('Source', 'Source Database User', 'S', 'openflow_cdc', 1),
        ('Source', 'Source Database Password', 'K', 'EV_DEMO.OPS.EV_PG_CDC_PASSWORD', 1),
        ('Source', 'Source Database Publication Name', 'S', 'ev_afdc_pub', 1),
        ('Source', 'Configure Logical Keys', 'S', 'default_primary_key_support', 1),
        ('Replication table schema', 'Included Comma Separated Source Table Names', 'S', '"afdc"."ev_charging_station","afdc"."load_log"', 2),
        ('Replication table schema', 'Included Source Table Pattern', 'S', NULL, 2),
        ('Replication columns', 'Column Filter JSON', 'S', '[]', 3),
        ('Logical key configuration', 'Table Key Configuration JSON', 'S', '[]', 4),
        ('Destination authentication', 'Snowflake Authentication Strategy', 'S', 'SNOWFLAKE_MANAGED', 5),
        ('Destination details', 'Snowflake Destination Database', 'S', 'EV_DEMO', 6),
        ('Destination details', 'Snowflake Warehouse', 'S', '{{ p }}_OPENFLOW_WH', 6),
        ('Destination details', 'Destination Schema Strategy', 'S', 'PREFIX_AND_SOURCE_SCHEMA', 6),  -- afdc -> BRONZE_AFDC
        ('Destination details', 'Destination Schema Prefix', 'S', 'BRONZE', 6),
        ('Destination details', 'Object Identifier Resolution', 'S', 'CASE_INSENSITIVE', 6),
        ('Destination details', 'Oversized Value Strategy', 'S', 'Set Null', 6),
        ('Destination details', 'Error Handling Strategy', 'S', 'Log Errors and Continue', 6),
        ('Destination details', 'Table Storage Format', 'S', 'STANDARD', 6),
        ('Tuning', 'Merge Task Schedule CRON', 'S', '0 * * * * ?', 7),  -- merges run only when changes exist
        ('Tuning', 'Concurrent Snapshot Queries', 'S', '2', 7),
        ('Migration', 'Ingestion Type', 'S', 'full', 8),
        ('Migration', 'Replication Slot Name', 'S', 'ev_afdc_slot', 8)
    ), s AS (
      SELECT section, MIN(ord) AS ord, OBJECT_AGG(prop, CASE vtype
               WHEN 'A' THEN OBJECT_CONSTRUCT('valueType', 'ASSET_REFERENCE', 'assetIds', ARRAY_CONSTRUCT(val))
               WHEN 'K' THEN OBJECT_CONSTRUCT('valueType', 'SECRET_REFERENCE', 'fullyQualifiedSecretName', val)
               ELSE OBJECT_CONSTRUCT_KEEP_NULL('valueType', 'STRING_LITERAL', 'value', val) END) AS props
        FROM p GROUP BY section
    )
    SELECT TO_JSON(OBJECT_CONSTRUCT('configFormatVersion', 1, 'connectorDefinitionId', 'OPENFLOW_POSTGRES_CDC',
             'configuration', ARRAY_AGG(OBJECT_CONSTRUCT('name', section, 'properties', props)) WITHIN GROUP (ORDER BY ord)))
             AS cfg
      FROM s;
    COPY INTO @EV_DEMO.OPENFLOW.OPENFLOW_CONFIG_STAGE_{{ p }}_OPENFLOW_ADMIN/config.json
      FROM (SELECT cfg FROM EV_DEMO.OPENFLOW.TMP_CONNECTOR_CONFIG)
      SINGLE = TRUE OVERWRITE = TRUE HEADER = FALSE MAX_FILE_SIZE = 67108864
      FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = NONE FIELD_DELIMITER = NONE ESCAPE = NONE
                     ESCAPE_UNENCLOSED_FIELD = NONE COMPRESSION = NONE);
    COPY FILES INTO 'snow://openflow_connector/EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC/versions/live/'
      FROM @EV_DEMO.OPENFLOW.OPENFLOW_CONFIG_STAGE_{{ p }}_OPENFLOW_ADMIN FILES = ('config.json');
    COPY FILES INTO 'snow://openflow_connector/EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC/versions/live/'
      FROM 'snow://workspace/{{ workspace }}/versions/live/openflow/' FILES = ('postgresql-42.7.10.jar');
    ALTER OPENFLOW CONNECTOR EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC COMMIT;
    SELECT SYSTEM$WAIT_FOR_OPENFLOW_CONNECTOR_STATUS(600, 'STOPPED', 'EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC');
    ALTER OPENFLOW CONNECTOR EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC START;
    SELECT SYSTEM$WAIT_FOR_STABLE_OPENFLOW_CONNECTORS(600, 'EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC');
  END IF;
END;

-- Bronze tables created by the connector: read access for the pipeline roles
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE {{ warehouse }};
BEGIN
  SHOW SCHEMAS LIKE 'BRONZE_AFDC' IN DATABASE EV_DEMO;
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 1) THEN
    GRANT USAGE ON SCHEMA EV_DEMO.BRONZE_AFDC TO ROLE EV_ENGINEER;
    GRANT SELECT ON ALL TABLES IN SCHEMA EV_DEMO.BRONZE_AFDC TO ROLE EV_ENGINEER;
    GRANT SELECT ON FUTURE TABLES IN SCHEMA EV_DEMO.BRONZE_AFDC TO ROLE EV_ENGINEER;
  END IF;
END;

-- -----------------------------------------------------------------------------
-- 6. Operating window: resume/suspend runtime + Postgres (owner's rights)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_OPENFLOW_SET_STATE(P_ACTION STRING)
RETURNS STRING
LANGUAGE SQL
COMMENT = 'SUSPEND | RESUME | STATUS of Openflow runtime {{ p }}_PG_CDC_RUNTIME and Postgres {{ p }}_PG (RESUME: Postgres first; SUSPEND: runtime first). [openflow] [EV_DEMO]'
EXECUTE AS OWNER
AS
$$
DECLARE
  bad_action EXCEPTION (-20162, 'P_ACTION must be SUSPEND, RESUME or STATUS');
  rt STRING;
  conn STRING;
  pg STRING;
BEGIN
  DESCRIBE OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME;
  SELECT MAX("status") INTO :rt FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  CASE UPPER(P_ACTION)
    WHEN 'RESUME' THEN
      CALL EV_DEMO.OPS.SP_PG_SET_STATE('RESUME');
      -- A resume can end in RESUME_FAILED with no error logged; re-issuing it succeeds (seen 2026-12-21).
      -- Up to 3 attempts, polling every 30 s for ~10 min each.
      FOR attempt IN 1 TO 3 DO
        IF (rt ILIKE 'SUSPEND%' OR rt = 'RESUME_FAILED') THEN
          ALTER OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME RESUME;
        END IF;
        FOR i IN 1 TO 20 DO
          SELECT SYSTEM$WAIT(30);
          DESCRIBE OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME;
          SELECT MAX("status") INTO :rt FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
          IF (rt IN ('ACTIVE', 'RESUME_FAILED')) THEN BREAK; END IF;
        END FOR;
        IF (rt = 'ACTIVE') THEN BREAK; END IF;
      END FOR;
    WHEN 'SUSPEND' THEN
      IF (rt NOT ILIKE 'SUSPEND%') THEN ALTER OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME SUSPEND; END IF;
      CALL EV_DEMO.OPS.SP_PG_SET_STATE('SUSPEND');
    WHEN 'STATUS' THEN
      NULL;
    ELSE
      RAISE bad_action;
  END CASE;
  DESCRIBE OPENFLOW RUNTIME EV_DEMO.OPENFLOW.{{ p }}_PG_CDC_RUNTIME;
  SELECT MAX("status") INTO :rt FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  SHOW OPENFLOW CONNECTORS LIKE '{{ p }}_AFDC_CDC' IN SCHEMA EV_DEMO.OPENFLOW;
  SELECT MAX("status") INTO :conn FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  CALL EV_DEMO.OPS.SP_PG_SET_STATE('STATUS');
  SELECT MAX($1) INTO :pg FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  RETURN 'runtime=' || COALESCE(rt, 'MISSING') || '; connector=' || COALESCE(conn, 'MISSING') || '; postgres=' || COALESCE(pg, 'MISSING');
END;
$$;
GRANT USAGE ON PROCEDURE EV_DEMO.OPS.SP_OPENFLOW_SET_STATE(STRING) TO ROLE EV_ENGINEER;

ALTER TASK IF EXISTS EV_DEMO.OPS.T_OPENFLOW_WINDOW_ON SUSPEND;
ALTER TASK IF EXISTS EV_DEMO.OPS.T_OPENFLOW_WINDOW_OFF SUSPEND;
CREATE OR ALTER TASK EV_DEMO.OPS.T_OPENFLOW_WINDOW_ON
  WAREHOUSE = {{ warehouse }}
  SCHEDULE = 'USING CRON 0 {{ w_start }} * * * {{ w_tz }}'
  COMMENT = 'Openflow window start: resume Postgres, then the CDC runtime (replays the night''s changes). [openflow] [EV_DEMO]'
AS
  CALL EV_DEMO.OPS.SP_OPENFLOW_SET_STATE('RESUME');
CREATE OR ALTER TASK EV_DEMO.OPS.T_OPENFLOW_WINDOW_OFF
  WAREHOUSE = {{ warehouse }}
  SCHEDULE = 'USING CRON 0 {{ w_end }} * * * {{ w_tz }}'
  COMMENT = 'Openflow window end: suspend the CDC runtime, then Postgres. [openflow] [EV_DEMO]'
AS
  CALL EV_DEMO.OPS.SP_OPENFLOW_SET_STATE('SUSPEND');
{% if win %}
ALTER TASK EV_DEMO.OPS.T_OPENFLOW_WINDOW_ON RESUME;
ALTER TASK EV_DEMO.OPS.T_OPENFLOW_WINDOW_OFF RESUME;
{% endif %}

USE ROLE EV_ENGINEER;
USE WAREHOUSE {{ warehouse }};
MERGE INTO EV_DEMO.OPS.DEPLOY_CONFIG t
USING (
  SELECT column1 AS key, column2 AS value FROM VALUES
    ('openflow_enabled', 'true'),
    ('openflow_connector', 'EV_DEMO.OPENFLOW.{{ p }}_AFDC_CDC'),
    ('openflow_window_enabled', '{{ 'true' if win else 'false' }}'),
    ('openflow_window_start', '{{ w_start }}'),
    ('openflow_window_end', '{{ w_end }}'),
    ('openflow_window_tz', '{{ w_tz }}')
) s ON t.key = s.key
WHEN MATCHED THEN UPDATE SET t.value = s.value, t.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (key, value) VALUES (s.key, s.value);

{% else %}
-- openflow_enabled = false (or charging disabled): record it for the readiness check, create nothing
USE ROLE EV_ENGINEER;
MERGE INTO EV_DEMO.OPS.DEPLOY_CONFIG t
USING (SELECT 'openflow_enabled' AS key, 'false' AS value) s ON t.key = s.key
WHEN MATCHED THEN UPDATE SET t.value = s.value, t.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (key, value) VALUES (s.key, s.value);
{% endif %}
