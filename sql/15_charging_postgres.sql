--!jinja
-- =============================================================================
-- sql/15_charging_postgres.sql — EV charging stations (AFDC/NREL API) in Snowflake Postgres
--   Source of the Openflow PostgreSQL CDC demo (bonus requirement 2.5):
--   AFDC API --(daily procedure)--> Postgres afdc.ev_charging_station --(Openflow CDC, step 16)--> Bronze.
--   1. Ingress: network rule (POSTGRES_INGRESS) with this account's Snowflake egress IP
--      ranges (external access + Openflow), network policy attached to the instance;
--      refreshed monthly by OPS.T_PG_REFRESH_INGRESS (the ranges expire).
--   2. Instance <prefix>_PG (BURST_S, 10 GB, Postgres 18). The 'application' password goes
--      straight into secret OPS.EV_PG_APP_CRED and is never printed; a missing secret is
--      regenerated with RESET ACCESS.
--   3. Egress: network rule + external access integration for developer.nlr.gov and the
--      instance host (read at deploy time: differs per account).
--   4. BRONZE.SP_LOAD_AFDC_TO_PG(): reads every WA electric station and keeps a random
--      97-99% (afdc_sim_min_pct..afdc_sim_max_pct, seed = load date) so each daily load
--      moves 2-6% of the rows (demo data for CDC). 0/0 = exact copy of the source.
--      Daily task OPS.T_LOAD_AFDC_PG; OPS.SP_PG_SET_STATE suspends/resumes the instance.
--   Account-level objects (instance, policy, integration) are NOT dropped with EV_DEMO:
--   see sql/teardown_account_objects.sql. Names carry env_prefix; comments carry [EV_DEMO].
-- Role: ACCOUNTADMIN (account objects), then EV_ENGINEER (procedure, task, config).
-- Manual prerequisite: secret EV_DEMO.OPS.AFDC_API_KEY (GENERIC_STRING, NREL API key).
-- Run through deploy.sql (Jinja: warehouse, charging_enabled, env_prefix, afdc_sim_min_pct,
--   afdc_sim_max_pct).
-- =============================================================================
{% set p = env_prefix | default('EV') %}
{% set enabled = (charging_enabled | default('true')) | lower == 'true' %}
USE ROLE ACCOUNTADMIN;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};
SET pg_host = '';

{% if enabled %}
-- Prerequisite: the NREL API key secret (created manually, never overwritten here)
DECLARE
  no_key EXCEPTION (-20151, 'Missing secret EV_DEMO.OPS.AFDC_API_KEY: CREATE SECRET EV_DEMO.OPS.AFDC_API_KEY TYPE = GENERIC_STRING SECRET_STRING = ''<NREL API key>'' (free key at developer.nlr.gov), or set charging_enabled = false.');
BEGIN
  SHOW SECRETS LIKE 'AFDC_API_KEY' IN SCHEMA EV_DEMO.OPS;
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    RAISE no_key;
  END IF;
END;

-- -----------------------------------------------------------------------------
-- 1. Ingress: Snowflake egress IP ranges of this account -> Postgres
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_PG_REFRESH_INGRESS()
RETURNS STRING
LANGUAGE SQL
COMMENT = 'Sets network rule OPS.{{ p }}_PG_INGRESS to the current SYSTEM$GET_SNOWFLAKE_EGRESS_IP_RANGES (they expire). [EV_DEMO]'
EXECUTE AS OWNER
AS
$$
DECLARE
  vals STRING;
  first_expiry STRING;
  n INTEGER;
BEGIN
  SELECT LISTAGG('''' || value:ipv4_prefix::STRING || '''', ', '), MIN(value:expires::STRING)
    INTO :vals, :first_expiry
    FROM TABLE(FLATTEN(PARSE_JSON(SYSTEM$GET_SNOWFLAKE_EGRESS_IP_RANGES())));
  SHOW NETWORK RULES LIKE '{{ p }}_PG_INGRESS' IN SCHEMA EV_DEMO.OPS;
  n := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (n = 0) THEN
    EXECUTE IMMEDIATE 'CREATE NETWORK RULE EV_DEMO.OPS.{{ p }}_PG_INGRESS TYPE = IPV4 MODE = POSTGRES_INGRESS VALUE_LIST = ('
      || vals || ') COMMENT = ''Snowflake egress IPs of this account allowed into {{ p }}_PG (SP_PG_REFRESH_INGRESS). [EV_DEMO]''';
  ELSE
    EXECUTE IMMEDIATE 'ALTER NETWORK RULE EV_DEMO.OPS.{{ p }}_PG_INGRESS SET VALUE_LIST = (' || vals || ')';
  END IF;
  RETURN 'ingress ranges: ' || vals || ' (first expiry ' || first_expiry || ')';
END;
$$;

CALL EV_DEMO.OPS.SP_PG_REFRESH_INGRESS();

CREATE NETWORK POLICY IF NOT EXISTS {{ p }}_PG_INGRESS_POLICY
  ALLOWED_NETWORK_RULE_LIST = ('EV_DEMO.OPS.{{ p }}_PG_INGRESS')
  COMMENT = 'Ingress of Snowflake Postgres {{ p }}_PG: Snowflake egress IPs only. [EV_DEMO]';

ALTER TASK IF EXISTS EV_DEMO.OPS.T_PG_REFRESH_INGRESS SUSPEND;
CREATE OR ALTER TASK EV_DEMO.OPS.T_PG_REFRESH_INGRESS
  WAREHOUSE = {{ warehouse }}
  SCHEDULE = 'USING CRON 0 5 1 * * UTC'
  COMMENT = 'Monthly refresh of the Postgres ingress IP ranges (they expire). [EV_DEMO]'
AS
  CALL EV_DEMO.OPS.SP_PG_REFRESH_INGRESS();
ALTER TASK EV_DEMO.OPS.T_PG_REFRESH_INGRESS RESUME;

-- -----------------------------------------------------------------------------
-- 2. Instance and credentials (password never printed). An account or region
--    without Snowflake Postgres leaves pg_host empty: the rest is created, the
--    load task stays suspended and the readiness check reports it.
-- -----------------------------------------------------------------------------
BEGIN
  LET pw STRING := NULL;
  LET host STRING := NULL;
  SHOW POSTGRES INSTANCES LIKE '{{ p }}_PG';
  LET n INTEGER := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  SHOW SECRETS LIKE 'EV_PG_APP_CRED' IN SCHEMA EV_DEMO.OPS;
  LET s INTEGER := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (n = 0) THEN
    BEGIN
      CREATE POSTGRES INSTANCE IF NOT EXISTS {{ p }}_PG
        COMPUTE_FAMILY = 'BURST_S'
        STORAGE_SIZE_GB = 10
        AUTHENTICATION_AUTHORITY = POSTGRES
        POSTGRES_VERSION = 18
        NETWORK_POLICY = '{{ p }}_PG_INGRESS_POLICY'
        COMMENT = 'EV charging stations (AFDC) for the Openflow CDC demo. [EV_DEMO]';
      SELECT PARSE_JSON("access_roles"):application::STRING INTO :pw FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    EXCEPTION
      WHEN OTHER THEN
        SYSTEM$LOG_WARN('Snowflake Postgres not available here: ' || SQLERRM);
        n := -1;
    END;
  ELSEIF (s = 0) THEN
    ALTER POSTGRES INSTANCE {{ p }}_PG RESET ACCESS FOR 'application';
    SELECT "password" INTO :pw FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  END IF;
  IF (pw IS NOT NULL) THEN
    IF (s = 0) THEN
      EXECUTE IMMEDIATE 'CREATE SECRET EV_DEMO.OPS.EV_PG_APP_CRED TYPE = PASSWORD USERNAME = ''application'' PASSWORD = '''
        || REPLACE(pw, '''', '''''') || ''' COMMENT = ''Postgres {{ p }}_PG application role (written by sql/15). [EV_DEMO]''';
    ELSE
      EXECUTE IMMEDIATE 'ALTER SECRET EV_DEMO.OPS.EV_PG_APP_CRED SET PASSWORD = ''' || REPLACE(pw, '''', '''''') || '''';
    END IF;
  END IF;
  IF (n <> -1) THEN
    -- The host resolves (and the egress rule accepts it) only once provisioning ends
    LET st STRING := 'CREATING';
    FOR i IN 1 TO 40 DO
      SHOW POSTGRES INSTANCES LIKE '{{ p }}_PG';
      SELECT MAX("host"), MAX("state") INTO :host, :st FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
      IF (st NOT IN ('CREATING', 'STARTING', 'RESUMING', 'UPDATING')) THEN
        BREAK;
      END IF;
      SELECT SYSTEM$WAIT(30);
    END FOR;
    EXECUTE IMMEDIATE 'SET pg_host = ''' || COALESCE(host, '') || '''';
    -- Root CA of this account's Postgres instances (public): lets the load verify the server (verify-full)
    DESCRIBE POSTGRES INSTANCE {{ p }}_PG;
    LET ca STRING := (SELECT MAX("value") FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) WHERE "property" = 'certificate');
    IF (ca IS NOT NULL) THEN
      SHOW SECRETS LIKE 'EV_PG_ROOT_CA' IN SCHEMA EV_DEMO.OPS;
      IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
        EXECUTE IMMEDIATE 'CREATE SECRET EV_DEMO.OPS.EV_PG_ROOT_CA TYPE = GENERIC_STRING SECRET_STRING = '''
          || REPLACE(ca, '''', '''''') || ''' COMMENT = ''Root CA certificate of this account''''s Snowflake Postgres (public). [EV_DEMO]''';
      ELSE
        EXECUTE IMMEDIATE 'ALTER SECRET EV_DEMO.OPS.EV_PG_ROOT_CA SET SECRET_STRING = ''' || REPLACE(ca, '''', '''''') || '''';
      END IF;
    END IF;
  END IF;
  -- No RETURN in top-level blocks: under EXECUTE IMMEDIATE FROM it ends the whole file.
END;

-- -----------------------------------------------------------------------------
-- 3. Egress (procedure -> NREL API and Postgres) and grants to EV_ENGINEER
-- -----------------------------------------------------------------------------
BEGIN
  LET host STRING := $pg_host;
  -- Wildcard on the first label only: the domain is this account's (<org>-<account>.<region>...
  -- postgres.snowflake.app), and the rule validator may not resolve a just-created host
  LET vals STRING := '''developer.nlr.gov:443''' || IFF(host = '', '',
    ', ''*.' || SUBSTR(host, POSITION('.' IN host) + 1) || ':5432''');
  SHOW NETWORK RULES LIKE '{{ p }}_AFDC_PG_EGRESS' IN SCHEMA EV_DEMO.OPS;
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    EXECUTE IMMEDIATE 'CREATE NETWORK RULE EV_DEMO.OPS.{{ p }}_AFDC_PG_EGRESS TYPE = HOST_PORT MODE = EGRESS VALUE_LIST = ('
      || vals || ') COMMENT = ''AFDC API and Postgres {{ p }}_PG from SP_LOAD_AFDC_TO_PG. [EV_DEMO]''';
  ELSE
    EXECUTE IMMEDIATE 'ALTER NETWORK RULE EV_DEMO.OPS.{{ p }}_AFDC_PG_EGRESS SET VALUE_LIST = (' || vals || ')';
  END IF;
  SHOW SECRETS LIKE 'EV_PG_APP_CRED' IN SCHEMA EV_DEMO.OPS;
  LET secrets STRING := 'EV_DEMO.OPS.AFDC_API_KEY'
    || IFF((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 1, ', EV_DEMO.OPS.EV_PG_APP_CRED, EV_DEMO.OPS.EV_PG_ROOT_CA', '');
  EXECUTE IMMEDIATE 'CREATE EXTERNAL ACCESS INTEGRATION IF NOT EXISTS {{ p }}_AFDC_PG_EAI ALLOWED_NETWORK_RULES = (EV_DEMO.OPS.{{ p }}_AFDC_PG_EGRESS)'
    || ' ALLOWED_AUTHENTICATION_SECRETS = (' || secrets || ') ENABLED = TRUE'
    || ' COMMENT = ''AFDC API and Postgres {{ p }}_PG for SP_LOAD_AFDC_TO_PG. [EV_DEMO]''';
  EXECUTE IMMEDIATE 'ALTER EXTERNAL ACCESS INTEGRATION {{ p }}_AFDC_PG_EAI SET ALLOWED_NETWORK_RULES = (EV_DEMO.OPS.{{ p }}_AFDC_PG_EGRESS)'
    || ' ALLOWED_AUTHENTICATION_SECRETS = (' || secrets || ') ENABLED = TRUE';
  GRANT USAGE ON INTEGRATION {{ p }}_AFDC_PG_EAI TO ROLE EV_ENGINEER;
  GRANT READ ON SECRET EV_DEMO.OPS.AFDC_API_KEY TO ROLE EV_ENGINEER;
  IF (secrets ILIKE '%EV_PG_APP_CRED%') THEN
    GRANT READ ON SECRET EV_DEMO.OPS.EV_PG_APP_CRED TO ROLE EV_ENGINEER;
    GRANT READ ON SECRET EV_DEMO.OPS.EV_PG_ROOT_CA TO ROLE EV_ENGINEER;
  END IF;
END;

-- Suspend/resume/status of the instance for EV_ENGINEER (owner's rights)
CREATE OR REPLACE PROCEDURE EV_DEMO.OPS.SP_PG_SET_STATE(P_ACTION STRING)
RETURNS STRING
LANGUAGE SQL
COMMENT = 'SUSPEND | RESUME | STATUS of Snowflake Postgres {{ p }}_PG; returns the instance state. [EV_DEMO]'
EXECUTE AS OWNER
AS
$$
DECLARE
  bad_action EXCEPTION (-20152, 'P_ACTION must be SUSPEND, RESUME or STATUS');
  st STRING;
BEGIN
  SHOW POSTGRES INSTANCES LIKE '{{ p }}_PG';
  SELECT MAX("state") INTO :st FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  IF (st IS NULL) THEN
    RETURN 'MISSING';
  END IF;
  CASE UPPER(P_ACTION)
    WHEN 'SUSPEND' THEN
      IF (st NOT ILIKE 'SUSPEND%') THEN ALTER POSTGRES INSTANCE {{ p }}_PG SUSPEND; END IF;
    WHEN 'RESUME' THEN
      IF (st ILIKE 'SUSPEND%') THEN ALTER POSTGRES INSTANCE {{ p }}_PG RESUME; END IF;
    WHEN 'STATUS' THEN
      NULL;
    ELSE
      RAISE bad_action;
  END CASE;
  SHOW POSTGRES INSTANCES LIKE '{{ p }}_PG';
  SELECT MAX("state") INTO :st FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  RETURN st;
END;
$$;
GRANT USAGE ON PROCEDURE EV_DEMO.OPS.SP_PG_SET_STATE(STRING) TO ROLE EV_ENGINEER;

-- -----------------------------------------------------------------------------
-- 4. Load procedure, run log and daily task (EV_ENGINEER)
-- -----------------------------------------------------------------------------
USE ROLE EV_ENGINEER;

MERGE INTO EV_DEMO.OPS.DEPLOY_CONFIG t
USING (
  SELECT column1 AS key, column2 AS value FROM VALUES
    ('charging_enabled', 'true'),
    ('env_prefix', '{{ p }}'),
    ('pg_instance', '{{ p }}_PG'),
    ('pg_host', $pg_host),
    ('afdc_sim_min_pct', '{{ afdc_sim_min_pct | default('1') }}'),
    ('afdc_sim_max_pct', '{{ afdc_sim_max_pct | default('3') }}')
) s ON t.key = s.key
WHEN MATCHED THEN UPDATE SET t.value = s.value, t.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (key, value) VALUES (s.key, s.value);

CREATE TABLE IF NOT EXISTS EV_DEMO.OPS.AFDC_LOAD_RUNS (
  run_at        TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  load_date     DATE,
  status        VARCHAR,
  stations_read NUMBER,
  sim_pct       FLOAT,
  kept          NUMBER,
  inserted      NUMBER,
  updated       NUMBER,
  deleted       NUMBER,
  pg_rows       NUMBER,
  error         VARCHAR
)
COMMENT = 'One row per SP_LOAD_AFDC_TO_PG run (AFDC API -> Snowflake Postgres). [EV_DEMO]';

CREATE OR REPLACE PROCEDURE EV_DEMO.BRONZE.SP_LOAD_AFDC_TO_PG(P_LOAD_DATE DATE DEFAULT NULL)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'requests', 'pg8000')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = ({{ p }}_AFDC_PG_EAI)
SECRETS = ('afdc_key' = EV_DEMO.OPS.AFDC_API_KEY, 'pg_cred' = EV_DEMO.OPS.EV_PG_APP_CRED, 'pg_ca' = EV_DEMO.OPS.EV_PG_ROOT_CA)
COMMENT = 'AFDC API (WA electric stations) -> Postgres afdc.ev_charging_station; keeps a random 97-99% per day (seed = load date) for the CDC demo. [EV_DEMO]'
EXECUTE AS OWNER
AS
$$
import datetime
import hashlib
import json
import random
import ssl
import time

import _snowflake
import pg8000
import requests

API_URL = "https://developer.nlr.gov/api/alt-fuel-stations/v1.json"
FIELDS = ["station_name", "ev_network", "status_code", "street_address", "city", "zip", "state",
          "latitude", "longitude", "ev_level1_evse_num", "ev_level2_evse_num", "ev_dc_fast_num",
          "open_date", "updated_at"]
# updated_at is stored but not hashed: NREL bumps it in bulk without changing any attribute, which made
# most stations look changed every day. row_hash = real attribute changes only.
HASH_FIELDS = [f for f in FIELDS if f != "updated_at"]
COLS = ["id"] + FIELDS + ["row_hash"]
DDL = """
CREATE SCHEMA IF NOT EXISTS afdc;
CREATE TABLE IF NOT EXISTS afdc.ev_charging_station (
  id                 BIGINT PRIMARY KEY,
  station_name       TEXT,
  ev_network         TEXT,
  status_code        TEXT,
  street_address     TEXT,
  city               TEXT,
  zip                TEXT,
  state              TEXT,
  latitude           DOUBLE PRECISION,
  longitude          DOUBLE PRECISION,
  ev_level1_evse_num INTEGER,
  ev_level2_evse_num INTEGER,
  ev_dc_fast_num     INTEGER,
  open_date          DATE,
  updated_at         TIMESTAMPTZ,
  row_hash           TEXT NOT NULL,
  loaded_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS afdc.load_log (
  load_id       BIGSERIAL PRIMARY KEY,
  load_date     DATE NOT NULL,
  run_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  stations_read INTEGER,
  sim_pct       NUMERIC(5, 2),
  kept          INTEGER,
  inserted      INTEGER,
  updated       INTEGER,
  deleted       INTEGER
);
"""


def cfg(session, key, default):
    rows = session.sql("SELECT value FROM EV_DEMO.OPS.DEPLOY_CONFIG WHERE key = ?", params=[key]).collect()
    return rows[0][0] if rows and rows[0][0] not in (None, "") else default


def fetch_stations(api_key):
    params = {"api_key": api_key, "state": "WA", "fuel_type": "ELEC", "status": "all", "limit": "all"}
    resp = requests.get(API_URL, params=params, timeout=120)
    resp.raise_for_status()
    rows = []
    for st in resp.json().get("fuel_stations", []):
        rec = {"id": int(st["id"]), **{f: st.get(f) for f in FIELDS}}
        rec["row_hash"] = hashlib.sha256(json.dumps([rec[f] for f in HASH_FIELDS], default=str).encode()).hexdigest()
        rows.append(rec)
    return rows


def daily_sample(rows, load_date, lo, hi):
    """Drop a random lo..hi % of the stations; the seed is the load date (same day = same sample)."""
    rng = random.Random(int(hashlib.sha256(load_date.isoformat().encode()).hexdigest()[:16], 16))
    pct = rng.uniform(lo, hi) if hi > 0 else 0.0
    ids = sorted(r["id"] for r in rows)
    dropped = set(rng.sample(ids, round(len(ids) * pct / 100))) if pct > 0 else set()
    return [r for r in rows if r["id"] not in dropped], pct


def connect(host, user, password, root_ca):
    """Pure-Python driver (no native build), TLS verified against the account's Postgres root CA
    (verify-full: chain + host name); retries while the instance is resuming."""
    ctx = ssl.create_default_context(cadata=root_ca)
    for attempt in range(20):
        try:
            return pg8000.connect(user=user, password=password, host=host, port=5432, database="postgres",
                                  ssl_context=ctx, timeout=60)
        except (pg8000.InterfaceError, OSError):
            if attempt == 19:
                raise
            time.sleep(30)


def insert_batches(cur, table, rows, size=500):
    """Multi-row INSERT in batches (pg8000 has no execute_values)."""
    row_ph = "(" + ", ".join(["%s"] * len(COLS)) + ")"
    for i in range(0, len(rows), size):
        chunk = rows[i:i + size]
        cur.execute(f"INSERT INTO {table} ({', '.join(COLS)}) VALUES " + ", ".join([row_ph] * len(chunk)),
                    [r[c] for r in chunk for c in COLS])


def sync(conn, kept, load_date, read_n, pct):
    set_cols = ", ".join(f"{c} = EXCLUDED.{c}" for c in FIELDS + ["row_hash"])
    cur = conn.cursor()
    try:
        for stmt in [x.strip() for x in DDL.split(";") if x.strip()]:
            cur.execute(stmt)
        cur.execute("CREATE TEMP TABLE stg (LIKE afdc.ev_charging_station INCLUDING DEFAULTS) ON COMMIT DROP")
        insert_batches(cur, "stg", kept)
        cur.execute(f"""
            INSERT INTO afdc.ev_charging_station ({', '.join(COLS)})
            SELECT {', '.join(COLS)} FROM stg
            ON CONFLICT (id) DO UPDATE SET {set_cols}, loaded_at = now()
            WHERE afdc.ev_charging_station.row_hash <> EXCLUDED.row_hash
            RETURNING (xmax = 0) AS inserted""")
        flags = [row[0] for row in cur.fetchall()]
        inserted, updated = sum(flags), len(flags) - sum(flags)
        cur.execute("DELETE FROM afdc.ev_charging_station t WHERE NOT EXISTS (SELECT 1 FROM stg s WHERE s.id = t.id)")
        deleted = cur.rowcount
        cur.execute("SELECT COUNT(*) FROM afdc.ev_charging_station")
        pg_rows = cur.fetchone()[0]
        cur.execute("""INSERT INTO afdc.load_log (load_date, stations_read, sim_pct, kept, inserted, updated, deleted)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                    (load_date, read_n, round(pct, 2), len(kept), inserted, updated, deleted))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return inserted, updated, deleted, pg_rows


def log_run(session, res):
    """JSON parameter: Python None must become SQL NULL (a qmark None binds as 'None')."""
    session.sql(
        """INSERT INTO EV_DEMO.OPS.AFDC_LOAD_RUNS (load_date, status, stations_read, sim_pct, kept, inserted, updated, deleted, pg_rows, error)
           SELECT v:load_date::DATE, v:status::STRING, v:stations_read::NUMBER, v:sim_pct::FLOAT, v:kept::NUMBER,
                  v:inserted::NUMBER, v:updated::NUMBER, v:deleted::NUMBER, v:pg_rows::NUMBER, v:error::STRING
           FROM (SELECT PARSE_JSON(?) AS v)""",
        params=[json.dumps(res, default=str)],
    ).collect()


def run(session, p_load_date):
    load_date = p_load_date or datetime.date.today()
    res = {"load_date": str(load_date), "status": "FAILED"}
    try:
        host = cfg(session, "pg_host", "")
        if not host:
            raise RuntimeError("pg_host is empty: Snowflake Postgres is not available here (see sql/15)")
        lo = float(cfg(session, "afdc_sim_min_pct", "1"))
        hi = float(cfg(session, "afdc_sim_max_pct", "3"))
        session.sql("CALL EV_DEMO.OPS.SP_PG_SET_STATE('RESUME')").collect()
        rows = fetch_stations(_snowflake.get_generic_secret_string("afdc_key"))
        kept, pct = daily_sample(rows, load_date, lo, hi)
        cred = _snowflake.get_username_password("pg_cred")
        conn = connect(host, cred.username, cred.password, _snowflake.get_generic_secret_string("pg_ca"))
        try:
            ins, upd, dele, pg_rows = sync(conn, kept, load_date, len(rows), pct)
        finally:
            conn.close()
        res.update(status="OK", stations_read=len(rows), sim_pct=round(pct, 2), kept=len(kept),
                   inserted=ins, updated=upd, deleted=dele, pg_rows=pg_rows)
    except Exception as exc:  # logged in OPS.AFDC_LOAD_RUNS, then re-raised so the task run fails
        res["error"] = f"{type(exc).__name__}: {exc}"[:2000]
        log_run(session, res)
        raise
    log_run(session, res)
    return res
$$;

ALTER TASK IF EXISTS EV_DEMO.OPS.T_LOAD_AFDC_PG SUSPEND;
CREATE OR ALTER TASK EV_DEMO.OPS.T_LOAD_AFDC_PG
  WAREHOUSE = {{ warehouse }}
  SCHEDULE = 'USING CRON 0 6 * * * America/Los_Angeles'
  COMMENT = 'Daily AFDC API -> Snowflake Postgres load (CDC demo source). [EV_DEMO]'
AS
  CALL EV_DEMO.BRONZE.SP_LOAD_AFDC_TO_PG();

-- Resume the task and run the first load only where the instance exists
BEGIN
  IF ($pg_host <> '') THEN
    ALTER TASK EV_DEMO.OPS.T_LOAD_AFDC_PG RESUME;
    LET runs NUMBER := (SELECT COUNT(*) FROM EV_DEMO.OPS.AFDC_LOAD_RUNS WHERE status = 'OK');
    IF (runs = 0) THEN
      CALL EV_DEMO.BRONZE.SP_LOAD_AFDC_TO_PG();
    END IF;
  END IF;
END;

{% else %}
-- charging_enabled = false: record it for the readiness check, create nothing
USE ROLE EV_ENGINEER;
MERGE INTO EV_DEMO.OPS.DEPLOY_CONFIG t
USING (SELECT 'charging_enabled' AS key, 'false' AS value) s ON t.key = s.key
WHEN MATCHED THEN UPDATE SET t.value = s.value, t.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (key, value) VALUES (s.key, s.value);
{% endif %}
