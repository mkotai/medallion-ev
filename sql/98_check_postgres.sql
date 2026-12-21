-- =============================================================================
-- sql/98_check_postgres.sql: read-only check of the Snowflake Postgres source (step 15)
--   Connects to instance EV_PG through the step 15 integration and secrets (TLS
--   verified with the account root CA) and returns one row per check: connection,
--   table afdc.ev_charging_station (rows, key, coordinates, cities), top cities,
--   sample rows, afdc.load_log and wal_level (logical = ready for CDC).
--   Temporary procedure (WITH ... AS PROCEDURE): nothing is created in the account.
-- Run in a Workspace SQL file as ACCOUNTADMIN or EV_ENGINEER (select all, Run).
-- =============================================================================
WITH pg_check AS PROCEDURE()
RETURNS TABLE (section STRING, item STRING, value STRING)
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'pg8000')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (EV_AFDC_PG_EAI)
SECRETS = ('pg_cred' = EV_DEMO.OPS.EV_PG_APP_CRED, 'pg_ca' = EV_DEMO.OPS.EV_PG_ROOT_CA)
AS
$$
import ssl

import _snowflake
import pg8000


def run(session):
    host = session.sql("SELECT value FROM EV_DEMO.OPS.DEPLOY_CONFIG WHERE key = 'pg_host'").collect()[0][0]
    cred = _snowflake.get_username_password("pg_cred")
    conn = pg8000.connect(user=cred.username, password=cred.password, host=host, port=5432, database="postgres",
                          ssl_context=ssl.create_default_context(cadata=_snowflake.get_generic_secret_string("pg_ca")))
    rows = []
    try:
        cur = conn.cursor()
        cur.execute("SELECT current_database(), current_user, split_part(version(), ' on ', 1)")
        db, user, version = cur.fetchone()
        rows += [("1. connection", "host", host), ("1. connection", "database / user", f"{db} / {user}"),
                 ("1. connection", "version", version)]

        cur.execute("""SELECT COUNT(*), COUNT(DISTINCT id),
                              COUNT(*) FILTER (WHERE latitude IS NULL OR longitude IS NULL),
                              COUNT(DISTINCT city), SUM(ev_level2_evse_num), SUM(ev_dc_fast_num),
                              MAX(loaded_at)::text
                       FROM afdc.ev_charging_station""")
        n, ids, no_geo, cities, l2, dc, last = cur.fetchone()
        rows += [("2. afdc.ev_charging_station", "rows", str(n)),
                 ("2. afdc.ev_charging_station", "distinct id (primary key)", str(ids)),
                 ("2. afdc.ev_charging_station", "rows without latitude/longitude", str(no_geo)),
                 ("2. afdc.ev_charging_station", "cities", str(cities)),
                 ("2. afdc.ev_charging_station", "level 2 / DC fast ports", f"{l2} / {dc}"),
                 ("2. afdc.ev_charging_station", "last loaded_at (UTC)", last)]

        cur.execute("""SELECT string_agg(column_name || ' ' || data_type, ', ' ORDER BY ordinal_position)
                       FROM information_schema.columns
                       WHERE table_schema = 'afdc' AND table_name = 'ev_charging_station'""")
        rows.append(("2. afdc.ev_charging_station", "columns", cur.fetchone()[0]))

        cur.execute("SELECT city, COUNT(*) FROM afdc.ev_charging_station GROUP BY city ORDER BY 2 DESC LIMIT 5")
        rows += [("3. top cities", city, str(c)) for city, c in cur.fetchall()]

        cur.execute("""SELECT id, station_name, city, zip, ev_network, ev_level2_evse_num, ev_dc_fast_num
                       FROM afdc.ev_charging_station ORDER BY id LIMIT 5""")
        rows += [("4. sample", str(r[0]), f"{r[1]} | {r[2]} {r[3]} | {r[4]} | L2 {r[5]} DC {r[6]}")
                 for r in cur.fetchall()]

        cur.execute("""SELECT load_id, load_date::text, run_at::text, sim_pct, kept, inserted, updated, deleted
                       FROM afdc.load_log ORDER BY load_id""")
        rows += [("5. afdc.load_log", f"load {r[0]} ({r[1]})",
                  f"run {r[2]} | sim {r[3]}% | kept {r[4]} | +{r[5]} ~{r[6]} -{r[7]}") for r in cur.fetchall()]

        cur.execute("SELECT setting FROM pg_settings WHERE name = 'wal_level'")
        rows.append(("6. CDC readiness", "wal_level", cur.fetchone()[0]))
    finally:
        conn.close()
    return session.create_dataframe(rows, schema=["section", "item", "value"])
$$
CALL pg_check();
