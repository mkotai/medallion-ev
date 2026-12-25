--!jinja
-- =============================================================================
-- sql/17_charging_silver.sql — Silver for the AFDC charging stations (Openflow CDC)
--   BRONZE_AFDC.EV_CHARGING_STATION (replicated by step 16, soft deletes) ->
--   SILVER.EV_CHARGING_STATION (Dynamic Iceberg Table, incremental) +
--   SILVER.EV_STATION_QUARANTINE (DQ, native). Same patterns as sql/03_silver.sql.
--   1. Access: BRONZE_AFDC belongs to the Openflow runtime role. EV_ENGINEER gets SELECT and
--      the table gets CHANGE_TRACKING (needed by an incremental DT owned by another role).
--      Re-applied on every run: if the connector recreates the table (re-snapshot), re-run
--      this step (readiness check CHARGING_SILVER flags it).
--   2. DQ rules for stations in GOVERNANCE.DQ_RULES (same catalog as the vehicles).
--   3. SILVER.EV_CHARGING_STATION: 1 row per station, removed stations kept
--      (is_active = FALSE, removed_at) so consumers can show what the CDC deleted.
--      NREL updated_at is NOT carried: it is bumped in bulk without attribute changes
--      (it is also out of the source row_hash, sql/15).
--   4. SILVER.EV_STATION_QUARANTINE: station x violated rule; CRITICAL excluded from Silver.
-- Role: ACCOUNTADMIN (access), then EV_ENGINEER (owner).
-- Requires step 16 (BRONZE_AFDC populated). Skipped when openflow_enabled = false.
-- =============================================================================
{% set enabled = (openflow_enabled | default('true')) | lower == 'true'
                 and (charging_enabled | default('true')) | lower == 'true' %}
{% if enabled %}
-- -----------------------------------------------------------------------------
-- 1. Access to the Openflow-owned Bronze table
-- -----------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

GRANT SELECT ON TABLE EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION TO ROLE EV_ENGINEER;
ALTER TABLE EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION SET CHANGE_TRACKING = TRUE;

USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

-- -----------------------------------------------------------------------------
-- 2. DQ rules (CRITICAL = excluded from Silver; WARNING = kept and logged)
--    Location rule uses the WA bounding box (lat 45.5..49.1, lon -124.9..-116.9).
-- -----------------------------------------------------------------------------
MERGE INTO EV_DEMO.GOVERNANCE.DQ_RULES t
USING (
  SELECT * FROM VALUES
    ('STATION_ID_NULL',          'CRITICAL', 'SILVER', 'Completeness', 'Charging station id missing (business key)'),
    ('STATION_LOCATION_INVALID', 'CRITICAL', 'SILVER', 'Validity',     'Station coordinates missing or outside the Washington bounding box'),
    ('STATION_NO_PORTS',         'WARNING',  'SILVER', 'Completeness', 'Station without any Level 1, Level 2 or DC fast port'),
    ('STATION_STATE_NOT_WA',     'WARNING',  'SILVER', 'Consistency',  'Station state is not WA (source query filters WA)'),
    ('STATION_STATUS_UNMAPPED',  'WARNING',  'SILVER', 'Validity',     'Station status code not E (available), P (planned) or T (temporarily unavailable)'),
    ('STATION_NAME_MISSING',     'WARNING',  'SILVER', 'Completeness', 'Station name missing')
  AS v(rule_code, severity, layer, dq_dimension, description)
) s ON t.rule_code = s.rule_code
WHEN MATCHED THEN UPDATE SET severity = s.severity, layer = s.layer, dq_dimension = s.dq_dimension, description = s.description
WHEN NOT MATCHED THEN INSERT VALUES (s.rule_code, s.severity, s.layer, s.dq_dimension, s.description);

-- -----------------------------------------------------------------------------
-- 3. SILVER.EV_CHARGING_STATION (Iceberg on GCS, like the other Silver tables)
--    TARGET_LAG = DOWNSTREAM: refreshed when the Gold (sql/18, DIM_CHARGING_STATION, 15 minutes)
--    needs it. A refresh with no Bronze change is NO_DATA (no warehouse). location_wkt follows
--    EV_VEHICLE (Iceberg has no GEOGRAPHY type).
-- -----------------------------------------------------------------------------
CREATE OR ALTER DYNAMIC ICEBERG TABLE EV_DEMO.SILVER.EV_CHARGING_STATION (
  station_id       NUMBER(19, 0) COMMENT 'AFDC station id (business key; PK in Postgres)',
  station_name     STRING,
  ev_network       STRING        COMMENT 'Charging network (e.g. ChargePoint Network, Tesla)',
  status_code      STRING        COMMENT 'E | P | T',
  status           STRING        COMMENT 'Available | Planned | Temporarily unavailable',
  street_address   STRING,
  city             STRING,
  zip              STRING,
  state            STRING,
  latitude         FLOAT,
  longitude        FLOAT,
  location_wkt     STRING        COMMENT 'POINT (lon lat) of the station',
  level1_ports     NUMBER(5, 0)  COMMENT 'Level 1 EVSE ports (NULL in source -> 0)',
  level2_ports     NUMBER(5, 0)  COMMENT 'Level 2 EVSE ports (NULL in source -> 0)',
  dc_fast_ports    NUMBER(5, 0)  COMMENT 'DC fast ports (NULL in source -> 0)',
  total_ports      NUMBER(6, 0)  COMMENT 'level1 + level2 + dc_fast',
  charger_class    STRING        COMMENT 'Fastest charger: DC_FAST | LEVEL2 | LEVEL1 | NONE',
  open_date        DATE,
  is_active        BOOLEAN       COMMENT 'FALSE = removed at the source (CDC soft delete)',
  cdc_inserted_at  TIMESTAMP_NTZ(6) COMMENT 'First replicated by Openflow (_SNOWFLAKE_INSERTED_AT, UTC)',
  cdc_updated_at   TIMESTAMP_NTZ(6) COMMENT 'Last CDC change applied (_SNOWFLAKE_UPDATED_AT, UTC)',
  removed_at       TIMESTAMP_NTZ(6) COMMENT 'When the CDC delete was applied (NULL while active)',
  row_hash         STRING        COMMENT 'Source attribute hash (sql/15, without updated_at)'
)
  TARGET_LAG = DOWNSTREAM
  WAREHOUSE = {{ warehouse }}
  EXTERNAL_VOLUME = 'EV_GCS_ICEBERG_VOL'
  CATALOG = 'SNOWFLAKE'
  BASE_LOCATION = 'silver/ev_charging_station'
  REFRESH_MODE = INCREMENTAL
  INITIALIZE = ON_CREATE
  COMMENT = 'Silver: WA charging stations (AFDC via Openflow CDC), typed and cleansed; removed stations kept (Iceberg on GCS)'
AS
WITH typed AS (
  SELECT
    id                                               AS station_id,
    NULLIF(TRIM(station_name), '')                   AS station_name,
    NULLIF(TRIM(ev_network), '')                     AS ev_network,
    UPPER(NULLIF(TRIM(status_code), ''))             AS status_code,
    NULLIF(TRIM(street_address), '')                 AS street_address,
    -- all-uppercase names only (SEATTLE -> Seattle); INITCAP on all would break SeaTac, DuPont, AFB
    IFF(TRIM(city) = UPPER(TRIM(city)), INITCAP(NULLIF(TRIM(city), '')), NULLIF(TRIM(city), '')) AS city,
    NULLIF(TRIM(zip), '')                            AS zip,
    UPPER(NULLIF(TRIM(state), ''))                   AS state,
    latitude,
    longitude,
    COALESCE(ev_level1_evse_num, 0)                  AS level1_ports,
    COALESCE(ev_level2_evse_num, 0)                  AS level2_ports,
    COALESCE(ev_dc_fast_num, 0)                      AS dc_fast_ports,
    open_date,
    NOT COALESCE(_snowflake_deleted, FALSE)          AS is_active,
    _snowflake_inserted_at                           AS cdc_inserted_at,
    _snowflake_updated_at                            AS cdc_updated_at,
    row_hash
  FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION
)
SELECT
  station_id,
  station_name,
  ev_network,
  status_code,
  CASE status_code WHEN 'E' THEN 'Available' WHEN 'P' THEN 'Planned'
                   WHEN 'T' THEN 'Temporarily unavailable' END              AS status,
  street_address,
  city,
  zip,
  state,
  latitude,
  longitude,
  'POINT (' || longitude || ' ' || latitude || ')'                         AS location_wkt,
  level1_ports,
  level2_ports,
  dc_fast_ports,
  level1_ports + level2_ports + dc_fast_ports                              AS total_ports,
  CASE WHEN dc_fast_ports > 0 THEN 'DC_FAST' WHEN level2_ports > 0 THEN 'LEVEL2'
       WHEN level1_ports > 0 THEN 'LEVEL1' ELSE 'NONE' END                 AS charger_class,
  open_date,
  is_active,
  cdc_inserted_at,
  cdc_updated_at,
  IFF(is_active, NULL, cdc_updated_at)                                     AS removed_at,
  row_hash
FROM typed
-- CRITICAL rules (same predicates as the quarantine below)
WHERE station_id IS NOT NULL
  AND latitude BETWEEN 45.5 AND 49.1
  AND longitude BETWEEN -124.9 AND -116.9
QUALIFY ROW_NUMBER() OVER (PARTITION BY station_id ORDER BY cdc_updated_at DESC) = 1;

-- -----------------------------------------------------------------------------
-- 4. SILVER.EV_STATION_QUARANTINE (native: operational table, keeps the raw record)
--    One UNION ALL branch per rule (not the array + LATERAL FLATTEN of EV_QUARANTINE): FLATTEN in
--    an incremental DT over this CDC table (updates + deletes) fails with an internal error
--    (incidents 3925114, 9651729, 7133758 on 2026-12-23). Rules stay data-driven by code.
--    No duplicate-key rule: id is the Postgres PK and the connector's merge key, so Bronze has
--    one row per station; the Silver keeps a QUALIFY as a safeguard only.
-- -----------------------------------------------------------------------------
CREATE OR ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_STATION_QUARANTINE (
  station_id           NUMBER(19, 0) COMMENT 'NULL when the id itself is missing',
  rule_code            STRING  COMMENT 'FK to GOVERNANCE.DQ_RULES',
  severity             STRING  COMMENT 'CRITICAL | WARNING',
  excluded_from_silver BOOLEAN COMMENT 'TRUE for CRITICAL',
  offending_value      VARIANT COMMENT 'Value(s) that violated the rule',
  is_active            BOOLEAN COMMENT 'FALSE = station removed at the source',
  record               OBJECT  COMMENT 'Full Bronze record for diagnosis',
  cdc_updated_at       TIMESTAMP_NTZ(6) COMMENT 'Last CDC change applied (UTC)'
)
  TARGET_LAG = '15 minutes'
  WAREHOUSE = {{ warehouse }}
  REFRESH_MODE = INCREMENTAL
  INITIALIZE = ON_CREATE
  COMMENT = 'Silver DQ: charging station x violated rule (CRITICAL excluded from EV_CHARGING_STATION, WARNING logged)'
AS
WITH src AS (
  SELECT
    id AS station_id, station_name, status_code, state, latitude, longitude,
    ev_level1_evse_num, ev_level2_evse_num, ev_dc_fast_num,
    NOT COALESCE(_snowflake_deleted, FALSE) AS is_active,
    _snowflake_updated_at AS cdc_updated_at,
    OBJECT_CONSTRUCT_KEEP_NULL(
      'id', id, 'station_name', station_name, 'ev_network', ev_network, 'status_code', status_code,
      'street_address', street_address, 'city', city, 'zip', zip, 'state', state,
      'latitude', latitude, 'longitude', longitude, 'ev_level1_evse_num', ev_level1_evse_num,
      'ev_level2_evse_num', ev_level2_evse_num, 'ev_dc_fast_num', ev_dc_fast_num,
      'open_date', open_date, '_snowflake_deleted', _snowflake_deleted) AS record
  FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION
)
SELECT station_id, 'STATION_ID_NULL' AS rule_code, 'CRITICAL' AS severity, TRUE AS excluded_from_silver,
       record:id AS offending_value, is_active, record, cdc_updated_at
FROM src WHERE station_id IS NULL
UNION ALL
SELECT station_id, 'STATION_LOCATION_INVALID', 'CRITICAL', TRUE,
       OBJECT_CONSTRUCT_KEEP_NULL('latitude', latitude, 'longitude', longitude)::VARIANT, is_active, record, cdc_updated_at
FROM src WHERE NOT (COALESCE(latitude BETWEEN 45.5 AND 49.1, FALSE) AND COALESCE(longitude BETWEEN -124.9 AND -116.9, FALSE))
UNION ALL
SELECT station_id, 'STATION_NO_PORTS', 'WARNING', FALSE,
       OBJECT_CONSTRUCT_KEEP_NULL('level1', ev_level1_evse_num, 'level2', ev_level2_evse_num, 'dc_fast', ev_dc_fast_num)::VARIANT,
       is_active, record, cdc_updated_at
FROM src WHERE COALESCE(ev_level1_evse_num, 0) + COALESCE(ev_level2_evse_num, 0) + COALESCE(ev_dc_fast_num, 0) = 0
UNION ALL
SELECT station_id, 'STATION_STATE_NOT_WA', 'WARNING', FALSE, record:state, is_active, record, cdc_updated_at
FROM src WHERE COALESCE(UPPER(TRIM(state)), '') <> 'WA'
UNION ALL
SELECT station_id, 'STATION_STATUS_UNMAPPED', 'WARNING', FALSE, record:status_code, is_active, record, cdc_updated_at
FROM src WHERE COALESCE(UPPER(TRIM(status_code)), '') NOT IN ('E', 'P', 'T')
UNION ALL
SELECT station_id, 'STATION_NAME_MISSING', 'WARNING', FALSE, record:station_name, is_active, record, cdc_updated_at
FROM src WHERE NULLIF(TRIM(station_name), '') IS NULL;

-- Validation 1: violations per rule
SELECT q.rule_code, q.severity, COUNT(*) AS stations
FROM EV_DEMO.SILVER.EV_STATION_QUARANTINE q
GROUP BY 1, 2
ORDER BY 2, 1;

-- Validation 2: reconciliation Bronze = Silver + stations with CRITICAL violations
SELECT
  (SELECT COUNT(*) FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION)                     AS bronze_rows,
  (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_CHARGING_STATION)                          AS silver_rows,
  (SELECT COUNT(DISTINCT station_id) FROM EV_DEMO.SILVER.EV_STATION_QUARANTINE
     WHERE excluded_from_silver)                                                     AS critical_stations,
  bronze_rows = silver_rows + critical_stations                                      AS reconciled;

SHOW DYNAMIC TABLES LIKE 'EV_%STATION%' IN SCHEMA EV_DEMO.SILVER;
{% else %}
-- openflow_enabled = false (or charging disabled): no Bronze to build on, create nothing
SELECT 'Step 17 skipped: openflow_enabled or charging_enabled is false' AS status;
{% endif %}
