-- =============================================================================
-- 02_silver.sql — Silver layer: typed Dynamic Iceberg Tables (INCREMENTAL)
-- Role: EV_ENGINEER (owner). Idempotent. Requires 01_bronze.sql and
-- 01a_external_volume_gcs.sql.
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE COMPUTE_WH;

-- -----------------------------------------------------------------------------
-- 6. Silver typed table: DYNAMIC ICEBERG TABLE on customer GCS
--    Why Iceberg here: Silver is the layer opened to external engines
--    (Spark/Trino/DuckDB) via Horizon Iceberg REST catalog. Gold stays native
--    (Fail-safe + Snowflake-internal consumption). See docs journal, item 21.
--    Why Dynamic Table: declarative refresh + dependency tracking; no task code.
--    REFRESH_MODE = INCREMENTAL (explicit): a new monthly file only processes
--    its own Bronze rows. Explicit mode makes CREATE fail if a construct would
--    force FULL, instead of silently falling back (AUTO picked FULL when the
--    parse was a Python UDTF via LATERAL; parsing moved to Bronze ingestion).
--    Grain: 1 row per vehicle per snapshot -> key (dol_vehicle_id, snapshot_date).
--    History of monthly snapshots is kept (user decision).
--    TARGET_LAG = DOWNSTREAM: refresh only when a consumer (Gold) needs it ->
--    minimizes cross-cloud writes (AWS compute -> GCS, egress billed as DATA_LAKE).
--    Types are Iceberg v2-friendly: no GEOGRAPHY/VARIANT. Location as
--    latitude/longitude DOUBLE + WKT string; GEOGRAPHY is rebuilt in native Gold.
--    Critical-rule violations are excluded here and captured in EV_QUARANTINE
--    (item 8) with the same predicates. Year rule uses snapshot_date (not
--    CURRENT_DATE) to keep the definition deterministic.
--    Not stored (normalized away): source publication date -> Bronze
--    (EV_SOURCE_FILES.source_rows_updated_at) via load_id.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE DYNAMIC ICEBERG TABLE EV_DEMO.SILVER.EV_VEHICLE (
  dol_vehicle_id        NUMBER(19, 0) COMMENT 'DOL unique vehicle id (business key with snapshot_date)',
  snapshot_date         DATE          COMMENT 'Snapshot reference date ("registered as of")',
  vin_1_10              STRING        COMMENT 'First 10 VIN characters',
  model_year            NUMBER(4, 0),
  make                  STRING,
  model                 STRING,
  ev_type               STRING        COMMENT 'Source label (Battery/Plug-in Hybrid Electric Vehicle)',
  ev_type_code          STRING        COMMENT 'BEV | PHEV',
  cafv_eligibility      STRING        COMMENT 'Source CAFV label',
  cafv_code             STRING        COMMENT 'ELIGIBLE | NOT_ELIGIBLE_LOW_RANGE | UNKNOWN_NOT_RESEARCHED',
  electric_range        NUMBER(5, 0)  COMMENT 'Miles; 0 = not researched (source note 4)',
  range_researched      BOOLEAN       COMMENT 'electric_range > 0',
  base_msrp             NUMBER(12, 0) COMMENT 'USD; 0 = unknown',
  msrp_known            BOOLEAN       COMMENT 'base_msrp > 0',
  state                 STRING,
  county                STRING,
  city                  STRING,
  postal_code           STRING,
  in_wa                 BOOLEAN       COMMENT 'Registered owner resides in Washington',
  legislative_district  NUMBER(3, 0),
  census_tract_2020     STRING        COMMENT '11-digit GEOID (state+county+tract)',
  state_fips            STRING,
  county_fips           STRING,
  electric_utility      STRING        COMMENT 'Raw; "|" same type, "||" different types (bridge: EV_VEHICLE_UTILITY)',
  latitude              FLOAT,
  longitude             FLOAT,
  location_wkt          STRING        COMMENT 'POINT (lon lat), ZIP centroid',
  load_id               STRING        COMMENT 'FK to BRONZE.EV_SOURCE_FILES (lineage, publication date)',
  socrata_row_id        STRING        COMMENT 'Source row id (lineage)',
  schema_hash           STRING        COMMENT 'Source schema fingerprint',
  snapshot_date_source  STRING        COMMENT 'META_PERIOD_OF_TIME | FALLBACK_ROWS_UPDATED'
)
  TARGET_LAG = DOWNSTREAM
  WAREHOUSE = COMPUTE_WH
  EXTERNAL_VOLUME = 'EV_GCS_ICEBERG_VOL'
  CATALOG = 'SNOWFLAKE'
  BASE_LOCATION = 'silver/ev_vehicle'
  REFRESH_MODE = INCREMENTAL
  INITIALIZE = ON_CREATE
  COMMENT = 'Silver: typed, cleansed, deduplicated EV registrations per snapshot (Iceberg on GCS)'
AS
WITH parsed AS (
  -- INNER JOIN (not LATERAL): incremental refresh supported. The files table
  -- acts as commit marker: rows of an unfinished load are not visible.
  SELECT
    r.load_id,
    f.loaded_at,
    r.socrata_row_id,
    f.schema_hash,
    f.snapshot_date,
    f.snapshot_date_source,
    r.record AS r
  FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS r
  INNER JOIN EV_DEMO.BRONZE.EV_SOURCE_FILES f
    ON f.load_id = r.load_id
),
typed AS (
  SELECT
    TRY_TO_NUMBER(r:dol_vehicle_id::STRING)            AS dol_vehicle_id,
    snapshot_date,
    UPPER(TRIM(r:vin_1_10::STRING))                     AS vin_1_10,
    TRY_TO_NUMBER(r:model_year::STRING)                 AS model_year,
    UPPER(TRIM(r:make::STRING))                         AS make,
    UPPER(TRIM(r:model::STRING))                        AS model,
    TRIM(r:ev_type::STRING)                             AS ev_type,
    CASE
      WHEN r:ev_type::STRING ILIKE '%(BEV)%'  THEN 'BEV'
      WHEN r:ev_type::STRING ILIKE '%(PHEV)%' THEN 'PHEV'
    END                                                 AS ev_type_code,
    TRIM(r:cafv_type::STRING)                           AS cafv_eligibility,
    CASE
      WHEN r:cafv_type::STRING ILIKE 'Clean Alternative Fuel Vehicle Eligible' THEN 'ELIGIBLE'
      WHEN r:cafv_type::STRING ILIKE 'Not eligible%'                           THEN 'NOT_ELIGIBLE_LOW_RANGE'
      WHEN r:cafv_type::STRING ILIKE 'Eligibility unknown%'                    THEN 'UNKNOWN_NOT_RESEARCHED'
    END                                                 AS cafv_code,
    TRY_TO_NUMBER(r:electric_range::STRING)             AS electric_range,
    TRY_TO_NUMBER(r:base_msrp::STRING)                  AS base_msrp,
    UPPER(TRIM(r:state::STRING))                        AS state,
    TRIM(r:county::STRING)                              AS county,
    TRIM(r:city::STRING)                                AS city,
    TRIM(r:zip_code::STRING)                            AS postal_code,
    TRY_TO_NUMBER(r:legislative_district::STRING)       AS legislative_district,
    TRIM(r:_2020_census_tract::STRING)                  AS census_tract_2020,
    NULLIF(TRIM(r:electric_utility::STRING), '')        AS electric_utility,
    r:geocoded_column::STRING                           AS location_wkt,
    load_id,
    loaded_at,
    socrata_row_id,
    schema_hash,
    snapshot_date_source
  FROM parsed
)
SELECT
  dol_vehicle_id,
  snapshot_date,
  vin_1_10,
  model_year,
  make,
  model,
  ev_type,
  ev_type_code,
  cafv_eligibility,
  cafv_code,
  electric_range,
  electric_range > 0                                    AS range_researched,
  base_msrp,
  base_msrp > 0                                         AS msrp_known,
  state,
  county,
  city,
  postal_code,
  state = 'WA'                                          AS in_wa,
  legislative_district,
  census_tract_2020,
  LEFT(census_tract_2020, 2)                            AS state_fips,
  SUBSTR(census_tract_2020, 3, 3)                       AS county_fips,
  electric_utility,
  REGEXP_SUBSTR(location_wkt, 'POINT \\(([-0-9.]+) ([-0-9.]+)\\)', 1, 1, 'e', 2)::FLOAT AS latitude,
  REGEXP_SUBSTR(location_wkt, 'POINT \\(([-0-9.]+) ([-0-9.]+)\\)', 1, 1, 'e', 1)::FLOAT AS longitude,
  location_wkt,
  load_id,
  socrata_row_id,
  schema_hash,
  snapshot_date_source
FROM typed
WHERE dol_vehicle_id IS NOT NULL
  AND model_year BETWEEN 1997 AND YEAR(snapshot_date) + 1
  AND (electric_range IS NULL OR electric_range >= 0)
  AND ev_type_code IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY dol_vehicle_id, snapshot_date
  ORDER BY loaded_at DESC, socrata_row_id
) = 1;

-- Validation: rows, key uniqueness, refresh mode chosen by Snowflake
SELECT COUNT(*) AS silver_rows,
       COUNT(DISTINCT dol_vehicle_id, snapshot_date) AS distinct_keys
FROM EV_DEMO.SILVER.EV_VEHICLE;

SHOW DYNAMIC TABLES LIKE 'EV_VEHICLE' IN SCHEMA EV_DEMO.SILVER;
