--!jinja
-- =============================================================================
-- 03_silver.sql — Silver layer: typed Dynamic Iceberg Tables (INCREMENTAL)
-- Role: EV_ENGINEER (owner). Idempotent: Dynamic Tables use CREATE OR ALTER,
-- Run through deploy.sql (Jinja template: values come from its config block).
-- so re-running with an unchanged definition does not reinitialize them
-- (verified 2026-12-12 on DYNAMIC ICEBERG TABLE); a definition/column change
-- triggers one reinitialization. CREATE OR REPLACE would always reinitialize.
-- Requires 01_external_volume_gcs.sql and 02_bronze.sql.
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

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
--    Cleansing conventions: codes/entity names UPPER (make, model, utility);
--    geography as delivered (Title Case county/city). Unknown values are not
--    invented: model -> 'UNKNOWN' + model_known flag; VIN validity flagged
--    (vin_valid) and reported by DQ as warnings, not excluded.
--    *_known_* columns (NULLIF 0) make AVG/MIN correct without extra filters.
--    Not stored (normalized away): source publication date -> Bronze
--    (EV_SOURCE_FILES.source_rows_updated_at) via load_id.
-- -----------------------------------------------------------------------------
CREATE OR ALTER DYNAMIC ICEBERG TABLE EV_DEMO.SILVER.EV_VEHICLE (
  dol_vehicle_id        NUMBER(19, 0) COMMENT 'DOL unique vehicle id (business key with snapshot_date)',
  snapshot_date         DATE          COMMENT 'Snapshot reference date ("registered as of")',
  vin_1_10              STRING        COMMENT 'First 10 VIN characters',
  vin_valid             BOOLEAN       COMMENT '10 chars of the VIN alphabet (no I, O, Q)',
  model_year            NUMBER(4, 0),
  make                  STRING,
  model                 STRING        COMMENT 'UPPER; UNKNOWN when missing in source (model_known = FALSE)',
  model_known           BOOLEAN       COMMENT 'Source model present (32 VOLVO 2023 BEV missing in 2023-01-31)',
  ev_type               STRING        COMMENT 'Source label (Battery/Plug-in Hybrid Electric Vehicle)',
  ev_type_code          STRING        COMMENT 'BEV | PHEV',
  cafv_eligibility      STRING        COMMENT 'Source CAFV label',
  cafv_code             STRING        COMMENT 'ELIGIBLE | NOT_ELIGIBLE_LOW_RANGE | UNKNOWN_NOT_RESEARCHED',
  electric_range        NUMBER(5, 0)  COMMENT 'Miles; 0 = not researched (source note 4)',
  range_researched      BOOLEAN       COMMENT 'electric_range > 0',
  electric_range_known_mi NUMBER(5, 0) COMMENT 'NULLIF(electric_range, 0): safe for AVG/MIN',
  base_msrp             NUMBER(12, 0) COMMENT 'USD; 0 = unknown',
  msrp_known            BOOLEAN       COMMENT 'base_msrp > 0',
  base_msrp_known_usd   NUMBER(12, 0) COMMENT 'NULLIF(base_msrp, 0): safe for AVG/MIN',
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
  utility_count         NUMBER(3, 0)  COMMENT 'Utilities serving the address (0 when missing); = bridge utilities_in_vehicle',
  utility_type_groups   NUMBER(3, 0)  COMMENT 'Ownership-type groups ("||" groups; 0 when missing)',
  latitude              FLOAT,
  longitude             FLOAT,
  location_wkt          STRING        COMMENT 'POINT (lon lat), ZIP centroid',
  load_id               STRING        COMMENT 'FK to BRONZE.EV_SOURCE_FILES (lineage, publication date)',
  socrata_row_id        STRING        COMMENT 'Source row id (lineage)',
  schema_hash           STRING        COMMENT 'Source schema fingerprint',
  snapshot_date_source  STRING        COMMENT 'META_PERIOD_OF_TIME | FALLBACK_ROWS_UPDATED'
)
  TARGET_LAG = DOWNSTREAM
  WAREHOUSE = {{ warehouse }}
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
    NULLIF(UPPER(TRIM(r:model::STRING)), '')            AS model,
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
  REGEXP_LIKE(vin_1_10, '^[A-HJ-NPR-Z0-9]{10}$')        AS vin_valid,
  model_year,
  make,
  COALESCE(typed.model, 'UNKNOWN')                      AS model,
  typed.model IS NOT NULL                               AS model_known,  -- qualified: source value, not the COALESCE alias
  ev_type,
  ev_type_code,
  cafv_eligibility,
  cafv_code,
  electric_range,
  electric_range > 0                                    AS range_researched,
  NULLIF(electric_range, 0)                             AS electric_range_known_mi,
  base_msrp,
  base_msrp > 0                                         AS msrp_known,
  NULLIF(base_msrp, 0)                                  AS base_msrp_known_usd,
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
  COALESCE(ARRAY_SIZE(SPLIT(REPLACE(electric_utility, '||', '|'), '|')), 0) AS utility_count,
  COALESCE(ARRAY_SIZE(SPLIT(electric_utility, '||')), 0)                   AS utility_type_groups,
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

-- -----------------------------------------------------------------------------
-- 7. Bridge vehicle x snapshot x electric utility: DYNAMIC ICEBERG TABLE
--    Source field electric_utility packs several utilities: "||" separates
--    utilities of different ownership types, "|" utilities of the same type.
--    The type name is not in the source, only the group order (type_group_seq).
--    Why a bridge: count vehicles per utility without fanning out EV_VEHICLE
--    (1 row per vehicle). allocation_weight = 1/n splits each vehicle across
--    the utilities serving it, so SUM(allocation_weight) = vehicle count.
--    Why LATERAL FLATTEN(SPLIT(...)): the only LATERAL form compatible with
--    INCREMENTAL refresh (SPLIT_TO_TABLE is a table function -> FULL). INDEX
--    is used for positions; the FLATTEN SEQ column would also force FULL.
--    Counts per vehicle use a window function (incremental-compatible).
--    Source = SILVER.EV_VEHICLE (reuses typing/dedup; incremental DT on top of
--    an incremental DT). Vehicles without utility (87) produce no rows;
--    coverage is measured on EV_VEHICLE.
--    Profiled 2026-12-12: 40,865 rows, 57 utilities, 0 empty elements,
--    0 duplicate utility per vehicle, max 3 type groups, max 2 per group.
-- -----------------------------------------------------------------------------
CREATE OR ALTER DYNAMIC ICEBERG TABLE EV_DEMO.SILVER.EV_VEHICLE_UTILITY (
  dol_vehicle_id         NUMBER(19, 0) COMMENT 'Vehicle (key with snapshot_date, utility_name)',
  snapshot_date          DATE          COMMENT 'Snapshot reference date (join to EV_VEHICLE)',
  utility_name           STRING        COMMENT 'Electric utility serving the address (TRIM/UPPER)',
  type_group_seq         NUMBER(3, 0)  COMMENT '1-based position of the "||" group (different ownership type)',
  seq_in_group           NUMBER(3, 0)  COMMENT '1-based position inside the "|" group (same ownership type)',
  type_groups_in_vehicle NUMBER(3, 0)  COMMENT 'Number of ownership-type groups for the vehicle',
  utilities_in_vehicle   NUMBER(3, 0)  COMMENT 'Number of utilities for the vehicle',
  allocation_weight      FLOAT         COMMENT '1 / utilities_in_vehicle; SUM = vehicle count',
  is_shared_territory    BOOLEAN       COMMENT 'Address in overlapping service territories (>1 utility)',
  load_id                STRING        COMMENT 'FK to BRONZE.EV_SOURCE_FILES (lineage)'
)
  TARGET_LAG = DOWNSTREAM
  WAREHOUSE = {{ warehouse }}
  EXTERNAL_VOLUME = 'EV_GCS_ICEBERG_VOL'
  CATALOG = 'SNOWFLAKE'
  BASE_LOCATION = 'silver/ev_vehicle_utility'
  REFRESH_MODE = INCREMENTAL
  INITIALIZE = ON_CREATE
  COMMENT = 'Silver bridge: vehicle x snapshot x electric utility (Iceberg on GCS)'
AS
WITH split AS (
  SELECT
    v.dol_vehicle_id,
    v.snapshot_date,
    UPPER(TRIM(u.value::STRING))                AS utility_name,
    g.index + 1                                 AS type_group_seq,
    u.index + 1                                 AS seq_in_group,
    ARRAY_SIZE(SPLIT(v.electric_utility, '||')) AS type_groups_in_vehicle,
    v.load_id
  FROM EV_DEMO.SILVER.EV_VEHICLE v,
       LATERAL FLATTEN(INPUT => SPLIT(v.electric_utility, '||')) g,
       LATERAL FLATTEN(INPUT => SPLIT(g.value::STRING, '|')) u
  WHERE v.electric_utility IS NOT NULL
)
SELECT
  dol_vehicle_id,
  snapshot_date,
  utility_name,
  type_group_seq,
  seq_in_group,
  type_groups_in_vehicle,
  COUNT(*) OVER (PARTITION BY dol_vehicle_id, snapshot_date)       AS utilities_in_vehicle,
  -- FLOAT division: NUMBER division truncates to 6 decimals (1/3 = 0.333333)
  -- and SUM(allocation_weight) would drift from the vehicle count.
  1::FLOAT / COUNT(*) OVER (PARTITION BY dol_vehicle_id, snapshot_date) AS allocation_weight,
  COUNT(*) OVER (PARTITION BY dol_vehicle_id, snapshot_date) > 1   AS is_shared_territory,
  load_id
FROM split
WHERE utility_name <> '';

-- Validation: SUM(allocation_weight) = vehicles with utility; refresh mode
SELECT COUNT(*)                                           AS bridge_rows,
       COUNT(DISTINCT dol_vehicle_id, snapshot_date)      AS vehicles,
       ROUND(SUM(allocation_weight), 6)                   AS allocated_vehicles,
       COUNT(DISTINCT utility_name)                       AS utilities,
       COUNT_IF(is_shared_territory)                      AS shared_rows
FROM EV_DEMO.SILVER.EV_VEHICLE_UTILITY;

SHOW DYNAMIC TABLES LIKE 'EV_VEHICLE_UTILITY' IN SCHEMA EV_DEMO.SILVER;

-- -----------------------------------------------------------------------------
-- 8. Data quality: rules catalog + quarantine
--    GOVERNANCE.DQ_RULES: single catalog of rule codes, severity and action;
--    used by docs, alerts and the Semantic View (what each code means).
--    SILVER.EV_QUARANTINE: 1 row per source record x violated rule.
--      CRITICAL -> record excluded from SILVER.EV_VEHICLE (same predicates as
--                  its WHERE/QUALIFY); WARNING -> kept in Silver, only logged.
--    Why NATIVE (not Iceberg): operational table, no external consumer; keeps
--      the raw record as OBJECT for diagnosis (Iceberg would need v3 VARIANT).
--    Why a Dynamic Table: same incremental cadence as Silver; a new monthly
--      file only evaluates its own rows. Rules are expressed as an array of
--      violations + LATERAL FLATTEN (incremental-compatible); duplicate-key
--      detection uses ROW_NUMBER (window, incremental-compatible).
--    Trade-off: rule predicates are repeated here and in EV_VEHICLE's WHERE.
--      Drift is caught by the reconciliation check below
--      (bronze rows = silver rows + records with CRITICAL violations).
--      Alternative: an intermediate typed DT feeding both (single source of
--      typing/rules) at the cost of one more table and refresh.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS EV_DEMO.GOVERNANCE.DQ_RULES (
  rule_code   STRING NOT NULL,
  severity    STRING NOT NULL COMMENT 'CRITICAL = excluded from Silver; WARNING = kept and logged',
  layer       STRING NOT NULL,
  dq_dimension STRING        COMMENT 'Completeness | Validity | Uniqueness | Consistency',
  description STRING,
  CONSTRAINT pk_dq_rules PRIMARY KEY (rule_code) RELY
) COMMENT = 'Data quality rules catalog';

MERGE INTO EV_DEMO.GOVERNANCE.DQ_RULES t
USING (
  SELECT * FROM VALUES
    ('DOL_ID_NULL_OR_INVALID',  'CRITICAL', 'SILVER', 'Completeness', 'DOL Vehicle ID missing or not numeric (business key)'),
    ('MODEL_YEAR_OUT_OF_RANGE', 'CRITICAL', 'SILVER', 'Validity',     'Model year missing or outside 1997..YEAR(snapshot_date)+1'),
    ('ELECTRIC_RANGE_NEGATIVE', 'CRITICAL', 'SILVER', 'Validity',     'Electric range < 0 (0 is valid: not researched)'),
    ('EV_TYPE_UNMAPPED',        'CRITICAL', 'SILVER', 'Validity',     'Electric Vehicle Type not BEV or PHEV'),
    ('DUPLICATE_KEY',           'CRITICAL', 'SILVER', 'Uniqueness',   'Same (dol_vehicle_id, snapshot_date) repeated; latest load kept'),
    ('MODEL_MISSING',           'WARNING',  'SILVER', 'Completeness', 'Model missing in source; stored as UNKNOWN'),
    ('VIN_INVALID',             'WARNING',  'SILVER', 'Validity',     'VIN prefix not 10 chars of VIN alphabet (no I, O, Q)'),
    ('GEOGRAPHY_MISSING',       'WARNING',  'SILVER', 'Completeness', 'County, city or census tract missing'),
    ('LOCATION_MISSING',        'WARNING',  'SILVER', 'Completeness', 'Vehicle location (ZIP centroid point) missing'),
    ('WA_UTILITY_MISSING',      'WARNING',  'SILVER', 'Completeness', 'WA address without electric utility (blank expected only outside WA)'),
    ('CAFV_UNMAPPED',           'WARNING',  'SILVER', 'Validity',     'CAFV eligibility label not in the 3 known values')
  AS v(rule_code, severity, layer, dq_dimension, description)
) s ON t.rule_code = s.rule_code
WHEN MATCHED THEN UPDATE SET severity = s.severity, layer = s.layer, dq_dimension = s.dq_dimension, description = s.description
WHEN NOT MATCHED THEN INSERT VALUES (s.rule_code, s.severity, s.layer, s.dq_dimension, s.description);

CREATE OR ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_QUARANTINE (
  load_id              STRING  COMMENT 'FK to BRONZE.EV_SOURCE_FILES',
  row_num              NUMBER  COMMENT 'Position in source data[] (with load_id = Bronze PK)',
  socrata_row_id       STRING,
  snapshot_date        DATE,
  dol_vehicle_id       NUMBER(19, 0) COMMENT 'NULL when the id itself is invalid',
  rule_code            STRING  COMMENT 'FK to GOVERNANCE.DQ_RULES',
  severity             STRING  COMMENT 'CRITICAL | WARNING',
  excluded_from_silver BOOLEAN COMMENT 'TRUE for CRITICAL',
  offending_value      VARIANT COMMENT 'Value(s) that violated the rule',
  record               OBJECT  COMMENT 'Full raw record for diagnosis',
  loaded_at            TIMESTAMP_LTZ COMMENT 'Bronze load time of the file'
)
  TARGET_LAG = DOWNSTREAM
  WAREHOUSE = {{ warehouse }}
  REFRESH_MODE = INCREMENTAL
  INITIALIZE = ON_CREATE
  COMMENT = 'Silver DQ: record x violated rule (CRITICAL excluded from EV_VEHICLE, WARNING logged)'
AS
WITH typed AS (
  SELECT
    r.load_id, r.row_num, r.socrata_row_id, f.snapshot_date, f.loaded_at, r.record,
    TRY_TO_NUMBER(r.record:dol_vehicle_id::STRING)   AS dol_vehicle_id,
    TRY_TO_NUMBER(r.record:model_year::STRING)       AS model_year,
    TRY_TO_NUMBER(r.record:electric_range::STRING)   AS electric_range,
    CASE
      WHEN r.record:ev_type::STRING ILIKE '%(BEV)%'  THEN 'BEV'
      WHEN r.record:ev_type::STRING ILIKE '%(PHEV)%' THEN 'PHEV'
    END                                              AS ev_type_code,
    NULLIF(UPPER(TRIM(r.record:model::STRING)), '')  AS model,
    UPPER(TRIM(r.record:vin_1_10::STRING))           AS vin_1_10,
    UPPER(TRIM(r.record:state::STRING))              AS state,
    TRIM(r.record:county::STRING)                    AS county,
    TRIM(r.record:city::STRING)                      AS city,
    TRIM(r.record:_2020_census_tract::STRING)        AS census_tract_2020,
    r.record:geocoded_column::STRING                 AS location_wkt,
    NULLIF(TRIM(r.record:electric_utility::STRING), '') AS electric_utility,
    r.record:cafv_type::STRING                       AS cafv_type
  FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS r
  INNER JOIN EV_DEMO.BRONZE.EV_SOURCE_FILES f ON f.load_id = r.load_id
),
ranked AS (
  SELECT
    typed.*,
    ROW_NUMBER() OVER (
      PARTITION BY dol_vehicle_id, snapshot_date
      ORDER BY loaded_at DESC, socrata_row_id
    ) AS key_rank
  FROM typed
),
checks AS (
  SELECT
    ranked.*,
    ARRAY_CONSTRUCT_COMPACT(
      IFF(dol_vehicle_id IS NULL,
          OBJECT_CONSTRUCT('rule', 'DOL_ID_NULL_OR_INVALID', 'severity', 'CRITICAL', 'value', record:dol_vehicle_id), NULL),
      IFF(model_year IS NULL OR model_year NOT BETWEEN 1997 AND YEAR(snapshot_date) + 1,
          OBJECT_CONSTRUCT('rule', 'MODEL_YEAR_OUT_OF_RANGE', 'severity', 'CRITICAL', 'value', record:model_year), NULL),
      IFF(electric_range < 0,
          OBJECT_CONSTRUCT('rule', 'ELECTRIC_RANGE_NEGATIVE', 'severity', 'CRITICAL', 'value', record:electric_range), NULL),
      IFF(ev_type_code IS NULL,
          OBJECT_CONSTRUCT('rule', 'EV_TYPE_UNMAPPED', 'severity', 'CRITICAL', 'value', record:ev_type), NULL),
      IFF(dol_vehicle_id IS NOT NULL AND key_rank > 1,
          OBJECT_CONSTRUCT('rule', 'DUPLICATE_KEY', 'severity', 'CRITICAL', 'value', record:dol_vehicle_id), NULL),
      IFF(model IS NULL,
          OBJECT_CONSTRUCT('rule', 'MODEL_MISSING', 'severity', 'WARNING', 'value', record:model), NULL),
      IFF(NOT REGEXP_LIKE(COALESCE(vin_1_10, ''), '^[A-HJ-NPR-Z0-9]{10}$'),
          OBJECT_CONSTRUCT('rule', 'VIN_INVALID', 'severity', 'WARNING', 'value', record:vin_1_10), NULL),
      IFF(county IS NULL OR city IS NULL OR census_tract_2020 IS NULL,
          OBJECT_CONSTRUCT('rule', 'GEOGRAPHY_MISSING', 'severity', 'WARNING', 'value',
            OBJECT_CONSTRUCT_KEEP_NULL('county', county, 'city', city, 'census_tract', census_tract_2020)), NULL),
      IFF(location_wkt IS NULL,
          OBJECT_CONSTRUCT('rule', 'LOCATION_MISSING', 'severity', 'WARNING', 'value', record:zip_code), NULL),
      IFF(state = 'WA' AND electric_utility IS NULL,
          OBJECT_CONSTRUCT('rule', 'WA_UTILITY_MISSING', 'severity', 'WARNING', 'value', record:zip_code), NULL),
      IFF(cafv_type IS NULL OR NOT (cafv_type ILIKE 'Clean Alternative Fuel Vehicle Eligible'
                                    OR cafv_type ILIKE 'Not eligible%'
                                    OR cafv_type ILIKE 'Eligibility unknown%'),
          OBJECT_CONSTRUCT('rule', 'CAFV_UNMAPPED', 'severity', 'WARNING', 'value', record:cafv_type), NULL)
    ) AS violations
  FROM ranked
)
SELECT
  c.load_id,
  c.row_num,
  c.socrata_row_id,
  c.snapshot_date,
  c.dol_vehicle_id,
  v.value:rule::STRING                   AS rule_code,
  v.value:severity::STRING               AS severity,
  v.value:severity::STRING = 'CRITICAL'  AS excluded_from_silver,
  v.value:value                          AS offending_value,
  c.record,
  c.loaded_at
FROM checks c,
     LATERAL FLATTEN(INPUT => c.violations) v;

-- Validation 1: violations per rule
SELECT q.rule_code, q.severity, COUNT(*) AS records
FROM EV_DEMO.SILVER.EV_QUARANTINE q
GROUP BY 1, 2
ORDER BY 2, 1;

-- Validation 2: reconciliation Bronze = Silver + records with CRITICAL violations
SELECT
  (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS r
     JOIN EV_DEMO.BRONZE.EV_SOURCE_FILES f ON f.load_id = r.load_id)          AS bronze_rows,
  (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE)                            AS silver_rows,
  (SELECT COUNT(DISTINCT load_id, row_num) FROM EV_DEMO.SILVER.EV_QUARANTINE
     WHERE excluded_from_silver)                                              AS critical_records,
  bronze_rows = silver_rows + critical_records                                AS reconciled;

SHOW DYNAMIC TABLES LIKE 'EV_QUARANTINE' IN SCHEMA EV_DEMO.SILVER;
