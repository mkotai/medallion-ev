-- =============================================================================
-- tests/test_incremental_monthly_load.sql
-- Proves a new monthly snapshot is processed incrementally end to end:
--   stage file -> SP_INGEST_SOCRATA (only new file) -> SILVER -> GOLD (dbt DTs)
--   refresh_action = INCREMENTAL, inserting only the new snapshot's rows.
-- Uses a synthetic "February 28, 2023" file derived from the real export
-- (200 fewer rows, rowsUpdatedAt + 28 days) and cleans up afterwards.
-- Role: EV_ENGINEER.
-- Last run (2026-12-12): ingest loaded 21,983 rows / skipped original file;
--   all 11 Silver/Gold refreshes INCREMENTAL or NO_DATA (0 FULL):
--   EV_VEHICLE +21,983, FACT_EV_REGISTRATION +21,983, FACT_AGG_MODEL_CITY +8,549,
--   BRIDGE +40,493, DIM_SNAPSHOT +1, other dims +0; dbt test 21/21 PASS with 2 snapshots;
--   cleanup INCREMENTAL; final Silver = Gold fact = 22,183.
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE COMPUTE_WH;

SET test_file = 'TEST_ElectricVehiclePopulationData_2023-02-28.json';

-- 1. Synthetic next-month export in the landing prefix
COPY INTO @EV_DEMO.RAW.EV_LANDING/ev_population/TEST_ElectricVehiclePopulationData_2023-02-28.json
FROM (
  SELECT OBJECT_INSERT(
           OBJECT_INSERT($1, 'meta',
             OBJECT_INSERT($1:meta, 'view',
               OBJECT_INSERT(
                 OBJECT_INSERT($1:meta:view, 'rowsUpdatedAt',
                   $1:meta:view:rowsUpdatedAt::NUMBER + 28 * 86400, TRUE),
                 'metadata',
                 OBJECT_INSERT($1:meta:view:metadata, 'custom_fields',
                   OBJECT_INSERT($1:meta:view:metadata:custom_fields, 'Temporal',
                     OBJECT_INSERT($1:meta:view:metadata:custom_fields:Temporal, 'Period of Time',
                       'Data includes Battery Electric Vehicles and Plug-in Hybrid Electric Vehicles registered as of February 28, 2023.',
                       TRUE),
                     TRUE),
                   TRUE),
                 TRUE),
               TRUE),
             TRUE),
           'data', ARRAY_SLICE($1:data, 0, ARRAY_SIZE($1:data) - 200), TRUE)
  FROM @EV_DEMO.RAW.EV_LANDING/ev_population/ElectricVehiclePopulationData.json
       (FILE_FORMAT => 'EV_DEMO.RAW.FF_JSON')
)
FILE_FORMAT = (TYPE = JSON COMPRESSION = NONE)
SINGLE = TRUE
MAX_FILE_SIZE = 104857600
OVERWRITE = TRUE;

-- 2. Ingest: expect loaded = [test file], skipped = [original file]
CALL EV_DEMO.BRONZE.SP_INGEST_SOCRATA('ev_population/');

-- 3. Refresh the Gold leaves (upstream Silver DTs refresh first, DOWNSTREAM lag)
SET t0 = CURRENT_TIMESTAMP();
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_MODEL REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_GEOGRAPHY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_UTILITY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_SNAPSHOT REFRESH;

-- 4. Assert every Silver/Gold refresh since t0 was INCREMENTAL (expect 0 FULL)
SELECT qualified_name, refresh_action, state,
       statistics:numInsertedRows::INT AS inserted,
       statistics:numDeletedRows::INT  AS deleted,
       statistics:numCopiedRows::INT   AS copied
FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
       DATA_TIMESTAMP_START => $t0::TIMESTAMP_LTZ))
WHERE qualified_name LIKE 'EV_DEMO.%'
ORDER BY qualified_name, refresh_start_time;

SELECT snapshot_date, COUNT(*) AS silver_rows,
       (SELECT SUM(vehicles) FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a WHERE a.snapshot_date = s.snapshot_date) AS gold_agg_vehicles
FROM EV_DEMO.SILVER.EV_VEHICLE s
GROUP BY 1
ORDER BY 1;

-- 5. Cleanup (also proves deletes propagate incrementally)
DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS
WHERE load_id IN (SELECT load_id FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
                  WHERE file_name = 'ev_population/' || $test_file);
DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
WHERE file_name = 'ev_population/' || $test_file;
REMOVE @EV_DEMO.RAW.EV_LANDING/ev_population/TEST_ElectricVehiclePopulationData_2023-02-28.json;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_MODEL REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_GEOGRAPHY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_UTILITY REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.GOLD.DIM_SNAPSHOT REFRESH;
