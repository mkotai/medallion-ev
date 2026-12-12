-- =============================================================================
-- tests/test_incremental_monthly_load.sql
-- Proves a new monthly snapshot is processed incrementally end to end:
--   stage file -> SP_INGEST_SOCRATA (only new file) -> SILVER.EV_VEHICLE
--   refresh_action = INCREMENTAL, inserting only the new snapshot's rows.
-- Uses a synthetic "February 28, 2023" file derived from the real export
-- (200 fewer rows, rowsUpdatedAt + 28 days) and cleans up afterwards.
-- Role: EV_ENGINEER.
-- Last run (2026-12-12): ingest loaded 21,983 rows / skipped original file;
--   refresh INCREMENTAL inserted=21,983 deleted=0 copied=0;
--   cleanup refresh INCREMENTAL deleted=21,983; final Silver = 22,183.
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

-- 3. Refresh Silver: expect insertedRows = 21,983, deletedRows = 0
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE REFRESH;

-- 4. Assert last refresh was INCREMENTAL and snapshots coexist
SELECT refresh_start_time, refresh_action, refresh_trigger, state,
       statistics:numInsertedRows::INT AS inserted,
       statistics:numDeletedRows::INT  AS deleted,
       statistics:numCopiedRows::INT   AS copied
FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
       NAME => 'EV_DEMO.SILVER.EV_VEHICLE'))
ORDER BY refresh_start_time DESC
LIMIT 1;

SELECT snapshot_date, COUNT(*) AS rows_
FROM EV_DEMO.SILVER.EV_VEHICLE
GROUP BY 1
ORDER BY 1;

-- 5. Cleanup (also proves deletes propagate incrementally)
DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS
WHERE load_id IN (SELECT load_id FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
                  WHERE file_name = 'ev_population/' || $test_file);
DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
WHERE file_name = 'ev_population/' || $test_file;
REMOVE @EV_DEMO.RAW.EV_LANDING/ev_population/TEST_ElectricVehiclePopulationData_2023-02-28.json;
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE REFRESH;
