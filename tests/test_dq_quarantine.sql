-- =============================================================================
-- tests/test_dq_quarantine.sql
-- Negative test for Silver DQ rules: a 7-row fixture with deliberate defects
-- must route every CRITICAL record to SILVER.EV_QUARANTINE and keep it out of
-- SILVER.EV_VEHICLE, with Bronze = Silver + critical records.
-- Fixture: tests/fixtures/dq_negative_2022-12-31.json (snapshot 2022-12-31)
--   row-dqtest-1  dol_vehicle_id NULL            -> DOL_ID_NULL_OR_INVALID
--   row-dqtest-2  model_year 1990                -> MODEL_YEAR_OUT_OF_RANGE
--   row-dqtest-3  electric_range -5              -> ELECTRIC_RANGE_NEGATIVE
--   row-dqtest-4  ev_type FCEV                   -> EV_TYPE_UNMAPPED
--   row-dqtest-5  valid (dup winner, lower sid)  -> Silver
--   row-dqtest-6  same dol_vehicle_id as row 5   -> DUPLICATE_KEY
--   row-dqtest-7  valid control                  -> Silver
-- Last run (2026-12-12): 5/5 CRITICAL caught; Silver +2 rows (5, 7);
--   reconciliation 22,190 = 22,185 + 5; quarantine refreshes INCREMENTAL.
-- Role: EV_ENGINEER.
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE COMPUTE_WH;

-- 1. Stage the fixture in an isolated prefix and ingest it
COPY FILES INTO @EV_DEMO.RAW.EV_LANDING/dq_test/
  FROM 'snow://workspace/USER$.PUBLIC."medallion-ev"/versions/live/tests/fixtures/'
  FILES = ('dq_negative_2022-12-31.json');
CALL EV_DEMO.BRONZE.SP_INGEST_SOCRATA('dq_test/');

-- 2. Refresh (both INCREMENTAL)
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_QUARANTINE REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE REFRESH;

-- 3. Expect 5 CRITICAL rows (one per defect) and only rows 5 and 7 in Silver
SELECT 'quarantine' AS src, socrata_row_id, rule_code, severity, excluded_from_silver
FROM EV_DEMO.SILVER.EV_QUARANTINE
WHERE snapshot_date = '2022-12-31'
UNION ALL
SELECT 'silver', socrata_row_id, NULL, NULL, NULL
FROM EV_DEMO.SILVER.EV_VEHICLE
WHERE snapshot_date = '2022-12-31'
ORDER BY src, socrata_row_id;

-- 4. Reconciliation must hold with the defective file loaded
SELECT
  (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS)                        AS bronze_rows,
  (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE)                            AS silver_rows,
  (SELECT COUNT(DISTINCT load_id, row_num) FROM EV_DEMO.SILVER.EV_QUARANTINE
     WHERE excluded_from_silver)                                              AS critical_records,
  bronze_rows = silver_rows + critical_records                                AS reconciled;

-- 5. Cleanup
DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS
WHERE load_id IN (SELECT load_id FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
                  WHERE file_name = 'dq_test/dq_negative_2022-12-31.json');
DELETE FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
WHERE file_name = 'dq_test/dq_negative_2022-12-31.json';
REMOVE @EV_DEMO.RAW.EV_LANDING/dq_test/;
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_QUARANTINE REFRESH;
ALTER DYNAMIC TABLE EV_DEMO.SILVER.EV_VEHICLE_UTILITY REFRESH;
