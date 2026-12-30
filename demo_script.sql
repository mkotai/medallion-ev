
USE ROLE EV_ENGINEER;
USE WAREHOUSE COMPUTE_WH;

-- Confirm March was loaded 
--------------------------------------------------------------------------------
SELECT file_name, snapshot_date, snapshot_date_source, file_rows,
       LEFT(schema_hash, 8) AS schema_hash, source_rows_updated_at, loaded_at
FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
ORDER BY loaded_at;

-- One raw record of the newest file: values as delivered, mapped by fieldName
SELECT r.row_num, r.socrata_row_id, r.record
FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS r
WHERE r.load_id = (SELECT load_id FROM EV_DEMO.BRONZE.EV_SOURCE_FILES
                   ORDER BY loaded_at DESC LIMIT 1)
LIMIT 1;

-- -----------------------------------------------------------------------------
-- [2] TRANSFORMATIONS (Dynamic Tables + dbt) — this run's refreshes:
--     INCREMENTAL, rows inserted = the new month only; Silver before Gold
-- -----------------------------------------------------------------------------
SELECT qualified_name,
       refresh_action,
       refresh_trigger,
       statistics:numInsertedRows::NUMBER AS rows_inserted,
       statistics:numDeletedRows::NUMBER  AS rows_deleted,
       refresh_start_time,
       state
FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
       NAME_PREFIX => 'EV_DEMO.', RESULT_LIMIT => 1000))
WHERE refresh_start_time > DATEADD('minute', -30, CURRENT_TIMESTAMP())
ORDER BY refresh_start_time;

-- Proof over the whole history: no FULL refresh ever
SELECT refresh_action, COUNT(*) AS refreshes
FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
       NAME_PREFIX => 'EV_DEMO.', RESULT_LIMIT => 10000))
GROUP BY 1
ORDER BY 2 DESC;

-- Quarantine by snapshot, rule and severity (critical = kept out of Silver)
SELECT snapshot_date, rule_code, severity, COUNT(*) AS violations
FROM EV_DEMO.SILVER.EV_QUARANTINE
GROUP BY ALL
ORDER BY snapshot_date, severity, violations DESC;

-- Vehicles per snapshot, layer by layer (semi-additive: never sum across months)
SELECT s.snapshot_date,
       s.silver_rows,
       f.fact_rows,
       a.agg_vehicles
FROM (SELECT snapshot_date, COUNT(*) AS silver_rows FROM EV_DEMO.SILVER.EV_VEHICLE GROUP BY 1) s
JOIN (SELECT snapshot_date, COUNT(*) AS fact_rows FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION GROUP BY 1) f USING (snapshot_date)
JOIN (SELECT snapshot_date, SUM(vehicles) AS agg_vehicles FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY GROUP BY 1) a USING (snapshot_date)
ORDER BY 1;

-- -----------------------------------------------------------------------------
-- [3] ORCHESTRATION — the finalizer's verdict for each run
-- -----------------------------------------------------------------------------
SELECT started_at, finished_at, files_loaded, bronze_rows, silver_rows,
       excluded_rows, gold_fact_rows, gold_agg_vehicles, reconciliation_ok, status,
       DATEDIFF('second', started_at, finished_at) AS seconds
FROM EV_DEMO.OPS.PIPELINE_RUNS
ORDER BY finished_at DESC
LIMIT 5;

-- Data quality after the load (DMFs measure ~1-5 min after the refresh)
SELECT table_name, expectation_name, value, status, measurement_time
FROM EV_DEMO.OPS.V_DQ_RESULTS
ORDER BY status, table_name;

-- What the hourly alert would e-mail (expect no new rows)
SELECT * FROM EV_DEMO.OPS.V_PIPELINE_ISSUES
WHERE detected_at > DATEADD('hour', -1, CURRENT_TIMESTAMP());

-- -----------------------------------------------------------------------------
-- [4] OPEN TABLE FORMAT — Silver is Iceberg on the customer's GCS bucket
-- -----------------------------------------------------------------------------
SHOW ICEBERG TABLES IN SCHEMA EV_DEMO.SILVER;

DESC EXTERNAL VOLUME EV_GCS_ICEBERG_VOL;

-- >>> Switch to the GCS console (bucket ev-demo-iceberg / ev_demo / silver /
--     ev_vehicle...: metadata/ + data/ Parquet), then to BigQuery and run
--     your saved query on the Silver table. Rehearse first: check whether
--     BigQuery sees the new month or needs its table pointed at the latest
--     metadata file.

-- -----------------------------------------------------------------------------
-- [5] DATA SHARING — consumers never see the operational vehicle id
-- -----------------------------------------------------------------------------
SHOW VIEWS IN SCHEMA EV_DEMO.SHARE_VIEWS;   -- is_secure = true

SELECT vehicle_key, snapshot_date, model_key, cafv_code, electric_range_known_mi
FROM EV_DEMO.SHARE_VIEWS.V_EV_REGISTRATION
LIMIT 5;

-- Listings (ACCOUNTADMIN): V2 (title "... V3") PUBLISHED to LKFNLZD.AR06770, V1 kept as DRAFT.
-- Both shares hold the same objects: 5 Gold Dynamic Tables + 2 secure views of SHARE_VIEWS.
USE ROLE ACCOUNTADMIN;
SHOW LISTINGS LIKE 'EV_DEMO_GOLD_LISTING%';
SHOW GRANTS TO SHARE EV_DEMO_GOLD_SHARE_V2;
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;

-- -----------------------------------------------------------------------------
-- [5b] OPENFLOW CDC — charging stations: Postgres -> Openflow -> Bronze -> Silver -> Gold
--      (live changes: app tab 5 Operations, pipeline "Charging stations", "Simulate a change" / "Restore")
-- -----------------------------------------------------------------------------
-- Connector, runtime and Postgres state (window 08-20h America/Sao_Paulo)
CALL EV_DEMO.OPS.SP_OPENFLOW_STATUS();

-- Last daily loads into Postgres (source of the CDC)
SELECT *
FROM EV_DEMO.OPS.AFDC_LOAD_RUNS
ORDER BY 1 DESC
LIMIT 5;

-- Same active stations in every layer (soft deletes kept in Bronze and Silver)
SELECT
  (SELECT COUNT_IF(NOT _SNOWFLAKE_DELETED) FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION) AS bronze_active,
  (SELECT COUNT_IF(_SNOWFLAKE_DELETED)     FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION) AS bronze_soft_deleted,
  (SELECT COUNT_IF(is_active)              FROM EV_DEMO.SILVER.EV_CHARGING_STATION)    AS silver_active,
  (SELECT COUNT(*)                         FROM EV_DEMO.GOLD.DIM_CHARGING_STATION)     AS gold_dim;

-- Incremental refreshes of the charging Silver and Gold (no FULL)
SELECT name, refresh_action, refresh_start_time, state
FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(RESULT_LIMIT => 1000))
WHERE name IN ('EV_CHARGING_STATION', 'EV_STATION_QUARANTINE', 'DIM_CHARGING_STATION', 'FACT_CHARGING_COUNTY')
ORDER BY refresh_start_time DESC
LIMIT 10;

-- EVs per charging port by county (2023 EV snapshots x today's stations)
SELECT county, vehicles, total_ports, dc_fast_ports, evs_per_port
FROM EV_DEMO.GOLD.V_CHARGING_COUNTY_SNAPSHOT
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM EV_DEMO.GOLD.V_CHARGING_COUNTY_SNAPSHOT)
ORDER BY vehicles DESC
LIMIT 10;

-- -----------------------------------------------------------------------------
-- [6] COST — close in one line
-- -----------------------------------------------------------------------------
SELECT * FROM EV_DEMO.OPS.V_COST_SUMMARY;

-- -----------------------------------------------------------------------------
-- After the panel (not live): back to Jan + Feb via the app's "Reset" button.
-- -----------------------------------------------------------------------------






SELECT snapshot_date, COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE GROUP BY 1 ORDER BY 1;


SELECT SYSTEM$GET_ICEBERG_TABLE_INFORMATION('EV_DEMO.SILVER.EV_VEHICLE');