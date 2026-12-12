-- =============================================================================
-- tests/test_bronze_silver_validation.sql
-- Read-only acceptance checks for Bronze + Silver. Each query returns a
-- PASS/FAIL column (or rows to inspect) with the acceptance criterion in the
-- comment above it. Safe to run any time (CI, before the demo).
-- Role: EV_ENGINEER (10.1-10.5); EV_ANALYST (10.6); ACCOUNTADMIN (10.7).
-- Run sequentially in one session: 10.6 and 10.7 switch the primary role.
-- Last run (2026-12-12): all PASS; 0 integrity violations.
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE COMPUTE_WH;

-- 10.1 Inventory: every table/DT in Bronze/Silver/Governance owned by EV_ENGINEER
SELECT table_schema, table_name, table_type, table_owner, row_count, retention_time,
       IFF(table_owner = 'EV_ENGINEER', 'PASS', 'FAIL') AS owner_check
FROM EV_DEMO.INFORMATION_SCHEMA.TABLES
WHERE table_schema IN ('BRONZE', 'SILVER', 'GOVERNANCE', 'OPS')
ORDER BY table_schema, table_name;

-- 10.1 Schema retention per layer (expect RAW 1, BRONZE 35, SILVER 7, GOLD 1, OPS 7, GOVERNANCE 7)
SELECT schema_name, retention_time,
       IFF(retention_time = DECODE(schema_name, 'RAW', 1, 'BRONZE', 35, 'SILVER', 7, 'GOLD', 1,
                                   'OPS', 7, 'GOVERNANCE', 7, retention_time), 'PASS', 'FAIL') AS retention_check
FROM EV_DEMO.INFORMATION_SCHEMA.SCHEMATA
WHERE schema_name NOT IN ('INFORMATION_SCHEMA', 'PUBLIC')
ORDER BY 1;

-- 10.2 Dynamic Tables: all INCREMENTAL, ACTIVE, DOWNSTREAM; EV_VEHICLE* are Iceberg
SHOW DYNAMIC TABLES IN SCHEMA EV_DEMO.SILVER
->> SELECT "name", "refresh_mode", "scheduling_state", "target_lag", "is_iceberg",
           IFF("refresh_mode" = 'INCREMENTAL' AND "scheduling_state" = 'ACTIVE'
               AND "target_lag" = 'DOWNSTREAM'
               AND "is_iceberg" = IFF("name" IN ('EV_VEHICLE', 'EV_VEHICLE_UTILITY'), 'true', 'false'), -- SHOW returns text
               'PASS', 'FAIL') AS dt_check
    FROM $1 ORDER BY "name";

-- 10.3 Reconciliation chain
WITH bronze AS (
  SELECT
    (SELECT SUM(file_rows) FROM EV_DEMO.BRONZE.EV_SOURCE_FILES)                     AS declared_rows,
    (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS r
       JOIN EV_DEMO.BRONZE.EV_SOURCE_FILES f ON f.load_id = r.load_id)              AS bronze_rows
),
silver AS (
  SELECT
    (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE)                                AS silver_rows,
    (SELECT COUNT(DISTINCT load_id, row_num) FROM EV_DEMO.SILVER.EV_QUARANTINE
       WHERE excluded_from_silver)                                                  AS critical_records,
    (SELECT SUM(utility_count) FROM EV_DEMO.SILVER.EV_VEHICLE)                      AS sum_utility_count,
    (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE_UTILITY)                        AS bridge_rows,
    (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE WHERE utility_count > 0)        AS vehicles_with_utility,
    (SELECT ROUND(SUM(allocation_weight), 2) FROM EV_DEMO.SILVER.EV_VEHICLE_UTILITY) AS allocated_vehicles
)
SELECT 'file_rows = bronze rows' AS check_name, declared_rows || ' = ' || bronze_rows AS detail,
       IFF(declared_rows = bronze_rows, 'PASS', 'FAIL') AS result FROM bronze, silver
UNION ALL
SELECT 'bronze = silver + critical', bronze_rows || ' = ' || silver_rows || ' + ' || critical_records,
       IFF(bronze_rows = silver_rows + critical_records, 'PASS', 'FAIL') FROM bronze, silver
UNION ALL
SELECT 'sum(utility_count) = bridge rows', sum_utility_count || ' = ' || bridge_rows,
       IFF(sum_utility_count = bridge_rows, 'PASS', 'FAIL') FROM silver
UNION ALL
SELECT 'sum(allocation_weight) = vehicles with utility', allocated_vehicles || ' ~ ' || vehicles_with_utility,
       IFF(ABS(allocated_vehicles - vehicles_with_utility) < 0.01, 'PASS', 'FAIL') FROM silver;

-- 10.4 Integrity: keys and foreign keys (all counts must be 0)
SELECT 'silver duplicate keys' AS check_name,
       (SELECT COUNT(*) - COUNT(DISTINCT dol_vehicle_id, snapshot_date) FROM EV_DEMO.SILVER.EV_VEHICLE) AS violations
UNION ALL
SELECT 'bridge duplicate keys',
       (SELECT COUNT(*) - COUNT(DISTINCT dol_vehicle_id, snapshot_date, utility_name) FROM EV_DEMO.SILVER.EV_VEHICLE_UTILITY)
UNION ALL
SELECT 'silver load_id not in bronze files',
       (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE v
          WHERE NOT EXISTS (SELECT 1 FROM EV_DEMO.BRONZE.EV_SOURCE_FILES f WHERE f.load_id = v.load_id))
UNION ALL
SELECT 'bridge rows without vehicle',
       (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_VEHICLE_UTILITY u
          WHERE NOT EXISTS (SELECT 1 FROM EV_DEMO.SILVER.EV_VEHICLE v
                            WHERE v.dol_vehicle_id = u.dol_vehicle_id AND v.snapshot_date = u.snapshot_date))
UNION ALL
SELECT 'bronze rows without file (orphans)',
       (SELECT COUNT(*) FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS r
          WHERE NOT EXISTS (SELECT 1 FROM EV_DEMO.BRONZE.EV_SOURCE_FILES f WHERE f.load_id = r.load_id))
UNION ALL
SELECT 'quarantine rules not in catalog',
       (SELECT COUNT(*) FROM EV_DEMO.SILVER.EV_QUARANTINE q
          WHERE NOT EXISTS (SELECT 1 FROM EV_DEMO.GOVERNANCE.DQ_RULES r WHERE r.rule_code = q.rule_code));

-- 10.5 Iceberg metadata on customer GCS (expect gcs://ev-demo-iceberg/ev_demo/silver/...)
SELECT 'EV_VEHICLE' AS table_name,
       PARSE_JSON(SYSTEM$GET_ICEBERG_TABLE_INFORMATION('EV_DEMO.SILVER.EV_VEHICLE')):metadataLocation::STRING AS metadata_location
UNION ALL
SELECT 'EV_VEHICLE_UTILITY',
       PARSE_JSON(SYSTEM$GET_ICEBERG_TABLE_INFORMATION('EV_DEMO.SILVER.EV_VEHICLE_UTILITY')):metadataLocation::STRING;

-- 10.6 RBAC: EV_ANALYST (secondary roles off) sees only GOLD, SEMANTIC, SHARE_VIEWS
USE ROLE EV_ANALYST;
USE SECONDARY ROLES NONE;
SELECT LISTAGG(schema_name, ', ') WITHIN GROUP (ORDER BY schema_name) AS visible_schemas,
       IFF(visible_schemas = 'GOLD, SEMANTIC, SHARE_VIEWS', 'PASS', 'FAIL') AS rbac_check
FROM EV_DEMO.INFORMATION_SCHEMA.SCHEMATA
WHERE schema_name <> 'INFORMATION_SCHEMA';

-- 10.7 Cost so far (ACCOUNTADMIN)
--   Credits: resource monitor on COMPUTE_WH. The per-warehouse
--   INFORMATION_SCHEMA.WAREHOUSE_METERING_HISTORY returned no rows for this
--   Adaptive warehouse (2026-12-12); ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
--   (up to ~3 h latency) is the alternative.
--   Transfer: ACCOUNT_USAGE.DATA_TRANSFER_HISTORY (up to ~2 h latency);
--   DATA_LAKE aws -> gcp = Iceberg writes to the customer GCS bucket.
USE ROLE ACCOUNTADMIN;
SHOW RESOURCE MONITORS LIKE 'EV_DEMO_RM'
->> SELECT "name", "credit_quota", "used_credits", "remaining_credits" FROM $1;

SELECT table_schema, ROUND(SUM(bytes) / POWER(1024, 2), 2) AS mb, SUM(row_count) AS rows_
FROM EV_DEMO.INFORMATION_SCHEMA.TABLES
WHERE table_schema IN ('BRONZE', 'SILVER', 'GOVERNANCE', 'OPS')
GROUP BY 1
ORDER BY 1;

SELECT transfer_type, source_cloud, source_region, target_cloud, target_region,
       ROUND(SUM(bytes_transferred) / POWER(1024, 2), 2) AS mb_transferred
FROM SNOWFLAKE.ACCOUNT_USAGE.DATA_TRANSFER_HISTORY
WHERE start_time >= DATEADD(day, -2, CURRENT_TIMESTAMP())
GROUP BY ALL
ORDER BY mb_transferred DESC;

USE ROLE EV_ENGINEER;
USE SECONDARY ROLES ALL;
