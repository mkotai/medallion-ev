SELECT snapshot_date,
       COUNT(*)                                             AS n_rows,
       COUNT(DISTINCT dol_vehicle_id)                       AS n_vehicles,
       n_rows - n_vehicles                                  AS dup,
       COUNT_IF(utility_names IS NULL)                      AS no_utility,
       COUNT_IF(utility_names ILIKE '%PUGET SOUND ENERGY%') AS puget
FROM EV_DEMO.GOLD.V_FACT_REGISTRATION_SV
GROUP BY 1 ORDER BY 1;




SELECT 'view' src, snapshot_date, COUNT(*) n
FROM EV_DEMO.GOLD.V_FACT_REGISTRATION_SV WHERE utility_names IS NULL GROUP BY 2
UNION ALL
SELECT 'quarantine', snapshot_date, COUNT(*)
FROM EV_DEMO.SILVER.EV_QUARANTINE WHERE rule_code = 'WA_UTILITY_MISSING' GROUP BY 2
ORDER BY 2, 1;