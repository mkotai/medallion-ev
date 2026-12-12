-- Reconciliation per snapshot: Silver rows = fact rows = SUM(agg vehicles) = dim_snapshot.vehicles;
-- SUM(allocation_weight) = vehicles with at least one utility. Returns failing snapshots.
WITH s AS (
  SELECT snapshot_date, COUNT(*) AS silver_rows, COUNT_IF(utility_count > 0) AS with_utility
  FROM {{ source('silver', 'EV_VEHICLE') }} GROUP BY 1
),
f AS (SELECT snapshot_date, COUNT(*) AS fact_rows FROM {{ ref('fact_ev_registration') }} GROUP BY 1),
a AS (SELECT snapshot_date, SUM(vehicles) AS agg_vehicles FROM {{ ref('fact_agg_model_city') }} GROUP BY 1),
b AS (SELECT snapshot_date, SUM(allocation_weight) AS allocated FROM {{ ref('bridge_registration_utility') }} GROUP BY 1)
SELECT s.*, f.fact_rows, a.agg_vehicles, d.vehicles AS dim_vehicles, b.allocated
FROM s
LEFT JOIN f USING (snapshot_date)
LEFT JOIN a USING (snapshot_date)
LEFT JOIN b USING (snapshot_date)
LEFT JOIN {{ ref('dim_snapshot') }} AS d USING (snapshot_date)
WHERE f.fact_rows IS DISTINCT FROM s.silver_rows
   OR a.agg_vehicles IS DISTINCT FROM s.silver_rows
   OR d.vehicles IS DISTINCT FROM s.silver_rows
   OR ABS(COALESCE(b.allocated, 0) - s.with_utility) > 0.001
