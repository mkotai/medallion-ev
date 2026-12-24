{{ config(enabled=var('charging_gold', false), tags=['charging']) }}
-- EVs per snapshot x county against TODAY's charging infrastructure (demo decision: the 2023
-- registration snapshots are compared with the 2026 AFDC stations, no period adjustment).
-- All 39 WA counties (DIM_COUNTY_SHAPE); a county without stations shows 0 and NULL ratios.
WITH evs AS (
  SELECT
    a.snapshot_date,
    c.county,
    SUM(a.vehicles) AS vehicles,
    SUM(a.bev_vehicles) AS bev_vehicles
  FROM {{ ref('fact_agg_model_city') }} AS a
  INNER JOIN {{ ref('v_dim_city') }} AS c ON c.city_key = a.city_key
  WHERE c.in_wa
  GROUP BY a.snapshot_date, c.county
)
SELECT
  d.snapshot_date,
  s.county,
  s.county_fips,
  COALESCE(e.vehicles, 0) AS vehicles,
  COALESCE(e.bev_vehicles, 0) AS bev_vehicles,
  COALESCE(f.stations, 0) AS stations,
  COALESCE(f.total_ports, 0) AS total_ports,
  COALESCE(f.dc_fast_ports, 0) AS dc_fast_ports,
  COALESCE(e.vehicles, 0) / NULLIF(f.total_ports, 0) AS evs_per_port,
  COALESCE(e.vehicles, 0) / NULLIF(f.dc_fast_ports, 0) AS evs_per_dc_fast_port
FROM {{ ref('dim_snapshot') }} AS d
CROSS JOIN {{ source('gold_static', 'DIM_COUNTY_SHAPE') }} AS s
LEFT JOIN evs AS e ON e.snapshot_date = d.snapshot_date AND e.county = s.county
LEFT JOIN {{ ref('fact_charging_county') }} AS f ON f.county = s.county
