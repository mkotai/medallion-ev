-- Charging infrastructure per county (current stations, as published by AFDC today).
-- Grain: county. Counties without any station are absent; v_charging_county_snapshot fills them with 0.
SELECT
  county,
  county_fips,
  COUNT(*) AS stations,
  COUNT_IF(status_code = 'E') AS available_stations,
  COUNT_IF(status_code = 'P') AS planned_stations,
  COUNT_IF(charger_class = 'DC_FAST') AS dc_fast_stations,
  SUM(total_ports) AS total_ports,
  SUM(level1_ports) AS level1_ports,
  SUM(level2_ports) AS level2_ports,
  SUM(dc_fast_ports) AS dc_fast_ports
FROM {{ ref('dim_charging_station') }}
GROUP BY county, county_fips
