-- Charging station dimension. Grain: one row per ACTIVE station (removed stations stay in Silver).
-- County by geometry: distance from the station point to each of the 39 county outlines
-- (DIM_COUNTY_SHAPE); 0 = inside (CONTAINS), otherwise the closest outline (NEAREST: points on
-- the coast or border that miss the ~500 m simplified outline). ZIP was not used: ambiguous ZIPs.
-- CROSS JOIN + window keep the DT incremental; no GEOGRAPHY column is stored (see dim_geography).
WITH stations AS (
  SELECT *
  FROM {{ source('silver', 'EV_CHARGING_STATION') }}
  WHERE is_active
),
distances AS (
  SELECT
    s.station_id,
    c.county,
    c.county_fips,
    ST_DISTANCE(TO_GEOGRAPHY(c.geojson), ST_MAKEPOINT(s.longitude, s.latitude)) AS distance_m
  FROM stations AS s
  CROSS JOIN {{ source('gold_static', 'DIM_COUNTY_SHAPE') }} AS c
),
nearest AS (
  SELECT station_id, county, county_fips, distance_m
  FROM distances
  QUALIFY ROW_NUMBER() OVER (PARTITION BY station_id ORDER BY distance_m, county) = 1
)
SELECT
  s.station_id AS station_key,
  s.station_name,
  s.ev_network,
  s.status_code,
  s.status,
  s.street_address,
  s.city,
  s.zip,
  n.county,
  n.county_fips,
  IFF(n.distance_m = 0, 'CONTAINS', 'NEAREST') AS county_match,
  s.latitude,
  s.longitude,
  s.level1_ports,
  s.level2_ports,
  s.dc_fast_ports,
  s.total_ports,
  s.charger_class,
  s.open_date
FROM stations AS s
INNER JOIN nearest AS n ON n.station_id = s.station_id
