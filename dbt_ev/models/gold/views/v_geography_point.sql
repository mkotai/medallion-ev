-- GEOGRAPHY point (postal-code centroid) rebuilt from lat/lon; kept in a view because DTs with GEOGRAPHY are full-refresh only.
SELECT
  geo_key,
  ST_MAKEPOINT(longitude, latitude) AS location
FROM {{ ref('dim_geography') }}
WHERE latitude IS NOT NULL AND longitude IS NOT NULL
