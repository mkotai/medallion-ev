-- Grain: state + county + city + postal_code + census_tract + legislative_district.
-- city_key rolls up to V_DIM_CITY. GEOGRAPHY is not incremental-compatible, so the point is built in V_GEOGRAPHY_POINT.
SELECT
  {{ surrogate_key(geo_key_cols()) }} AS geo_key,
  {{ surrogate_key(city_key_cols()) }} AS city_key,
  state,
  county,
  city,
  postal_code,
  census_tract_2020,
  legislative_district,
  MAX(state_fips) AS state_fips,
  MAX(county_fips) AS county_fips,
  MAX(in_wa) AS in_wa,
  MAX(latitude) AS latitude,
  MAX(longitude) AS longitude
FROM {{ source('silver', 'EV_VEHICLE') }}
GROUP BY state, county, city, postal_code, census_tract_2020, legislative_district
