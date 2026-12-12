-- City-level rollup of DIM_GEOGRAPHY, the dimension for FACT_AGG_MODEL_CITY.city_key.
SELECT DISTINCT
  city_key,
  city,
  county,
  state,
  state_fips,
  county_fips,
  in_wa
FROM {{ ref('dim_geography') }}
