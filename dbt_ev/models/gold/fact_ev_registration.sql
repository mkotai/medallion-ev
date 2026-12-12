-- Periodic snapshot fact. Grain: dol_vehicle_id x snapshot_date.
-- Vehicle attributes that may change between snapshots (range, MSRP, CAFV) stay here as measures/flags.
SELECT
  dol_vehicle_id,
  snapshot_date,
  {{ surrogate_key(model_key_cols()) }} AS model_key,
  {{ surrogate_key(geo_key_cols()) }} AS geo_key,
  {{ surrogate_key(city_key_cols()) }} AS city_key,
  vin_1_10,
  vin_valid,
  cafv_code,
  range_researched,
  electric_range_known_mi,
  msrp_known,
  base_msrp_known_usd,
  utility_count,
  load_id
FROM {{ source('silver', 'EV_VEHICLE') }}
