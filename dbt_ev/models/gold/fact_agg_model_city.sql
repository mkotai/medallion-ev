-- Aggregated fact. Grain: snapshot_date x model_key x city_key.
-- vehicles = COUNT(*): Silver is unique per (dol_vehicle_id, snapshot_date), proven by a singular test.
-- vehicles is semi-additive over time (stock); averages = *_sum / *_cnt.
SELECT
  snapshot_date,
  {{ surrogate_key(model_key_cols()) }} AS model_key,
  {{ surrogate_key(city_key_cols()) }} AS city_key,
  COUNT(*) AS vehicles,
  COUNT_IF(ev_type_code = 'BEV') AS bev_vehicles,
  COUNT_IF(cafv_code = 'ELIGIBLE') AS cafv_eligible,
  SUM(electric_range_known_mi) AS range_sum,
  COUNT(electric_range_known_mi) AS range_known_cnt,
  SUM(base_msrp_known_usd) AS msrp_sum,
  COUNT(base_msrp_known_usd) AS msrp_known_cnt
FROM {{ source('silver', 'EV_VEHICLE') }}
GROUP BY
  snapshot_date,
  {{ surrogate_key(model_key_cols()) }},
  {{ surrogate_key(city_key_cols()) }}
