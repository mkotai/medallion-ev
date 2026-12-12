-- Grain: make + model + model_year + ev_type_code (no SCD; range/MSRP live in the fact).
SELECT
  {{ surrogate_key(model_key_cols()) }} AS model_key,
  make,
  model,
  model_year,
  ev_type_code,
  MAX(ev_type) AS ev_type,
  MAX(model_known) AS model_known
FROM {{ source('silver', 'EV_VEHICLE') }}
GROUP BY make, model, model_year, ev_type_code
