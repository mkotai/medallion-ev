-- Option A proof: COUNT(*) equals COUNT(DISTINCT dol_vehicle_id) at the aggregate grain. Returns mismatches.
WITH expected AS (
  SELECT
    snapshot_date,
    {{ surrogate_key(model_key_cols()) }} AS model_key,
    {{ surrogate_key(city_key_cols()) }} AS city_key,
    COUNT(DISTINCT dol_vehicle_id) AS vehicles_distinct
  FROM {{ source('silver', 'EV_VEHICLE') }}
  GROUP BY 1, 2, 3
)
SELECT e.*, a.vehicles
FROM expected AS e
FULL OUTER JOIN {{ ref('fact_agg_model_city') }} AS a
  ON e.snapshot_date = a.snapshot_date AND e.model_key = a.model_key AND e.city_key = a.city_key
WHERE a.vehicles IS DISTINCT FROM e.vehicles_distinct
