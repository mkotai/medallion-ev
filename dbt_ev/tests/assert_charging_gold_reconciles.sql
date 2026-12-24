{{ config(enabled=var('charging_gold', false), tags=['charging']) }}
-- Active Silver stations = dimension rows = SUM(fact stations). Returns a row when they differ.
SELECT *
FROM (
  SELECT
    (SELECT COUNT(*) FROM {{ source('silver', 'EV_CHARGING_STATION') }} WHERE is_active) AS silver_active,
    (SELECT COUNT(*) FROM {{ ref('dim_charging_station') }}) AS dim_rows,
    (SELECT SUM(stations) FROM {{ ref('fact_charging_county') }}) AS fact_stations
)
WHERE dim_rows <> silver_active OR fact_stations <> silver_active
