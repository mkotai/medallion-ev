-- Grain: utility_name.
SELECT
  {{ surrogate_key(['utility_name']) }} AS utility_key,
  utility_name,
  MAX(is_shared_territory) AS ever_shared_territory
FROM {{ source('silver', 'EV_VEHICLE_UTILITY') }}
GROUP BY utility_name
