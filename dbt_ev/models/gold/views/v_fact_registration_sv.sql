-- Semantic View base: fact grain (vehicle x snapshot) + utilities as a filter column.
-- Utility is a many-to-many attribute (bridge); flattening it to text keeps one row per
-- vehicle x snapshot, so filtering by utility never multiplies vehicle counts.
WITH utilities AS (
  SELECT
    b.dol_vehicle_id,
    b.snapshot_date,
    LISTAGG(DISTINCT u.utility_name, ' | ') WITHIN GROUP (ORDER BY u.utility_name) AS utility_names
  FROM {{ ref('bridge_registration_utility') }} AS b
  INNER JOIN {{ ref('dim_utility') }} AS u ON b.utility_key = u.utility_key
  GROUP BY b.dol_vehicle_id, b.snapshot_date
)

SELECT
  f.*,
  u.utility_names
FROM {{ ref('fact_ev_registration') }} AS f
LEFT JOIN utilities AS u
  ON f.dol_vehicle_id = u.dol_vehicle_id AND f.snapshot_date = u.snapshot_date
