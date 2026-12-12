-- Grain: snapshot_date (monthly publication).
SELECT
  snapshot_date,
  YEAR(snapshot_date) AS snapshot_year,
  MONTH(snapshot_date) AS snapshot_month,
  MAX(snapshot_date_source) AS snapshot_date_source,
  COUNT(*) AS vehicles
FROM {{ source('silver', 'EV_VEHICLE') }}
GROUP BY snapshot_date
