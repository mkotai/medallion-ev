-- Grain: dol_vehicle_id x snapshot_date x utility.
-- served = COUNT(DISTINCT vehicle) per utility; allocated = SUM(allocation_weight) (no double counting).
SELECT
  dol_vehicle_id,
  snapshot_date,
  {{ surrogate_key(['utility_name']) }} AS utility_key,
  type_group_seq,
  seq_in_group,
  allocation_weight,
  is_shared_territory
FROM {{ source('silver', 'EV_VEHICLE_UTILITY') }}
