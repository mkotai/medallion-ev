-- Latest snapshot only.
SELECT f.*
FROM {{ ref('fact_ev_registration') }} AS f
WHERE f.snapshot_date = (SELECT MAX(snapshot_date) FROM {{ ref('dim_snapshot') }})
