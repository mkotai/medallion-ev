-- v_fact_registration_sv must keep the fact grain: same rows per snapshot as fact_ev_registration.
-- Returns mismatching snapshots.
WITH f AS (
  SELECT snapshot_date, COUNT(*) AS fact_rows FROM {{ ref('fact_ev_registration') }} GROUP BY 1
),
v AS (
  SELECT snapshot_date, COUNT(*) AS view_rows FROM {{ ref('v_fact_registration_sv') }} GROUP BY 1
)
SELECT COALESCE(f.snapshot_date, v.snapshot_date) AS snapshot_date, f.fact_rows, v.view_rows
FROM f
FULL OUTER JOIN v ON f.snapshot_date = v.snapshot_date
WHERE f.fact_rows IS DISTINCT FROM v.view_rows
