--!jinja
-- =============================================================================
-- deploy.sql: single entry point for the EV_DEMO medallion demo.
-- Idempotent: every step can be re-run; re-running the whole file on a ready
-- account changes nothing and ends with the demo readiness check.
--
-- Run (as a user with ACCOUNTADMIN; the Workspace must be this repository):
--   EXECUTE IMMEDIATE FROM 'snow://workspace/USER$.PUBLIC."medallion-ev"/versions/live/deploy.sql';
-- Resume from a step (e.g. after the GCS IAM grant):
--   ... deploy.sql' USING (start_step => '01');
-- Run a single step:
--   ... deploy.sql' USING (only_step => '08');
-- Preview the rendered SQL without running it: add DRY_RUN = TRUE.
--
-- Manual prerequisites (the run stops with a clear error when one is missing):
--   * GCS: grant the custom IAM role on the bucket to the account's Snowflake
--     service account (step 01 error message tells how to find it).
--   * Email: alert_email must be verified by a user of this account (step 06).
--   * Cross-region listing: auto-fulfillment enabled for the account (step 08;
--     set enable_auto_fulfillment = 'Y' to let ORGADMIN enable it).
-- =============================================================================

{# ---------------------------------------------------------------------------
   Configuration: the only values to review before deploying in a new account.
   Empty string = derived at run time (see comment on each value).
   --------------------------------------------------------------------------- #}
{% set cfg = {
  'workspace':               'USER$.PUBLIC."medallion-ev"',
  'warehouse':               'COMPUTE_WH',
  'admin_user':              'marlon.kotai',
  'alert_email':             'marlon.kotai@gmail.com',
  'credit_quota':            '20',
  'credit_price_usd':        '3.00',
  'cortex_cross_region':     'ANY_REGION',
  'gcs_base_url':            'gcs://ev-demo-iceberg/ev_demo/',
  'gcs_location_name':       'ev-gcs-us-west1',
  'dbt_version':             '1.11.11',
  'compute_pool':            'SYSTEM_COMPUTE_POOL_CPU',
  'listing_consumer':        'LKFNLZD.AR06770',
  'enable_auto_fulfillment': 'N',
  'update_listings':         'N',
  'steward':                 'EV_ENGINEER'
} %}
{#
  workspace               Workspace holding this repository (Source/, dbt_ev/, ev_insights_app/).
  warehouse               Created XSMALL if missing; used by Dynamic Tables, tasks, dbt, agent, app.
  admin_user              User granted EV_ENGINEER / EV_ANALYST. Empty = the user running the deploy.
  alert_email             Alert recipient (must be verified). Empty = email of admin_user.
  credit_quota            Monthly credits of resource monitor EV_DEMO_RM (attached to warehouse).
  credit_price_usd        Contract price per credit, for the USD columns of OPS cost views.
  cortex_cross_region     Applied only when CORTEX_ENABLED_CROSS_REGION is DISABLED (agent and
                          Cortex Analyst outside the regions that host the models). Empty = never change.
  gcs_base_url            STORAGE_BASE_URL of EV_GCS_ICEBERG_VOL (Silver Iceberg tables).
  gcs_location_name       Storage location name inside the volume.
  dbt_version             dbt runtime of the EV_DEMO.GOLD.DBT_EV project object.
  compute_pool            Compute pool of the Streamlit app (container runtime).
  listing_consumer        ORG.ACCOUNT receiving the private listings. Empty = share only, no listing.
  enable_auto_fulfillment 'Y' = call SYSTEM$ENABLE_GLOBAL_DATA_SHARING_FOR_ACCOUNT as ORGADMIN.
  update_listings         'Y' = push the manifest to existing listings. Caution: updating a draft
                          publishes it; the deploy unpublishes it again (state becomes UNPUBLISHED).
  steward                 VERIFIED_BY steward of the Semantic View verified queries.
#}

{% set steps = [
  '00_setup', '01_external_volume_gcs', '02_bronze', '03_silver', '03b_gold_dbt',
  '04_orchestration', '05_dq_monitoring', '06_alerts', '07_cost_views', '08_share',
  '09_demo_controls', '10_semantic', '11_agent', '12_streamlit_app', '13_demo_baseline'
] %}
{% set start = start_step | default('00') %}
{% set only = only_step | default('') %}

{% for s in steps %}
{% if (only and s.startswith(only)) or (not only and s >= start) %}
EXECUTE IMMEDIATE FROM './sql/{{ s }}.sql'
  USING ({% for k, v in cfg.items() %}{{ k }} => '{{ v | replace("'", "''") }}'{{ ', ' if not loop.last }}{% endfor %});
{% endif %}
{% endfor %}
