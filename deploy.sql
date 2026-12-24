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
--   * County map (optional): Get the free Marketplace listing "U.S. Census Block
--     Group Metadata with Geometry" (GZTYZ7P39MY) as census_db (step 03c).
--   * AI guardrails (step 14, runs before the readiness check 13): ai_budget_email
--     must be the verified e-mail of a user of this account.
--   * EV charging stations (step 15, optional): Snowflake Postgres available in the
--     account's region, and secret EV_DEMO.OPS.AFDC_API_KEY (GENERIC_STRING, free NREL
--     API key from developer.nlr.gov). Otherwise set charging_enabled = 'false'.
--     Step 15 creates ACCOUNT-level objects (Postgres instance, network policy,
--     integration) that DROP DATABASE EV_DEMO does not remove: sql/teardown_account_objects.sql.
--   * Openflow CDC (step 16, optional): Openflow gen 2 enabled and its terms accepted in the
--     account, and the JDBC driver openflow/postgresql-42.7.10.jar in this Workspace. First run
--     takes ~20 min (deployment + runtime provisioning). Otherwise set openflow_enabled = 'false'.
--   * Charging stations Silver (step 17): grants SELECT and CHANGE_TRACKING on the Openflow-owned
--     BRONZE_AFDC.EV_CHARGING_STATION; re-run it if the connector recreates that table.
--   * Charging stations Gold (step 18): dbt models tag:charging, built only when the county
--     shapes of step 03c exist (census listing); otherwise skipped (readiness WARN).
--   Order: Semantic View and agent (10, 11) run after 18 so they include the charging tables
--     when they exist; the app (12) reads them at run time only.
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
  'credit_quota':            '30',
  'credit_price_usd':        '3.00',
  'cortex_cross_region':     'ANY_REGION',
  'gcs_base_url':            'gcs://ev-demo-iceberg/ev_demo/',
  'gcs_location_name':       'ev-gcs-us-west1',
  'dbt_version':             '1.11.11',
  'compute_pool':            'SYSTEM_COMPUTE_POOL_CPU',
  'listing_consumer':        'LKFNLZD.AR06770',
  'enable_auto_fulfillment': 'Y',
  'update_listings':         'N',
  'steward':                 'EV_ENGINEER',
  'census_db':               'U_S_CENSUS_BLOCK_GROUP_METADATA_WITH_GEOMETRY',
  'app_idle_seconds':        '86400',
  'ai_quota_roles':          'EV_ANALYST,EV_ENGINEER,ACCOUNTADMIN,SYSADMIN',
  'ai_quota_monthly_credits': '100',
  'ai_budget_monthly_credits': '100',
  'ai_budget_email':         'marlon.kotai@gmail.com',
  'charging_enabled':        'true',
  'env_prefix':              'EV',
  'afdc_sim_min_pct':        '1',
  'afdc_sim_max_pct':        '3',
  'openflow_enabled':        'true',
  'openflow_window_enabled': 'true',
  'openflow_window_start':   '8',
  'openflow_window_end':     '20',
  'openflow_window_tz':      'America/Sao_Paulo'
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
  census_db               Database created by Get of Marketplace listing GZTYZ7P39MY (county outlines
                          for the app map). Missing database = empty table, map hidden.
  app_idle_seconds        Idle time before the Streamlit app shuts down. Snowflake accepts 86400-604800
                          (24 h to 7 days) for Streamlit apps; shorter values are rejected.
  ai_quota_roles          Users granted (directly) any of these roles are in the AI quota and in the
                          FinOps group tag (EV_DEMO.OPS.FINOPS_GROUP) summed by the AI budget.
  ai_quota_monthly_credits Per-user monthly AI credits (AI Functions, Agents, CoWork, CoCo). Users are
                          e-mailed at 80% and 100% and BLOCKED at 100%. Release a user manually with
                          CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_PER_USER_LIMIT(<higher>, 'MONTHLY').
  ai_budget_monthly_credits Monthly AI credits of the whole group (budget EV_DEMO.OPS.EV_AI_BUDGET, notify only).
  ai_budget_email         Budget and quota admin e-mail (verified). Empty = alert_email.
  charging_enabled        'true' = step 15: AFDC API -> Snowflake Postgres <env_prefix>_PG, daily task
                          (source of the Openflow CDC demo). 'false' = skip (readiness WARN).
  env_prefix              Prefix of the account-level objects of step 15 (<prefix>_PG, <prefix>_PG_INGRESS_POLICY,
                          <prefix>_AFDC_PG_EAI): set a different one per environment in the same account.
  afdc_sim_min_pct        Demo churn: each daily load keeps a random (100 - min..max)% of the WA stations
  afdc_sim_max_pct        (seed = load date), so CDC sees inserts/deletes every day. 0 and 0 = exact copy.
  openflow_enabled        'true' = step 16: Openflow gen 2 PostgreSQL CDC <env_prefix>_PG -> EV_DEMO.BRONZE_AFDC
                          (needs step 15). 'false' = skip (readiness WARN). The deployment bills 24 h.
  openflow_window_enabled 'true' = run the CDC runtime and Postgres only between openflow_window_start and
  openflow_window_start   openflow_window_end (hours 0-23, timezone openflow_window_tz); changes made outside
  openflow_window_end     the window replay from the replication slot at the next start.
  openflow_window_tz
#}

{% set steps = [
  '00_setup', '01_external_volume_gcs', '02_bronze', '03_silver', '03b_gold_dbt', '03c_county_shapes',
  '04_orchestration', '05_dq_monitoring', '06_alerts', '07_cost_views', '08_share',
  '09_demo_controls', '12_streamlit_app', '14_finops_guardrails', '15_charging_postgres', '16_openflow_cdc', '17_charging_silver', '18_charging_gold', '19_charging_demo', '10_semantic', '11_agent', '13_demo_baseline'
] %}
{% set start = start_step | default('00') %}
{% set only = only_step | default('') %}

{# start_step = position in the list above, not text order: '13_demo_baseline' runs last, so
   resuming from '14', '15' or '16' must still run it (a string comparison '13...' >= '16' skipped it) #}
{% set ns = namespace(started=false) %}
{% for s in steps %}
{% if s.startswith(start) %}{% set ns.started = true %}{% endif %}
{% if (only and s.startswith(only)) or (not only and ns.started) %}
EXECUTE IMMEDIATE FROM './sql/{{ s }}.sql'
  USING ({% for k, v in cfg.items() %}{{ k }} => '{{ v | replace("'", "''") }}'{{ ', ' if not loop.last }}{% endfor %});
{% endif %}
{% endfor %}
