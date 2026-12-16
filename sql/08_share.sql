--!jinja
-- =============================================================================
-- sql/08_share.sql
-- Minimal cross-region sharing: Gold tables -> share -> private listing with
-- Cross-Cloud Auto-Fulfillment to the consumer account listing_consumer
-- (deploy.sql; originally LKFNLZD.AR06770, AWS us-east-2, from the provider
-- QHMTNWD.YRB83556, AWS us-west-2). Direct shares only work in the same region,
-- so a private listing (no provider profile/review needed) is the minimum that
-- reaches another region. Alternatives (secure views contract, replication +
-- direct share, Iceberg read) are documented in the journal.
-- Role: ACCOUNTADMIN (CREATE SHARE / CREATE LISTING exist only there).
-- Run through deploy.sql (Jinja template: warehouse, listing_consumer,
-- enable_auto_fulfillment, update_listings). listing_consumer empty = shares
-- only, no listing.
-- =============================================================================
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE {{ warehouse }};
{% if listing_consumer %}

-- Consumer must be a valid, non-trial account, other than this one
-- No RETURN in top-level blocks: under EXECUTE IMMEDIATE FROM it ends the whole file.
DECLARE
  self_consumer EXCEPTION (-20031, 'listing_consumer is this account: set another consumer in deploy.sql, or empty to skip listings.');
BEGIN
  IF (UPPER('{{ listing_consumer }}') IN (CURRENT_ORGANIZATION_NAME() || '.' || CURRENT_ACCOUNT_NAME(), CURRENT_ACCOUNT())) THEN
    RAISE self_consumer;
  END IF;
END;
SELECT SYSTEM$VALIDATE_CONSUMER_ACCOUNT('{{ listing_consumer }}');
{% endif %}

{#- Manifest of both listings. __PROVIDER__ is replaced at run time by this
    account's identifier (org.account, locator, region). -#}
{% macro manifest(title_suffix) -%}
title: "WA Electric Vehicle Population - Gold (EV_DEMO){{ title_suffix }}"
subtitle: "Monthly snapshots of registered EVs in Washington State, star schema"
description: |
  Gold layer of the EV_DEMO medallion pipeline (Washington State DOL Electric
  Vehicle Population, Socrata export). One row per vehicle per monthly snapshot
  in SHARE_VIEWS.V_EV_REGISTRATION, plus model, geography, utility and snapshot
  dimensions (GOLD.DIM_*) and an aggregated fact by snapshot x model x city
  (GOLD.FACT_AGG_MODEL_CITY).
  Privacy: vehicle identifiers (DOL vehicle id, VIN prefix) are not shared.
  vehicle_key is a salted SHA-256 pseudonym, stable across snapshots, so you can
  count distinct vehicles and track entries/exits month over month. Join
  SHARE_VIEWS.V_REGISTRATION_UTILITY on (vehicle_key, snapshot_date).
  Notes: electric_range_known_mi / base_msrp_known_usd are NULL when the source
  did not research the value (source zeros). Vehicle counts are semi-additive
  over time: sum across models/cities, never across snapshots.
  Provider account: __PROVIDER__.
listing_terms:
  type: "OFFLINE"
targets:
  accounts: ["{{ listing_consumer }}"]
auto_fulfillment:
  refresh_type: SUB_DATABASE
  refresh_schedule: "1440 MINUTE"
usage_examples:
  - title: "Vehicles per snapshot"
    description: "Registered EVs per monthly snapshot (pseudonymized vehicle key)"
    query: "SELECT snapshot_date, COUNT(DISTINCT vehicle_key) AS vehicles FROM SHARE_VIEWS.V_EV_REGISTRATION GROUP BY 1 ORDER BY 1"
  - title: "Top makes in the latest snapshot"
    description: "Aggregated fact joined to the model dimension"
    query: "SELECT m.make, SUM(a.vehicles) AS vehicles FROM GOLD.FACT_AGG_MODEL_CITY a JOIN GOLD.DIM_MODEL m USING (model_key) WHERE a.snapshot_date = (SELECT MAX(snapshot_date) FROM GOLD.DIM_SNAPSHOT) GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
resharing:
  enabled: false
{%- endmacro %}

{#- Create the listing as a draft when missing. An existing listing keeps its
    manifest and state unless update_listings = 'Y': ALTER LISTING ... AS also
    publishes a draft (seen 2026-12-13), so a listing that was not published is
    unpublished again right after (its state then reads UNPUBLISHED). -#}
{% macro listing(name, share, title_suffix) -%}
DECLARE
  af_disabled EXCEPTION (-20032, 'Auto-fulfillment is not enabled for this account: run SELECT SYSTEM$ENABLE_GLOBAL_DATA_SHARING_FOR_ACCOUNT(''<account_name>'') as ORGADMIN, or set enable_auto_fulfillment = ''Y'' in deploy.sql, then re-run deploy.sql USING (start_step => ''08'').');
BEGIN
  SHOW LISTINGS LIKE '{{ name }}';
  LET st VARCHAR := (SELECT MAX("state") FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) WHERE "name" = '{{ name }}');
  LET m VARCHAR := $${{ manifest(title_suffix) }}$$;
  m := REPLACE(m, '__PROVIDER__', CURRENT_ORGANIZATION_NAME() || '.' || CURRENT_ACCOUNT_NAME()
         || ' (account locator ' || CURRENT_ACCOUNT() || ', ' || CURRENT_REGION() || ')');
  IF (st IS NULL) THEN
    EXECUTE IMMEDIATE 'CREATE EXTERNAL LISTING {{ name }} SHARE {{ share }} AS $$' || m || '$$ PUBLISH = FALSE REVIEW = FALSE';
{%- if update_listings == 'Y' %}
  ELSE
    EXECUTE IMMEDIATE 'ALTER LISTING {{ name }} AS $$' || m || '$$';
    IF (st <> 'PUBLISHED') THEN
      ALTER LISTING {{ name }} UNPUBLISH;
    END IF;
{%- endif %}
  END IF;
EXCEPTION
  WHEN STATEMENT_ERROR THEN
    IF (SQLCODE = 90863) THEN
      RAISE af_disabled;
    END IF;
    RAISE;
END;
{%- endmacro %}

-- -----------------------------------------------------------------------------
-- 0. Shared contract without vehicle identifiers (EV_ENGINEER).
--    Fact and bridge are shared through secure views: dol_vehicle_id, vin_1_10
--    and load_id are dropped; vehicle_key = salted SHA-256 of dol_vehicle_id,
--    stable across snapshots (distinct counts, month-over-month entries/exits)
--    and not reversible without the salt. The salt is generated once in the
--    account (never in Git, never shared); recreating it changes every key.
--    Dimensions and the aggregated fact carry no vehicle id and stay tables.
-- -----------------------------------------------------------------------------
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;

CREATE TABLE IF NOT EXISTS EV_DEMO.GOVERNANCE.SHARE_SALT (
  salt       STRING NOT NULL,
  created_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Secret salt for vehicle_key pseudonymization in SHARE_VIEWS. Never shared, never in Git. Do not recreate: changing it changes every vehicle_key.';

INSERT INTO EV_DEMO.GOVERNANCE.SHARE_SALT (salt)
SELECT RANDSTR(32, RANDOM()) WHERE NOT EXISTS (SELECT 1 FROM EV_DEMO.GOVERNANCE.SHARE_SALT);

CREATE OR REPLACE SECURE VIEW EV_DEMO.SHARE_VIEWS.V_EV_REGISTRATION
COMMENT = 'Shared contract: one row per vehicle per snapshot. vehicle_key = salted SHA-256 of dol_vehicle_id (stable across snapshots, not reversible). No dol_vehicle_id, vin_1_10 or load_id.'
AS
SELECT
  SHA2(s.salt || TO_VARCHAR(f.dol_vehicle_id), 256) AS vehicle_key,
  f.snapshot_date, f.model_key, f.geo_key, f.city_key, f.vin_valid, f.cafv_code,
  f.range_researched, f.electric_range_known_mi, f.msrp_known, f.base_msrp_known_usd, f.utility_count
FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION AS f
CROSS JOIN EV_DEMO.GOVERNANCE.SHARE_SALT AS s;

CREATE OR REPLACE SECURE VIEW EV_DEMO.SHARE_VIEWS.V_REGISTRATION_UTILITY
COMMENT = 'Shared contract: vehicle x snapshot x electric utility. Join to V_EV_REGISTRATION on (vehicle_key, snapshot_date). No dol_vehicle_id.'
AS
SELECT
  SHA2(s.salt || TO_VARCHAR(b.dol_vehicle_id), 256) AS vehicle_key,
  b.snapshot_date, b.utility_key, b.type_group_seq, b.seq_in_group, b.allocation_weight, b.is_shared_territory
FROM EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY AS b
CROSS JOIN EV_DEMO.GOVERNANCE.SHARE_SALT AS s;

USE ROLE ACCOUNTADMIN;

-- -----------------------------------------------------------------------------
-- 1. Share: 4 dimensions + aggregated fact (tables) and the 2 secure views
--    (fact and bridge without vehicle identifiers). Views reference only
--    EV_DEMO objects (GET_OBJECT_REFERENCES), so no REFERENCE_USAGE is needed.
--    Migration done on 2026-12-13: views granted first, then
--    REVOKE SELECT ON TABLE GOLD.FACT_EV_REGISTRATION / BRIDGE_REGISTRATION_UTILITY.
-- -----------------------------------------------------------------------------
CREATE SHARE IF NOT EXISTS EV_DEMO_GOLD_SHARE
  COMMENT = 'EV Population Gold (star schema) - minimal share of Gold tables';

GRANT USAGE ON DATABASE EV_DEMO TO SHARE EV_DEMO_GOLD_SHARE;
GRANT USAGE ON SCHEMA EV_DEMO.GOLD TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_MODEL TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_GEOGRAPHY TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_UTILITY TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_SNAPSHOT TO SHARE EV_DEMO_GOLD_SHARE;
GRANT USAGE ON SCHEMA EV_DEMO.SHARE_VIEWS TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON VIEW EV_DEMO.SHARE_VIEWS.V_EV_REGISTRATION TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON VIEW EV_DEMO.SHARE_VIEWS.V_REGISTRATION_UTILITY TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY TO SHARE EV_DEMO_GOLD_SHARE;

SHOW GRANTS TO SHARE EV_DEMO_GOLD_SHARE;

{% if listing_consumer %}
-- -----------------------------------------------------------------------------
-- 2. Private listing (draft first; publish only after review)
--    SUB_DATABASE = object-level replication of the shared objects only (not the
--    whole EV_DEMO database). Daily refresh: data changes monthly.
--    Resharing disabled: third-party public data, demo consumer only.
--    Cross-region needs auto-fulfillment enabled for the account (ORGADMIN).
-- -----------------------------------------------------------------------------
{% if enable_auto_fulfillment == 'Y' %}
USE ROLE ORGADMIN;
SELECT SYSTEM$ENABLE_GLOBAL_DATA_SHARING_FOR_ACCOUNT(CURRENT_ACCOUNT_NAME());
USE ROLE ACCOUNTADMIN;
{% endif %}
-- No pre-check: SYSTEM$IS_GLOBAL_DATA_SHARING_ENABLED_FOR_ACCOUNT is not callable
-- by ACCOUNTADMIN alone. CREATE LISTING fails with 090863 when auto-fulfillment
-- is off; the listing block turns it into the instructions below.
{{ listing('EV_DEMO_GOLD_LISTING', 'EV_DEMO_GOLD_SHARE', '') }}

-- Publish (done 2026-12-13 after review in the original account):
-- ALTER LISTING EV_DEMO_GOLD_LISTING PUBLISH;
{% endif %}

-- -----------------------------------------------------------------------------
-- 3. V2 listing kept as DRAFT for the live demo (publish during the panel).
--    A share can back only one listing, so V2 has its own share with the same
--    objects. Same refresh_schedule as V1: listings on the same database with
--    different refresh frequencies fail to update (refresh_schedule_override).
-- -----------------------------------------------------------------------------
CREATE SHARE IF NOT EXISTS EV_DEMO_GOLD_SHARE_V2
  COMMENT = 'EV Population Gold (star schema) - V2 demo listing share';

GRANT USAGE ON DATABASE EV_DEMO TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT USAGE ON SCHEMA EV_DEMO.GOLD TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_MODEL TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_GEOGRAPHY TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_UTILITY TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_SNAPSHOT TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT USAGE ON SCHEMA EV_DEMO.SHARE_VIEWS TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON VIEW EV_DEMO.SHARE_VIEWS.V_EV_REGISTRATION TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON VIEW EV_DEMO.SHARE_VIEWS.V_REGISTRATION_UTILITY TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY TO SHARE EV_DEMO_GOLD_SHARE_V2;

{% if listing_consumer %}
{{ listing('EV_DEMO_GOLD_LISTING_V2', 'EV_DEMO_GOLD_SHARE_V2', ' V2') }}

-- Live demo: ALTER LISTING EV_DEMO_GOLD_LISTING_V2 PUBLISH;
-- After the demo: ALTER LISTING EV_DEMO_GOLD_LISTING_V2 UNPUBLISH;
SHOW LISTINGS LIKE 'EV_DEMO_GOLD_LISTING%';
{% else %}
SHOW SHARES LIKE 'EV_DEMO_GOLD_SHARE%';
{% endif %}
