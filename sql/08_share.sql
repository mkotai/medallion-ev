-- =============================================================================
-- sql/08_share.sql
-- Minimal cross-region sharing: Gold tables -> share -> private listing with
-- Cross-Cloud Auto-Fulfillment to the consumer LKFNLZD.AR06770 (AWS us-east-2).
-- Provider: QHMTNWD.YRB83556 (AWS us-west-2). Direct shares only work in the
-- same region, so a private listing (no provider profile/review needed) is the
-- minimum that reaches another region. Alternatives (secure views contract,
-- replication + direct share, Iceberg read) are documented in the journal.
-- Role: ACCOUNTADMIN (CREATE SHARE / CREATE LISTING exist only there).
-- =============================================================================
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;

-- Consumer must be a valid, non-trial account
SELECT SYSTEM$VALIDATE_CONSUMER_ACCOUNT('LKFNLZD.AR06770');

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

-- -----------------------------------------------------------------------------
-- 2. Private listing (draft first; publish only after review)
--    SUB_DATABASE = object-level replication of the shared objects only (not the
--    whole EV_DEMO database). Daily refresh: data changes monthly.
--    Resharing disabled: third-party public data, demo consumer only.
-- -----------------------------------------------------------------------------
CREATE EXTERNAL LISTING IF NOT EXISTS EV_DEMO_GOLD_LISTING
  SHARE EV_DEMO_GOLD_SHARE AS
$$
title: "WA Electric Vehicle Population - Gold (EV_DEMO)"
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
listing_terms:
  type: "OFFLINE"
targets:
  accounts: ["LKFNLZD.AR06770"]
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
$$
PUBLISH = FALSE REVIEW = FALSE;

DESCRIBE LISTING EV_DEMO_GOLD_LISTING;

-- Publish (done 2026-12-13 after review):
-- ALTER LISTING EV_DEMO_GOLD_LISTING PUBLISH;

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

CREATE EXTERNAL LISTING IF NOT EXISTS EV_DEMO_GOLD_LISTING_V2
  SHARE EV_DEMO_GOLD_SHARE_V2 AS
$$
title: "WA Electric Vehicle Population - Gold (EV_DEMO) V2"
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
listing_terms:
  type: "OFFLINE"
targets:
  accounts: ["LKFNLZD.AR06770"]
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
$$
PUBLISH = FALSE REVIEW = FALSE;

-- Live demo: ALTER LISTING EV_DEMO_GOLD_LISTING_V2 PUBLISH;
-- Existing listings are updated with ALTER LISTING <name> AS $$<full manifest>$$.
-- Caution (seen 2026-12-13): on a draft listing that statement also PUBLISHES it;
-- run ALTER LISTING EV_DEMO_GOLD_LISTING_V2 UNPUBLISH afterwards to keep it for the demo.
SHOW LISTINGS LIKE 'EV_DEMO_GOLD_LISTING%';
