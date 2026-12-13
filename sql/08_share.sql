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
-- 1. Share: the 7 Gold Dynamic Tables (minimal option; exposes the internal
--    model, including dol_vehicle_id / vin_1_10 / load_id on the fact).
-- -----------------------------------------------------------------------------
CREATE SHARE IF NOT EXISTS EV_DEMO_GOLD_SHARE
  COMMENT = 'EV Population Gold (star schema) - minimal share of Gold tables';

GRANT USAGE ON DATABASE EV_DEMO TO SHARE EV_DEMO_GOLD_SHARE;
GRANT USAGE ON SCHEMA EV_DEMO.GOLD TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_MODEL TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_GEOGRAPHY TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_UTILITY TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.DIM_SNAPSHOT TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION TO SHARE EV_DEMO_GOLD_SHARE;
GRANT SELECT ON TABLE EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY TO SHARE EV_DEMO_GOLD_SHARE;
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
  (currently 2023-01-31 and 2023-02-28) plus model, geography, utility and
  snapshot dimensions and an aggregated fact by snapshot x model x city.
  Notes: electric_range_known_mi / base_msrp_known_usd are NULL when the source
  did not research the value (source zeros). FACT_AGG_MODEL_CITY.vehicles is
  semi-additive over time: sum across models/cities, never across snapshots.
listing_terms:
  type: "OFFLINE"
targets:
  accounts: ["LKFNLZD.AR06770"]
auto_fulfillment:
  refresh_type: SUB_DATABASE
  refresh_schedule: "1440 MINUTE"
usage_examples:
  - title: "Vehicles per snapshot"
    description: "Registered EVs per monthly snapshot"
    query: "SELECT snapshot_date, COUNT(*) AS vehicles FROM GOLD.FACT_EV_REGISTRATION GROUP BY 1 ORDER BY 1"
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
GRANT SELECT ON TABLE EV_DEMO.GOLD.FACT_EV_REGISTRATION TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON TABLE EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY TO SHARE EV_DEMO_GOLD_SHARE_V2;
GRANT SELECT ON TABLE EV_DEMO.GOLD.FACT_AGG_MODEL_CITY TO SHARE EV_DEMO_GOLD_SHARE_V2;

CREATE EXTERNAL LISTING IF NOT EXISTS EV_DEMO_GOLD_LISTING_V2
  SHARE EV_DEMO_GOLD_SHARE_V2 AS
$$
title: "WA Electric Vehicle Population - Gold (EV_DEMO) V2"
subtitle: "Monthly snapshots of registered EVs in Washington State, star schema"
description: |
  Gold layer of the EV_DEMO medallion pipeline (Washington State DOL Electric
  Vehicle Population, Socrata export). One row per vehicle per monthly snapshot
  (currently 2023-01-31 and 2023-02-28) plus model, geography, utility and
  snapshot dimensions and an aggregated fact by snapshot x model x city.
  Notes: electric_range_known_mi / base_msrp_known_usd are NULL when the source
  did not research the value (source zeros). FACT_AGG_MODEL_CITY.vehicles is
  semi-additive over time: sum across models/cities, never across snapshots.
listing_terms:
  type: "OFFLINE"
targets:
  accounts: ["LKFNLZD.AR06770"]
auto_fulfillment:
  refresh_type: SUB_DATABASE
  refresh_schedule: "1440 MINUTE"
usage_examples:
  - title: "Vehicles per snapshot"
    description: "Registered EVs per monthly snapshot"
    query: "SELECT snapshot_date, COUNT(*) AS vehicles FROM GOLD.FACT_EV_REGISTRATION GROUP BY 1 ORDER BY 1"
  - title: "Top makes in the latest snapshot"
    description: "Aggregated fact joined to the model dimension"
    query: "SELECT m.make, SUM(a.vehicles) AS vehicles FROM GOLD.FACT_AGG_MODEL_CITY a JOIN GOLD.DIM_MODEL m USING (model_key) WHERE a.snapshot_date = (SELECT MAX(snapshot_date) FROM GOLD.DIM_SNAPSHOT) GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
resharing:
  enabled: false
$$
PUBLISH = FALSE REVIEW = FALSE;

-- Live demo: ALTER LISTING EV_DEMO_GOLD_LISTING_V2 PUBLISH;
SHOW LISTINGS LIKE 'EV_DEMO_GOLD_LISTING%';
