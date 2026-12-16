--!jinja
-- =============================================================================
-- 01_external_volume_gcs.sql — External volume for Silver Iceberg tables
-- Role: ACCOUNTADMIN (account-level object). Run before 03_silver.sql.
-- Run through deploy.sql (Jinja template: gcs_base_url, gcs_location_name).
-- =============================================================================
-- Decision: Silver = Iceberg on customer GCS (open access for external
-- engines); Gold = native tables (Fail-safe + Snowflake-internal consumption).
--
-- GCS bucket ev-demo-iceberg (created in the GCP console):
--   - Region us-west1 (Oregon), single region: closest to the original Snowflake
--     account (AWS us-west-2) -> lower latency. Other accounts reach it
--     cross-region / cross-cloud (egress applies).
--   - Standard class, Autoclass off: Iceberg reads/rewrites files often;
--     Nearline/Coldline charge retrieval + minimum storage duration.
--   - Uniform bucket-level access + public access prevention enforced.
--   - Object versioning ON (no Snowflake Fail-safe on external storage) with a
--     lifecycle rule pruning noncurrent versions (Iceberg rewrites many files).
--   - No retention policy / object lock: Snowflake must delete old Iceberg files.
--   - Google-managed encryption (CMEK via GCS_SSE_KMS is a possible evolution).
--   - Custom IAM role on the bucket for the Snowflake service account:
--     storage.buckets.get, storage.objects.{create,delete,get,list}
-- Shared bucket across accounts: each Snowflake-managed Iceberg table writes to
-- <base_url>/<BASE_LOCATION>.<random suffix>/, so accounts never share a folder.
--
-- MANUAL STEP per account: every Snowflake account has its own GCP service
-- account (STORAGE_GCP_SERVICE_ACCOUNT in DESC EXTERNAL VOLUME). Grant it the
-- custom role on the bucket, then re-run: deploy.sql USING (start_step => '01').
-- -----------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;

CREATE EXTERNAL VOLUME IF NOT EXISTS EV_GCS_ICEBERG_VOL
  STORAGE_LOCATIONS = (
    (
      NAME = '{{ gcs_location_name }}'
      STORAGE_PROVIDER = 'GCS'
      STORAGE_BASE_URL = '{{ gcs_base_url }}'
    )
  )
  ALLOW_WRITES = TRUE
  COMMENT = 'EV demo: Silver Iceberg tables on GCS ({{ gcs_base_url }})';

GRANT USAGE ON EXTERNAL VOLUME EV_GCS_ICEBERG_VOL TO ROLE EV_ENGINEER;

-- Checks: same URL as the config (IF NOT EXISTS never changes an existing
-- volume) and read/write/list/delete access. Stops the deploy when they fail.
DESC EXTERNAL VOLUME EV_GCS_ICEBERG_VOL;
DECLARE
  url_mismatch EXCEPTION (-20011, 'EV_GCS_ICEBERG_VOL exists with a STORAGE_BASE_URL different from gcs_base_url in deploy.sql. Align the config, or drop the volume (only if no Iceberg table uses it) and re-run.');
  not_verified EXCEPTION (-20012, 'EV_GCS_ICEBERG_VOL cannot access GCS. Grant the custom IAM role on the bucket to the STORAGE_GCP_SERVICE_ACCOUNT shown by DESC EXTERNAL VOLUME EV_GCS_ICEBERG_VOL, then re-run deploy.sql USING (start_step => ''01'').');
BEGIN
  LET loc VARIANT := (
    SELECT PARSE_JSON(MAX("property_value")) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    WHERE "property" = 'STORAGE_LOCATION_1'
  );
  IF (loc:STORAGE_BASE_URL::STRING <> '{{ gcs_base_url }}') THEN
    RAISE url_mismatch;
  END IF;
  LET v VARIANT := PARSE_JSON(SYSTEM$VERIFY_EXTERNAL_VOLUME('EV_GCS_ICEBERG_VOL'));
  IF (NOT v:success::BOOLEAN) THEN
    RAISE not_verified;
  END IF;
  RETURN 'EV_GCS_ICEBERG_VOL verified (service account ' || loc:STORAGE_GCP_SERVICE_ACCOUNT::STRING || ')';
END;
