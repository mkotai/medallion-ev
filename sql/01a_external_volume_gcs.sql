-- =============================================================================
-- 01a_external_volume_gcs.sql — External volume for Silver Iceberg tables
-- Role: ACCOUNTADMIN (account-level object). Run before 02_silver.sql.
-- =============================================================================
-- Decision: Silver = Iceberg on customer GCS (open access for external
-- engines); Gold = native tables (Fail-safe + Snowflake-internal consumption).
--
-- GCS bucket ev-demo-iceberg (created in the GCP console):
--   - Region us-west1 (Oregon), single region: closest to the Snowflake account
--     (AWS us-west-2, Oregon) -> lower latency. Cross-cloud egress still applies.
--   - Standard class, Autoclass off: Iceberg reads/rewrites files often;
--     Nearline/Coldline charge retrieval + minimum storage duration.
--   - Uniform bucket-level access + public access prevention enforced.
--   - Object versioning ON (no Snowflake Fail-safe on external storage) with a
--     lifecycle rule pruning noncurrent versions (Iceberg rewrites many files).
--   - No retention policy / object lock: Snowflake must delete old Iceberg files.
--   - Google-managed encryption (CMEK via GCS_SSE_KMS is a possible evolution).
--   - Custom IAM role on the bucket for the Snowflake service account:
--     storage.buckets.get, storage.objects.{create,delete,get,list}
-- -----------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;

CREATE EXTERNAL VOLUME IF NOT EXISTS EV_GCS_ICEBERG_VOL
  STORAGE_LOCATIONS = (
    (
      NAME = 'ev-gcs-us-west1'
      STORAGE_PROVIDER = 'GCS'
      STORAGE_BASE_URL = 'gcs://ev-demo-iceberg/ev_demo/'
    )
  )
  ALLOW_WRITES = TRUE
  COMMENT = 'EV demo: Silver Iceberg tables on GCS us-west1 (cross-cloud from AWS us-west-2)';

-- STORAGE_GCP_SERVICE_ACCOUNT = principal to grant the custom role on the bucket
DESC EXTERNAL VOLUME EV_GCS_ICEBERG_VOL;

-- Expect success=true and PASSED for write/read/list/delete
SELECT SYSTEM$VERIFY_EXTERNAL_VOLUME('EV_GCS_ICEBERG_VOL');

GRANT USAGE ON EXTERNAL VOLUME EV_GCS_ICEBERG_VOL TO ROLE EV_ENGINEER;
