-- =============================================================================
-- 01_bronze.sql — Landing (stage + file format) and Bronze ingestion
-- Role: EV_ENGINEER (owner). Idempotent.
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE COMPUTE_WH;

-- -----------------------------------------------------------------------------
-- 1. File format + internal stage
--    Socrata export is ONE JSON object {meta, data}; no outer array to strip.
--    Internal stage (not external S3/GCS): zero cloud setup, Snowflake-managed
--    encryption, storage billed at Snowflake rates. External stage is the choice
--    when files already live in a customer bucket (avoids a copy).
--    DIRECTORY = TRUE: file catalog for auditing and future auto-refresh/stream.
-- -----------------------------------------------------------------------------
CREATE FILE FORMAT IF NOT EXISTS EV_DEMO.RAW.FF_JSON
  TYPE = JSON
  STRIP_OUTER_ARRAY = FALSE
  COMPRESSION = AUTO
  COMMENT = 'Socrata JSON export: single object {meta, data}';

CREATE STAGE IF NOT EXISTS EV_DEMO.RAW.EV_LANDING
  ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')
  DIRECTORY = (ENABLE = TRUE)
  FILE_FORMAT = EV_DEMO.RAW.FF_JSON
  COMMENT = 'Landing zone for EV population source files';

-- -----------------------------------------------------------------------------
-- 2. Workspace (Git-versioned Source/) -> stage
--    COPY FILES is server-side: no download/upload through the client.
--    Prefix ev_population/ allows multiple datasets in one landing stage.
-- -----------------------------------------------------------------------------
COPY FILES INTO @EV_DEMO.RAW.EV_LANDING/ev_population/
  FROM 'snow://workspace/USER$.PUBLIC."medallion-ev"/versions/live/Source/'
  FILES = ('ElectricVehiclePopulationData.json');

ALTER STAGE EV_DEMO.RAW.EV_LANDING REFRESH;

SELECT relative_path, size, md5, last_modified
FROM DIRECTORY(@EV_DEMO.RAW.EV_LANDING);

-- -----------------------------------------------------------------------------
-- 3. Bronze table: one row per source file, whole document as VARIANT
--    Why not one row per vehicle here? Socrata is positional ({meta, data[][]}):
--    column names live in meta. Keeping the full document makes Bronze a
--    faithful, replayable copy (schema + data together); parsing is Silver's job.
--    Trade-off: VARIANT max 16 MB. This file is 9 MB; the full WA dataset
--    (~200k rows) would not fit -> then split rows at ingest (Snowpark reading
--    the staged file) and keep meta in a separate table.
--    CHANGE_TRACKING = TRUE: lets downstream Dynamic Tables / Streams refresh
--    incrementally from an append-only Bronze.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS EV_DEMO.BRONZE.EV_RAW_FILES (
  load_id                STRING        DEFAULT UUID_STRING(),
  file_name              STRING        NOT NULL,
  file_content_key       STRING,
  file_last_modified     TIMESTAMP_NTZ,
  file_rows              NUMBER,
  source_rows_updated_at TIMESTAMP_NTZ,
  raw_doc                VARIANT       NOT NULL,
  loaded_at              TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  loaded_by              STRING        DEFAULT CURRENT_USER()
)
  CHANGE_TRACKING = TRUE
  COMMENT = 'Bronze: raw Socrata JSON, one row per source file (immutable, append-only)';

-- -----------------------------------------------------------------------------
-- 4. Load. COPY INTO (batch) chosen over Snowpipe: source is a monthly export,
--    not a continuous feed. Snowpipe/auto-ingest = choice for frequent arrivals
--    (serverless, per-file billing); Openflow = operational sources (CDC).
--    Load metadata (64 days) makes the load idempotent: re-running skips files
--    already loaded -> safe for orchestrated retries. No FORCE.
--    file_rows / source_rows_updated_at captured at load for reconciliation and
--    freshness checks downstream.
-- -----------------------------------------------------------------------------
COPY INTO EV_DEMO.BRONZE.EV_RAW_FILES
  (file_name, file_content_key, file_last_modified, file_rows, source_rows_updated_at, raw_doc)
FROM (
  SELECT
    METADATA$FILENAME,
    METADATA$FILE_CONTENT_KEY,
    METADATA$FILE_LAST_MODIFIED,
    ARRAY_SIZE($1:data),
    TO_TIMESTAMP_NTZ($1:meta:view:rowsUpdatedAt::NUMBER),
    $1
  FROM @EV_DEMO.RAW.EV_LANDING/ev_population/
)
FILE_FORMAT = (FORMAT_NAME = 'EV_DEMO.RAW.FF_JSON')
ON_ERROR = ABORT_STATEMENT;

-- Validation: expect 1 file, 22,183 rows, 28 meta columns
SELECT file_name, file_rows, ARRAY_SIZE(raw_doc:meta:view:columns) AS meta_cols,
       source_rows_updated_at, loaded_at
FROM EV_DEMO.BRONZE.EV_RAW_FILES;
