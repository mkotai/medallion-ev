--!jinja
-- =============================================================================
-- 02_bronze.sql — Landing (stage + file format) and Bronze ingestion (Snowpark)
-- Role: EV_ENGINEER (owner). Idempotent.
-- Run through deploy.sql (Jinja template: warehouse, workspace).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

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
--    Copied only when missing: re-copying would raise an upload event on the
--    landing stream (04_orchestration) and start the Task DAG for nothing.
-- -----------------------------------------------------------------------------
ALTER STAGE EV_DEMO.RAW.EV_LANDING REFRESH;

BEGIN
  LET n NUMBER := (
    SELECT COUNT(*) FROM DIRECTORY(@EV_DEMO.RAW.EV_LANDING)
    WHERE relative_path = 'ev_population/ElectricVehiclePopulationData.json'
  );
  IF (n = 0) THEN
    COPY FILES INTO @EV_DEMO.RAW.EV_LANDING/ev_population/
      FROM 'snow://workspace/{{ workspace }}/versions/live/Source/'
      FILES = ('ElectricVehiclePopulationData.json');
    ALTER STAGE EV_DEMO.RAW.EV_LANDING REFRESH;
    RETURN 'January file copied to the landing stage';
  END IF;
  RETURN 'January file already in the landing stage';
END;

SELECT relative_path, size, md5, last_modified
FROM DIRECTORY(@EV_DEMO.RAW.EV_LANDING);

-- -----------------------------------------------------------------------------
-- 3. Bronze tables (append-only, raw values, CHANGE_TRACKING for incremental DTs)
--    EV_SOURCE_FILES: 1 row per ingested file = load registry + file metadata
--      (schema fingerprint, snapshot/publication dates, column dictionary).
--    EV_SOURCE_ROWS : 1 row per source record; positional array mapped to
--      fieldName -> value OBJECT, values kept as delivered (strings, no typing).
--    Why 2 tables: file-level attributes are stored once (no repetition per
--    row) and Silver joins them by load_id; rows table scales past the 16 MB
--    VARIANT limit of the former single-document design (EV_RAW_FILES, dropped).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS EV_DEMO.BRONZE.EV_SOURCE_FILES (
  load_id                STRING        NOT NULL,
  file_name              STRING        NOT NULL,
  stage_md5              STRING        COMMENT 'MD5 reported by LIST; idempotency key with file_name',
  content_md5            STRING        COMMENT 'MD5 of file bytes',
  file_size              NUMBER,
  file_rows              NUMBER        COMMENT 'Rows in source data[] (reconciliation baseline)',
  source_rows_updated_at TIMESTAMP_NTZ COMMENT 'Socrata rowsUpdatedAt = publication time (source freshness)',
  snapshot_date          DATE          COMMENT 'Registered "as of" date from meta free text',
  snapshot_date_source   STRING        COMMENT 'META_PERIOD_OF_TIME | FALLBACK_ROWS_UPDATED',
  schema_hash            STRING        COMMENT 'MD5 of business (fieldName, type) pairs',
  columns_meta           VARIANT       COMMENT 'Column dictionary from meta.view.columns',
  dataset_meta           VARIANT       COMMENT 'Dataset id/name/attribution/custom_fields',
  loaded_at              TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP() COMMENT 'Pipeline freshness',
  loaded_by              STRING        DEFAULT CURRENT_USER(),
  CONSTRAINT pk_ev_source_files PRIMARY KEY (load_id) RELY
)
  CHANGE_TRACKING = TRUE
  COMMENT = 'Bronze: load registry, 1 row per ingested Socrata file (append-only)';

CREATE TABLE IF NOT EXISTS EV_DEMO.BRONZE.EV_SOURCE_ROWS (
  load_id        STRING NOT NULL COMMENT 'FK to EV_SOURCE_FILES',
  row_num        NUMBER NOT NULL COMMENT 'Position in source data[]',
  socrata_row_id STRING          COMMENT 'Socrata :sid (lineage to source row)',
  record         OBJECT          COMMENT 'fieldName -> raw value (as delivered)',
  ingested_at    TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  CONSTRAINT pk_ev_source_rows PRIMARY KEY (load_id, row_num) RELY,
  CONSTRAINT fk_ev_source_rows_file FOREIGN KEY (load_id)
    REFERENCES EV_DEMO.BRONZE.EV_SOURCE_FILES (load_id) RELY
)
  CHANGE_TRACKING = TRUE
  COMMENT = 'Bronze: 1 row per Socrata record, raw values by fieldName (append-only)';

-- -----------------------------------------------------------------------------
-- 4. Snowpark ingestion procedure
--    Source of truth: snowpark/ingest_socrata.py (inlined below; keep in sync).
--    Why Snowpark here: parsing a positional format by column name and
--    streaming large files from the stage is natural in Python; keeping it at
--    ingestion lets Silver be plain SQL with INCREMENTAL refresh.
--    Alternatives considered: (A) LATERAL FLATTEN in Silver (incremental, but
--    keeps 16 MB limit); (C) Stream + Task + UDTF into a plain Iceberg table;
--    (D) custom-incremental DT. See docs journal.
--    EXECUTE AS OWNER: reads the internal stage with EV_ENGINEER privileges.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE EV_DEMO.BRONZE.SP_INGEST_SOCRATA(prefix VARCHAR)
  RETURNS VARIANT
  LANGUAGE PYTHON
  RUNTIME_VERSION = '3.11'
  PACKAGES = ('snowflake-snowpark-python')
  HANDLER = 'main'
  COMMENT = 'Ingest new Socrata JSON files from @RAW.EV_LANDING/<prefix> into Bronze (idempotent)'
  EXECUTE AS OWNER
AS
$$
"""Snowpark stored procedure: ingest Socrata JSON exports from a stage into Bronze.

Deployed by sql/02_bronze.sql as EV_DEMO.BRONZE.SP_INGEST_SOCRATA(VARCHAR).
This file is the source of truth (lint + local tests); the DDL inlines it.

Why parse at ingestion (not in a Silver UDTF):
- A Python UDTF joined via LATERAL forces FULL refresh on the Silver Dynamic
  Table. Landing one row per record in Bronze lets Silver be plain SQL and
  refresh INCREMENTAL: a new monthly file only processes its own rows.
- Reading the staged file with SnowflakeFile removes the 16 MB VARIANT limit
  of loading the whole document into one Bronze row.
- Bronze stays raw: values are kept as delivered (strings); the only change is
  mapping positional arrays to names from meta.view.columns[].fieldName.

Idempotency: a file is skipped when (file_name, stage_md5) is already in
BRONZE.EV_SOURCE_FILES. The file row is written last, so a failed run leaves
only orphan record rows, which are purged at the start of the next run and are
invisible to Silver (inner join on load_id).
"""

import hashlib
import json
import re
import uuid
from datetime import UTC, datetime

# Socrata system columns (":sid", ":id", ...) and computed georegions
# (":@computed_region_*") are prefixed with ":" and are not business data.
SYSTEM_PREFIX = ":"
SNAPSHOT_PATTERN = re.compile(r"as of\s+([A-Za-z]+\s+\d{1,2},\s+\d{4})", re.IGNORECASE)

STAGE = "@EV_DEMO.RAW.EV_LANDING"
FILES_TABLE = "EV_DEMO.BRONZE.EV_SOURCE_FILES"
ROWS_TABLE = "EV_DEMO.BRONZE.EV_SOURCE_ROWS"
BATCH_SIZE = 50_000


def _epoch_to_ntz(value):
    if value is None:
        return None
    return datetime.fromtimestamp(int(value), tz=UTC).replace(tzinfo=None)


def parse_file_meta(doc):
    """File-level attributes: schema fingerprint, snapshot and publication dates."""
    view = doc["meta"]["view"]
    columns = view["columns"]
    business_cols = [
        (pos, c["fieldName"], c.get("dataTypeName"))
        for pos, c in enumerate(columns)
        if not c["fieldName"].startswith(SYSTEM_PREFIX)
    ]
    schema_hash = hashlib.md5(
        json.dumps([(n, t) for _, n, t in business_cols]).encode()
    ).hexdigest()

    # Snapshot reference date lives only in free text, e.g.
    # "Data includes ... registered as of January 31, 2023."
    # Fallback: date the rows were published (rowsUpdatedAt).
    published_at = _epoch_to_ntz(view.get("rowsUpdatedAt"))
    period_text = (
        view.get("metadata", {})
        .get("custom_fields", {})
        .get("Temporal", {})
        .get("Period of Time", "")
    )
    snapshot_date, snapshot_source = None, None
    match = SNAPSHOT_PATTERN.search(period_text or "")
    if match:
        try:
            snapshot_date = datetime.strptime(
                re.sub(r"\s+", " ", match.group(1)), "%B %d, %Y"
            ).date()
            snapshot_source = "META_PERIOD_OF_TIME"
        except ValueError:
            snapshot_date = None
    if snapshot_date is None and published_at is not None:
        snapshot_date = published_at.date()
        snapshot_source = "FALLBACK_ROWS_UPDATED"

    return {
        "business_cols": business_cols,
        "sid_pos": next(
            (i for i, c in enumerate(columns) if c["fieldName"] == ":sid"), None
        ),
        "schema_hash": schema_hash,
        "snapshot_date": snapshot_date,
        "snapshot_date_source": snapshot_source,
        "source_rows_updated_at": published_at,
        "file_rows": len(doc.get("data") or []),
        "columns_meta": [
            {
                "position": pos,
                "fieldName": c["fieldName"],
                "name": c.get("name"),
                "dataTypeName": c.get("dataTypeName"),
                "description": c.get("description"),
            }
            for pos, c in enumerate(columns)
        ],
        "dataset": {
            "id": view.get("id"),
            "name": view.get("name"),
            "attribution": view.get("attribution"),
            "custom_fields": view.get("metadata", {}).get("custom_fields"),
        },
    }


def iter_records(doc, file_meta):
    """Yield (row_num, socrata_row_id, record) with values kept as delivered."""
    business_cols = file_meta["business_cols"]
    sid_pos = file_meta["sid_pos"]
    for row_num, row in enumerate(doc.get("data") or [], start=1):
        record = {name: row[pos] for pos, name, _ in business_cols if pos < len(row)}
        socrata_row_id = row[sid_pos] if sid_pos is not None else None
        yield row_num, socrata_row_id, record


def _list_files(session, prefix):
    listed = session.sql(f"LIST {STAGE}/{prefix}").collect()
    files = []
    for f in listed:
        # LIST returns "<stage_name>/<relative_path>"
        relative = f["name"].split("/", 1)[1]
        if relative.lower().endswith(".json"):
            files.append((relative, f["md5"], f["size"]))
    return sorted(files)


def _already_loaded(session):
    rows = session.sql(f"SELECT file_name, stage_md5 FROM {FILES_TABLE}").collect()
    return {(r["FILE_NAME"], r["STAGE_MD5"]) for r in rows}


def main(session, prefix):
    from snowflake.snowpark.files import SnowflakeFile
    from snowflake.snowpark.functions import col, parse_json, to_object
    from snowflake.snowpark.types import (
        LongType,
        StringType,
        StructField,
        StructType,
    )

    # Purge rows of runs that failed before writing their file row.
    session.sql(
        f"DELETE FROM {ROWS_TABLE} WHERE load_id NOT IN "
        f"(SELECT load_id FROM {FILES_TABLE})"
    ).collect()

    loaded = _already_loaded(session)
    row_schema = StructType(
        [
            StructField("LOAD_ID", StringType()),
            StructField("ROW_NUM", LongType()),
            StructField("SOCRATA_ROW_ID", StringType()),
            StructField("RECORD_JSON", StringType()),
        ]
    )
    summary = {"prefix": prefix, "loaded": [], "skipped": []}

    for relative, stage_md5, size in _list_files(session, prefix):
        if (relative, stage_md5) in loaded:
            summary["skipped"].append(relative)
            continue

        with SnowflakeFile.open(
            f"{STAGE}/{relative}", "rb", require_scoped_url=False
        ) as fh:
            raw = fh.read()
        doc = json.loads(raw)
        meta = parse_file_meta(doc)
        load_id = str(uuid.uuid4())

        # Owner's-rights procedures cannot create temporary tables: append each
        # batch straight into Bronze, converting the JSON string to OBJECT.
        def write_batch(rows):
            session.create_dataframe(rows, row_schema).select(
                col("LOAD_ID"),
                col("ROW_NUM"),
                col("SOCRATA_ROW_ID"),
                to_object(parse_json(col("RECORD_JSON"))).alias("RECORD"),
            ).write.save_as_table(ROWS_TABLE, mode="append", column_order="name")

        batch, written = [], 0
        for row_num, sid, record in iter_records(doc, meta):
            batch.append((load_id, row_num, sid, json.dumps(record)))
            if len(batch) >= BATCH_SIZE:
                write_batch(batch)
                written, batch = written + len(batch), []
        if batch:
            write_batch(batch)
            written += len(batch)

        # File row last = commit marker for this load.
        session.sql(
            f"""
            INSERT INTO {FILES_TABLE} (
              load_id, file_name, stage_md5, content_md5, file_size, file_rows,
              source_rows_updated_at, snapshot_date, snapshot_date_source,
              schema_hash, columns_meta, dataset_meta)
            SELECT ?, ?, ?, ?, ?, ?, ?::TIMESTAMP_NTZ, ?::DATE, ?, ?,
                   PARSE_JSON(?), PARSE_JSON(?)
            """,
            params=[
                load_id,
                relative,
                stage_md5,
                hashlib.md5(raw).hexdigest(),
                size,
                meta["file_rows"],
                meta["source_rows_updated_at"].isoformat()
                if meta["source_rows_updated_at"]
                else None,
                meta["snapshot_date"].isoformat() if meta["snapshot_date"] else None,
                meta["snapshot_date_source"],
                meta["schema_hash"],
                json.dumps(meta["columns_meta"]),
                json.dumps(meta["dataset"]),
            ],
        ).collect()

        summary["loaded"].append(
            {
                "file": relative,
                "load_id": load_id,
                "rows": written,
                "snapshot_date": str(meta["snapshot_date"]),
            }
        )

    return summary
$$;

-- -----------------------------------------------------------------------------
-- 5. Run (idempotent: files already registered are skipped)
-- -----------------------------------------------------------------------------
CALL EV_DEMO.BRONZE.SP_INGEST_SOCRATA('ev_population/');

-- Validation: expect 1 file / 22,183 rows / 2023-01-31; rows reconcile to file_rows
SELECT f.file_name, f.file_rows, COUNT(r.row_num) AS rows_loaded,
       f.snapshot_date, f.snapshot_date_source, f.source_rows_updated_at, f.loaded_at
FROM EV_DEMO.BRONZE.EV_SOURCE_FILES f
LEFT JOIN EV_DEMO.BRONZE.EV_SOURCE_ROWS r ON r.load_id = f.load_id
GROUP BY ALL;
